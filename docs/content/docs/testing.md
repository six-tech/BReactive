---
title: Testing reactive code
description: "Assert exact change sets, drive timers with ManualScheduler, verify zero-allocation budgets with @budget(max_heap_allocs: 0), and test concurrency with PoolTasks."
group: Guides
order: 190
---

Delivery in BReactive is synchronous on write/poll: after `Signal.set` or `SourceCache.edit` returns, subscribers' mailboxes already hold the committed batch in FIFO version order, ready for deterministic inspection without sleeps or polling loops.

## Running the test suite

Tests live in `tests/` under `test_caps: [.Fs, .Env, .Stdio, .Clock, .Scheduler]` while the library stays pure (`caps: []` in `package.blood`):

```text
// Inner loop (pass an isolated --db per parallel worker)
blood --db .blood/worker-dev test -k 'scalar' tests/scalar_tests.blood

// Full finish gate (dev and release)
blood check
blood lint --json
blood test --all-reaching
blood test --release --all-reaching
```

Prefix cross-file assertion helpers in `tests/test_helpers.blood` with `assert_`, `expect_`, `check_`, or `verify_` to satisfy the `assertless_test` lint rule.

## Recording batches and asserting exact change sets

`ChangeSet`, `ListChange`, and `CacheChange` derive `Eq` and `Show`, so `assert` prints concrete diffs on mismatch:

```blood
namespace breactive_docs_example

priv fn is_even_u64(n: u64) -> bool { n % 2 == 0 }
priv fn close_list_conn(move c: ListConnection<u64>) { c.close() }

test "equality-aware signal and cache filter emit exact changes" {
    let query = Signal.new("")
    let stream = query.values()
    let _c1 = query.set("blood")
    let _c2 = query.set("blood") // suppressed

    let seen: Vec<str> = []
    let _n = stream.drain_into(mut seen)
    assert seen == ["", "blood"]
    stream.close()
    query.close()

    let list = SourceList.new([1u64, 2])
    let conn = list.connect()?
    let evens = ListFilterPipe.from_fn(move conn, is_even_u64)
    let _b = list.push(4)?
    let batches = evens.poll()?
    assert batches.len() == 2
    assert batches[0].changes == [ListChange.AddRange { index: 0, items: [2u64] }]
    assert batches[1].changes == [ListChange.Add { index: 1, item: 4u64 }]
    evens.close(close_list_conn)
    list.close()
}
```

## Virtual clock testing with `ManualScheduler`

Timed operators (`BatchTimed`, `BufferInitial`, `BatchIf` with timeout, `CacheExpirePipe`, `ListExpirePipe`, `DebouncePipe`, `ThrottlePipe`, `SamplePipe`) consume `shareable service Scheduler`. Inject `ManualScheduler(clock.share_state())` so time never advances until `clock.advance_ns(delta_ns)` is called — zero `sleep` calls and zero flakiness:

```blood
namespace breactive_docs_example

test "buffer_initial coalesces startup burst on virtual clock" {
    let rows = SourceList.new([1u64, 2])
    let clock = ManualClock.new()
    let cs = clock.share_state()
    provide { ManualScheduler(move cs) } {
        let conn = rows.connect()?
        let bi = BufferInitial.new<ListChange<u64>>(50_000_000) // 50 ms in ns
        let _b = rows.push(3)?

        for batch in ChangePipe.poll_changes(mut conn)? {
            let emitted = bi.ingest(move batch)
            assert emitted.is_none()
        }
        assert clock.pending_count() == 1

        let due = clock.advance_ns(50_000_000)
        assert due.len() == 1
        match bi.fire(due[0]) {
            .Some(merged) => assert merged.len() == 2
            .None => assert false
        }
        assert clock.pending_count() == 0
        bi.close()
        conn.close()
    }
    clock.close()
    rows.close()
}
```

## Zero-allocation steady-state proofs (`@budget`)

BReactive enforces Trap 2 (`@budget(max_heap_allocs: 0)`) in `tests/perf_budget_tests.blood` alongside `std.perf.heap_allocs()` delta checks after warmup (remember: `heap_allocs()` is a monotonic cumulative counter — always measure `after - before`).

Place `@budget(max_heap_allocs: 0)` on a private test wrapper around warmed Layer A / fast-path calls:

- `CacheFilter.apply_into`
- `CacheKeyedSort.apply_keyed_into`
- `CachePage.apply_into`
- `CacheGroup.apply_into`
- `CacheJoin.apply_left_into` / `apply_right_into`
- `edit_diff_with` (`ListDiffWorkspace` / `CacheDiffWorkspace`)
- `Computed` unchanged-epoch `EpochWatch` read
- `ChangePipe` empty `has_pending` / `pending_count == 0` fast path
- `DeliveryQueue` 1-subscriber direct-move fast path (`push` / `push_single`)

## Concurrency tests (`PoolTasks`)

`blood test --release` runs on the native engine, which **refuses** VM-fiber tests (`std.tasks.Tasks.Deterministic`, `SimClock`, `std.tasks.fiber_yield()`). Use `std.tasks.PoolTasks` (enabled by `.Scheduler` in `test_caps`) together with `std.sync.Barrier` and named `fn` workers inside `scope { fork { ... } }` to test multi-threaded contention, `OrderedEmitter`, `async_dispose_many`, and `run_bounded_async_jobs` in both dev and release modes.

## Seeded fuzzing and oracle tests

Deterministic PRNG helpers (`TestRng` in `tests/test_helpers.blood`) power property-style oracle tests in:

- `tests/collections_diff_tests.blood` — random list/cache diffs applied and checked for exact reconstruction.
- `tests/collections_fuzzer_tests.blood` — 100-seed list/cache mirror tests, 50-seed `KeyOrder` oracle, and 50-seed suspension + watch + diff fuzzers.
- `tests/ops_sort_page_stream_tests.blood` — 50-seed `CacheKeyedSort` and 30-seed `CachePage` index fuzzers.
- `tests/ops_group_join_tree_tests.blood` — 50-step seeded `CacheGroup` and `CacheJoin` fuzzers.

## Diagnostics in tests

Provide `layer Diagnostics.Live` inside a test block to verify exact batch counts, keyed watcher hit/miss counts, and startup buffer drains without relying on process-global state (each `provide { Diagnostics.Live } { ... }` creates an isolated `DiagnosticsSnapshot`!).

## When a test misbehaves

| Symptom | Likely cause |
|---|---|
| `blood test` fails with `ambiguous dot call .has_pending` | Qualify `ChangePipe.has_pending(...)` or `ValuePipe.has_pending(...)` |
| `blood test --release` refuses a test | Uses `Tasks.Deterministic`, `SimClock`, or `fiber_yield()`; switch to `PoolTasks` |
| Linear handle error on `?` early return | Close/unwrap linear handles before `?`, or return `Result` and close in both arms |
| Expected initial value is missing | Opened `.changes()` instead of `.values()` / `.connect()`, or source was empty |
| Timed pipe never fires | `ManualClock.advance_ns(...)` was never called or its due `task_id` was not passed to `.fire(task_id)` |
| `assertless_test` lint warning | Cross-file assertion helper name does not start with `assert_`, `expect_`, `check_`, or `verify_` |

Next: [Concurrency and platforms](./concurrency.md).
