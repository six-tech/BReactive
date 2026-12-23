---
title: Recipes
description: Idiomatic Blood patterns for common screens - searchable paged grids, debounced search, live totals, polling diffs, cancellable async commands, and bounded feeds.
group: Guides
order: 180
---

Each recipe uses real BReactive APIs (`namespace breactive`, Blood `0.0.19`) with explicit linear handle cleanup. For full runnable tests matching these patterns, see `tests/doc_examples_tests.blood`, `tests/consumer_scenarios_tests.blood`, and the operator test suites in `tests/`.

## Searchable, sortable, paged grid

Keep `SourceCache` as the canonical model, hold user inputs (`search`, `page`) in `Signal`s, and wire Layer A state machines (`CacheDynamicFilter`, `CacheKeyedSort`, `CachePage`) — reusing scratch buffers with zero steady-state allocations on updates (Trap 2).

```blood
namespace breactive_docs_example

@derive(Copy, Eq)
pub struct Employee {
    pub id: u64
    pub rank: u64
    pub salary: u64
}

priv fn cmp_by_rank(a: Employee, b: Employee) -> Ordering {
    a.rank.cmp(b.rank)
}

priv fn cmp_by_salary_desc(a: Employee, b: Employee) -> Ordering {
    b.salary.cmp(a.salary)
}

priv fn example_employee_grid() fails { CollectionError } {
    let employees = SourceCache.new<u64, Employee>()
    let _b1 = employees.add_or_update_key(1, Employee { id: 1, rank: 2, salary: 70 })?
    let _b2 = employees.add_or_update_key(2, Employee { id: 2, rank: 1, salary: 95 })?
    let _b3 = employees.add_or_update_key(3, Employee { id: 3, rank: 3, salary: 80 })?
    let _b4 = employees.add_or_update_key(4, Employee { id: 4, rank: 4, salary: 60 })?

    let min_salary = Signal.new(70u64)
    let page = Signal.new(PageRequest.new(0, 2))
    let conn = employees.connect()?
    let filter = CacheDynamicFilter.new<u64, Employee, u64>()
    let sorter = CacheKeyedSort.new<u64, Employee>()
    let pager = CachePage.with_request<u64, Employee>(page.get())

    let _init_f = filter.set_state(min_salary.get()) { floor, emp => emp.salary >= floor }
    let initial = ChangePipe.poll_changes(mut conn)?
    let out: Vec<CacheChange<u64, Employee>> = []
    for batch in move initial {
        if filter.apply_source(batch) { floor, emp => emp.salary >= floor } is .Some(fb) {
            let _moved = sorter.apply_keyed_into(fb, cmp_by_rank, mut out)
        }
    }
    let page_batch: ChangeSet<CacheChange<u64, Employee>> = ChangeSet.new(move out, 1)
    let page_out: Vec<CacheChange<u64, Employee>> = []
    let _resp = pager.apply_into(page_batch, mut page_out)

    // Switch sort column and reset page to 0 when filters narrow results.
    let _new_page = page.set(PageRequest.new(0, 2))
    let _r = pager.set_request(page.get())
    let _resorted = sorter.resort_keyed(cmp_by_salary_desc)

    conn.close()
    page.close()
    min_salary.close()
    employees.close()
}
```

When a filter narrows the result set, reset `PageRequest.new(0, size)` because page indexes are zero-based and unclamped.

## Debounced search box

Debounce raw keystrokes with `DebouncePipe` wired to `shareable service Scheduler`. In tests provide `ManualScheduler(clock.share_state())`; in production provide `TasksScheduler`.

```blood
namespace breactive_docs_example

priv fn example_debounced_search() fails { ReactiveError } {
    let typed = Signal.new("")
    let clock = ManualClock.new()
    let cs = clock.share_state()
    provide { ManualScheduler(move cs) } {
        let debounced = DebouncePipe.new(typed.values(), 300_000_000) // 300 ms in ns
        let _s1 = typed.set("g")
        let _s2 = typed.set("gr")
        let _s3 = typed.set("gra")

        // Polling arms/reschedules the debounce timer without emitting early.
        let early = debounced.poll()?
        assert early.is_empty()
        assert debounced.is_armed()

        let due = clock.advance_ns(300_000_000)
        assert due.len() == 1
        match debounced.fire(due[0]) {
            .Some(settled) => assert settled == "gra"
            .None => assert false
        }
        debounced.close()
    }
    clock.close()
    typed.close()
}
```

## Master-detail selection

Keep the selected key in a `Signal<Option<u64>>` and query `SourceCache.watch_optional(key, true)` for a fixed key, or update a `CacheDynamicFilter<u64, Note, Option<u64>>` whenever selection changes so both selection switches and edits to the selected item emit incremental updates without scanning unrelated rows.

## Live totals gating a command

Incremental aggregates (`ListSumState`, `CacheSumState`, `CacheAvgState`, `CacheCountState`) run in O(1) per change using `Numeric` / `NumericAcc` (`src/numeric.blood`):

```blood
namespace breactive_docs_example

@derive(Copy, Eq)
pub struct CartLine {
    pub sku: u64
    pub qty: u64
    pub unit_cents: u64
}

priv fn example_live_totals() fails { CollectionError } {
    let cart = SourceCache.new<u64, CartLine>()
    let total_cents = CacheSumState.new<u64, u64>(0u64)
    let count_state = CacheCountState.new()

    let b1 = cart.add_or_update_key(1, CartLine { sku: 1, qty: 3, unit_cents: 50 })?
    let _c1 = count_state.apply_changes(b1.changes.view_of())
    let _t1 = total_cents.apply_changes_with(b1.changes.view_of()) { line => line.qty * line.unit_cents }

    let b2 = cart.add_or_update_key(2, CartLine { sku: 2, qty: 2, unit_cents: 80 })?
    let _c2 = count_state.apply_changes(b2.changes.view_of())
    let _t2 = total_cents.apply_changes_with(b2.changes.view_of()) { line => line.qty * line.unit_cents }

    // Updating sku 1 replaces the previous contribution in O(1).
    let b3 = cart.add_or_update_key(1, CartLine { sku: 1, qty: 5, unit_cents: 50 })?
    let _c3 = count_state.apply_changes(b3.changes.view_of())
    let _t3 = total_cents.apply_changes_with(b3.changes.view_of()) { line => line.qty * line.unit_cents }

    assert count_state.current() == 2
    assert total_cents.current() == 410

    cart.close()
}
```

Push aggregate outputs into `ComputedFromStream` to feed `Command.with_can_execute` (see [Application patterns](./application-patterns.md#mirroring-a-collection-aggregate-into-a-command)).

## Polling snapshot with `edit_diff`

When a remote endpoint returns a full snapshot on every poll, call `SourceCache.edit_diff` (or `edit_diff_with` with a reused `CacheDiffWorkspace<K>` for zero steady-state allocations). Unchanged rows emit nothing and keep identity, selection, and scroll position.

```blood
namespace breactive_docs_example

@derive(Copy, Eq)
pub struct Job {
    pub id: u64
    pub done: bool
}

priv fn job_key(j: Job) -> u64 { j.id }

priv fn example_poll_diff() fails { CollectionError } {
    let jobs = SourceCache.new<u64, Job>()
    let ws = CacheDiffWorkspace.new<u64>()

    let b1 = jobs.edit_diff_with([Job { id: 1, done: false }, Job { id: 2, done: false }], mut ws, job_key) { a, b => a == b }?
    assert b1.len() == 2

    // Poll 2: job 1 unchanged, job 2 done, job 3 added.
    let b2 = jobs.edit_diff_with([Job { id: 1, done: false }, Job { id: 2, done: true }, Job { id: 3, done: false }], mut ws, job_key) { a, b => a == b }?
    assert b2.len() == 2

    // Poll 3: identical snapshot -> empty batch published.
    let quiet = jobs.edit_diff_with([Job { id: 1, done: false }, Job { id: 2, done: true }, Job { id: 3, done: false }], mut ws, job_key) { a, b => a == b }?
    assert quiet.is_empty()

    jobs.close()
}
```

## Cancellable `AsyncCommand`

`AsyncCommand` (`src/command.blood`) supports `ExecutionPolicy.RejectConcurrent`, `ExecutionPolicy.CancelPrevious`, and `ExecutionPolicy.Concurrent`, backed by `std.tasks.CancelToken` (no executor future-drop magic needed):

```blood
namespace breactive_docs_example

priv fn example_async_command() needs { std.tasks.Tasks } fails { CommandError } {
    let cmd = AsyncCommand.with_policy(AsyncCommand.new(), ExecutionPolicy.CancelPrevious)
    cmd.execute() { token =>
        if token.is_cancelled() {
            .Err(.Cancelled)
        } else {
            .Ok(())
        }
    }?
    assert cmd.state().get() is .Succeeded
    cmd.close()
}
```

For multi-step background loads that check cancellation between stages, call `AsyncCommand.begin()` to obtain a linear `CommandExecutionTicket` (`is_cancelled()`, `generation()`, `finish(res)`, `cancel()`), and call `cmd.cancel_active()` to supersede any in-flight run.

## Form validation with `TrueFor`

Track per-field validity with `Computed1` or `Signal<bool>`, mirror field entries into a `SourceCache<u64, bool>`, and reduce via `CacheTrueForItemState` (`TrueForMode.All`) so `all_valid` flips to `true` only once every field passes. Use `CacheTrueForPipe.all` when each field exposes a `ValuePipe<bool>`.

## Bounded live feed

Keep the last `3` events from an `EventBus<str>` using `ListValueAdapterState` with `ChangeSetAdapterOptions.limit(3)`:

```blood
namespace breactive_docs_example

priv fn example_bounded_feed() {
    let opts = ChangeSetAdapterOptions.limit(3)
    let adapter = ListValueAdapterState.new<str>(opts)
    let _b1 = adapter.push_value("line 1")
    let _b2 = adapter.push_value("line 2")
    let _b3 = adapter.push_value("line 3")
    let _b4 = adapter.push_value("line 4")
    // "line 1" was evicted; oldest-to-newest holds ["line 2", "line 3", "line 4"].
}
```

Next: [Testing reactive code](./testing.md).
