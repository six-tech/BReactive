# BReactive by Six

[![CI](https://github.com/six-tech/BReactive/actions/workflows/ci.yml/badge.svg)](https://github.com/six-tech/BReactive/actions/workflows/ci.yml)
[![Docs](https://img.shields.io/badge/docs-six--tech.github.io%2FBReactive-141414)](https://six-tech.github.io/BReactive/)

A full, pure-Blood port of [dXn.Reactive v1.1.1](https://github.com/dXnSix/dXn.Reactive) (`v1.1.1-1-gfa6b6f7`) — signals, glitch-free computed values, commands, events, lifetimes, and DynamicData-style incremental collections with **zero `unsafe`**, **zero `thread_local!`**, **zero `Arc<dyn Fn>`**, and **`caps: []`**. Read the [documentation](https://six-tech.github.io/BReactive/) for all 24 guides, recipes, and architecture notes.

## Highlights

| Layer | Capabilities |
|---|---|
| **Primitives** | `DeliveryQueue<T>` (FIFO fan-out + 1-subscriber zero-clone direct-move fast path), `shareable service Scheduler` (`ManualScheduler` virtual clock / `TasksScheduler`), `shareable service Diagnostics default Diagnostics.Noop` (`layer Diagnostics.Live`), typed `ReactiveError` / `CommandError` / `CollectionError`. |
| **Scalar State** | Thread-safe `linear` `Signal<T>` / `ReadSignal<T>`, glitch-free `Computed1..3` / `ComputedFromStream` with `EpochWatch` O(1) fast path and explicit `EvalStack` cycle detection, `Effect`, `Command`, `AsyncCommand` (`std.tasks`), `EventBus<T>`, `Subscription`, `DisposeBag`, `ViewModelActivator`, and 22 `ValueStream` / `ValuePipe` combinators. |
| **Collections Core** | `ChangeSet<C>`, `ListChange<T>`, `CacheChange<K, T>`, Fenwick-tree `KeyOrder<K>`, `SourceLock` (`Mutex.is_held_by_current_task` -> `CollectionError.NestedUpdate`), race-free `StartupConnection<C>`, `OrderedEmitter`, `KeyedChangeHub`, `edit_diff`, `SourceList<T>`, `SourceCache<K, T>`, `ChangePipe<C>`, and `ObservableList`/`ObservableCache` views. |
| **Incremental Operators** | Filter, transform (sync, fallible, inline, many, `std.tasks` async), distinct, switch, merge, populate, option helpers, sort, keyed sort, page, virtualize, limit, stream control, `ref_count`, live/immutable groups, joins (`inner`/`left`/`right`/`full` + `*_join_many`), static/dynamic set combiners, flat-arena `CacheTree`/`TreeNode`, `Numeric` Neumaier aggregation, `true_for`, expiration, lifecycle disposal, and side-effects. |

## Quickstart (`namespace breactive`)

Add `breactive` via the Blood CLI (once tagged) or directly in your `package.blood`:

```sh
blood pkg add github:six-tech/BReactive@v0.1.0
```

Or in `package.blood` (`Dep { name: "breactive", source: .Path { path: "../BReactive" } }` or `.Git { url: "https://github.com/six-tech/BReactive", tag: "v0.1.0" }`):

```blood
namespace demo

@derive(Copy)
priv struct Multiply {}

impl breactive.Combiner2<u64, u64, u64> for Multiply {
    fn combine(s: Multiply, a: u64, b: u64) -> u64 {
        let _s: Multiply = s
        a * b
    }
}

pub fn price_example() -> u64 fails { breactive.ReactiveError } {
    let price: breactive.Signal<u64> = breactive.Signal.new(1250u64)
    let qty: breactive.Signal<u64> = breactive.Signal.new(4u64)
    let total = breactive.Computed2.from_signals(
        price.read_only(),
        qty.read_only(),
        Multiply {},
    )
    let _ch = qty.set(2u64)
    let result: Result<u64, breactive.ReactiveError> = try { total.get()? }
    breactive.Computed2.close_signals(move total)
    breactive.Signal.close(move qty)
    breactive.Signal.close(move price)
    match result {
        .Ok(v) => v
        .Err(e) => fail e
    }
}
```

## Module Layout

### Library (`src/`, 49 files, `caps: []`)

| Group | Files |
|---|---|
| **Primitives (5)** | `src/error.blood`, `src/functor.blood`, `src/diagnostics.blood`, `src/scheduler.blood`, `src/delivery.blood` |
| **Scalar & Streams (9)** | `src/subscription.blood`, `src/disposal.blood`, `src/activation.blood`, `src/signal.blood`, `src/computed.blood`, `src/effect.blood`, `src/command.blood`, `src/event_bus.blood`, `src/value_stream.blood` |
| **Collections Core (13)** | `src/change.blood`, `src/collections_error.blood`, `src/hash.blood`, `src/key_order.blood`, `src/source_lock.blood`, `src/connection.blood`, `src/keyed_delivery.blood`, `src/ordered_emitter.blood`, `src/diff.blood`, `src/source_list.blood`, `src/source_cache.blood`, `src/pipe.blood`, `src/observable.blood` |
| **Filter / Transform / Switch / Populate (7)** | `src/ops_filter.blood`, `src/ops_transform.blood`, `src/ops_transform_async.blood`, `src/ops_distinct.blood`, `src/ops_switch_merge.blood`, `src/ops_populate.blood`, `src/ops_option.blood` |
| **Sort / Page / Limit / Control / RefCount (5)** | `src/ops_sort.blood`, `src/ops_page_virtualize.blood`, `src/ops_limit.blood`, `src/ops_stream_control.blood`, `src/ops_ref_count.blood` |
| **Group / Join / Combine / Tree (4)** | `src/ops_group.blood`, `src/ops_join.blood`, `src/ops_combine.blood`, `src/ops_tree.blood` |
| **Numeric / Aggregate / Lifecycle / Side-Effects (6)** | `src/numeric.blood`, `src/ops_aggregate.blood`, `src/ops_true_for.blood`, `src/ops_expire.blood`, `src/ops_lifecycle.blood`, `src/ops_side_effect.blood` |

### Tests & Benchmarks (`tests/` 16 files, `benches/` 1 file)

| Suite | Files |
|---|---|
| **Foundation & Scalar** | `tests/test_helpers.blood`, `tests/wave0_smoke_tests.blood`, `tests/primitives_tests.blood`, `tests/scalar_tests.blood`, `tests/value_stream_tests.blood` |
| **Collections Core** | `tests/collections_core_tests.blood`, `tests/collections_diff_tests.blood`, `tests/collections_fuzzer_tests.blood` |
| **Operator Suites** | `tests/ops_filter_transform_tests.blood`, `tests/ops_sort_page_stream_tests.blood`, `tests/ops_group_join_tree_tests.blood`, `tests/ops_agg_lifecycle_tests.blood` |
| **Perf, Integration & Docs** | `tests/perf_budget_tests.blood`, `tests/public_api_tests.blood`, `tests/consumer_scenarios_tests.blood`, `tests/doc_examples_tests.blood`, `benches/reactive_benches.blood` |

## Benchmarks

Measured with `blood bench -k bench_ --samples 7 benches/reactive_benches.blood` (`-O3`, Blood `0.0.19 (#bf981923)`, Windows, AMD Ryzen 7 5800X 8-Core), alongside equivalent `dXn.Reactive` (`rustc 1.100.0`, `--release`) workloads on the same machine:

| Benchmark | Workload | Median (ns/iter) | p95 (ns/iter) | Peak RSS | `dXn.Reactive` Rust (ns/iter) |
|---|---|---:|---:|---:|---:|
| `bench_delivery_single_sub` | `DeliveryQueue<u64>` single-subscriber `push` + `pop` direct-move path | `38.42` | `38.88` | `4.2 MiB` | `20.0` (sync callback) |
| `bench_computed_diamond_epoch` | `Computed2` diamond unchanged-epoch `get()` fast path | `47.22` | `47.31` | `4.2 MiB` | `11.9` |
| `bench_delivery_fanout_4` | `DeliveryQueue<u64>` 4-subscriber fan-out `push` + 4× `pop` | `83.63` | `88.80` | `4.2 MiB` | `23.2` (sync callbacks) |
| `bench_signal_write_read` | `Signal<u64>.set()` + `ReadSignal<u64>.get()` | `105.0` | `131.8` | `4.2 MiB` | `9.7` |
| `bench_inner_join_update` | 128-key `CacheJoin` (`.Inner`) single left update via `apply_left_into` | `106.2` | `114.4` | `4.3 MiB` | `455.3` |
| `bench_live_group_update` | 128-key `CacheGroup` (8 groups) single-item migration via `apply_into` | `213.2` | `216.7` | `4.4 MiB` | `911.1` |
| `bench_key_order_lookup_remove` | 512-key `KeyOrder<u64>` `index_of` + `remove_copy` + `insert_copy` | `415.3` | `417.5` | `4.2 MiB` | N/A (`key_order` private) |
| `bench_list_edit_diff` | 256-item `diff_list_by_with` (8 changed items, reused `ListDiffWorkspace`) | `441.8` | `442.9` | `4.1 MiB` | `696.0` (lock + `Vec` clone) |
| `bench_cache_filter_sort_page_pipe` | 128-key `CacheFilter` → `CacheKeyedSort` → `CachePage(0, 16)` single update | `1184.5` | `1203.1` | `4.4 MiB` | `1530.6` (full `SourceCache` + delivery) |
| `bench_tree_reparent` | 64-node `CacheTree` single-node reparent via `apply_roots` | `1474.8` | `1485.6` | `4.4 MiB` | `795.1` (`Arc<TreeNodeInner>`) |

Notes on workload parity:
- `bench_inner_join_update`, `bench_live_group_update`, `bench_list_edit_diff`, and `bench_cache_filter_sort_page_pipe` exercise BReactive's zero-alloc Layer A state machines directly, whereas the `dXn.Reactive` comparison runs through `SourceList`/`SourceCache` locks and synchronous subscriber callbacks.
- `bench_delivery_*` compares BReactive's thread-safe bounded Vyukov `Channel(64)` mailbox (`push` + `pop`) against `dXn.Reactive`'s synchronous inline callbacks.
- `bench_tree_reparent` rebuilds, compares, and clones a pure zero-`Arc` uniquely-owned 64-node flat subtree arena on every reparent, whereas `dXn.Reactive` moves one `Arc<TreeNodeInner>` pointer inside `OnceLock<SourceCache>`.
- `bench_signal_write_read` and `bench_computed_diamond_epoch` reflect Blood `0.0.19`'s safe-code `Shared.with_mutex` constraint (generic `T` values transfer via pre-allocated cap-1 Vyukov `Channel(1)` handles without `unsafe` or internal `std.rt.*` bypasses).

## Verification & Benchmark Commands

```sh
# Type-check & lint (0 findings required)
blood check
blood lint --json

# Full dev & release test suites
blood test --all-reaching
blood test --release --all-reaching

# Hot-path benchmarks (-O3)
blood bench -k bench_ --samples 7 benches/reactive_benches.blood

# Build & link-check Astro documentation site
pnpm --dir docs install --frozen-lockfile
pnpm --dir docs build
pnpm --dir docs check:links
```
