# BReactive by Six

[![CI](https://github.com/six-tech/BReactive/actions/workflows/ci.yml/badge.svg)](https://github.com/six-tech/BReactive/actions/workflows/ci.yml)
[![Docs](https://img.shields.io/badge/docs-six--tech.github.io%2FBReactive-141414)](https://six-tech.github.io/BReactive/)

A full, pure-Blood port of [dXn.Reactive v1.1.1](https://github.com/dXnSix/dXn.Reactive) (`v1.1.1-1-gfa6b6f7`) — signals, glitch-free computed values, commands, events, lifetimes, and DynamicData-style incremental collections with **zero `unsafe`**, **zero `thread_local!`**, **zero `Arc<dyn Fn>`**, and **`caps: []`**. Read the [documentation](https://six-tech.github.io/BReactive/) for all 24 guides, recipes, and architecture notes.

## Highlights

| Layer | Capabilities |
|---|---|
| **Primitives** | `DeliveryQueue<T>` (FIFO fan-out + packed-meta 1-sub lock-free zero-clone fast path), `EventSink<T>` / `LinearSink` + `SyncDelivery` / `SyncLinearDelivery` / `LocalDelivery` / `LocalDeliveryQueue`, `shareable service Scheduler` (`ManualScheduler` virtual clock / `TasksScheduler`), `shareable service Diagnostics default Diagnostics.Noop` (`layer Diagnostics.Live`), typed `ReactiveError` / `CommandError` / `CollectionError`. |
| **Scalar State** | Lock-free `AtomicSignal<T>` / `ReadAtomicSignal<T>` & `AtomicComputed1..2` (`AtomicScalar`), zero-atomic single-thread `CellSignal<T>` / `CellEpoch` / `CellComputed1..2` (`std.cell.Cell`), generic thread-safe `Signal<T>` / `ReadSignal<T>` & `Computed1..3` / `ComputedFromStream` with `EpochWatch` O(1) fast path and explicit `EvalStack` cycle detection, `Effect`, `Command`, `AsyncCommand` (`std.tasks`), `EventBus<T>`, `Subscription`, `DisposeBag`, `ViewModelActivator`, and 22 `ValueStream` / `ValuePipe` combinators. |
| **Collections Core** | `ChangeSet<C>`, `ListChange<T>`, `CacheChange<K, T>`, Fenwick-tree `KeyOrder<K>`, `SourceLock` (`Mutex.is_held_by_current_task` -> `CollectionError.NestedUpdate`), race-free `StartupConnection<C>`, `OrderedEmitter`, `KeyedChangeHub`, `edit_diff`, `SourceList<T>`, `SourceCache<K, T>`, `ChangePipe<C>`, and `ObservableList`/`ObservableCache` views. |
| **Incremental Operators** | Filter, transform (sync, fallible, inline, many, `std.tasks` async), distinct, switch, merge, populate, option helpers, sort, keyed sort, page, virtualize, limit, stream control, `ref_count`, live/immutable groups, joins (`inner`/`left`/`right`/`full` + `*_join_many`), static/dynamic set combiners, flat-arena `CacheTree`/`TreeNode`, `Numeric` Neumaier aggregation, `true_for`, expiration, lifecycle disposal, and side-effects. |

## Quickstart (`namespace breactive`)

Add `breactive` via the Blood CLI (once tagged):

```sh
blood pkg add github:six-tech/BReactive@v0.1.0
```

Or declare it in `package.blood`:

```blood
Package {
    name: "my_app"
    deps: [
        Dep {
            name: "breactive"
            source: .Git { url: "https://github.com/six-tech/BReactive", tag: "v0.1.0" }
        }
        // Or for a local checkout:
        // Dep { name: "breactive", source: .Path { path: "../BReactive" } }
    ]
}
```

### Lock-free Signals & Computed

```blood
namespace demo

priv fn multiply(a: u64, b: u64) -> u64 { a * b }

pub fn price_example() -> u64 fails { breactive.ReactiveError } {
    let price = breactive.AtomicSignal.new(1250u64)
    defer breactive.AtomicSignal.close(move price)
    let qty = breactive.AtomicSignal.new(4u64)
    defer breactive.AtomicSignal.close(move qty)

    let total = price.read_only().combine2_u64(qty.read_only(), multiply)
    defer breactive.AtomicComputed2.close_signals(move total)

    let _ = qty.set(2u64)
    total.get()? // 2500
}
```

### Fluent Observable List Pipeline

```blood
namespace demo

priv fn is_passing(score: u64) -> bool { score >= 50 }
priv fn descending(a: u64, b: u64) -> Ordering { b.cmp(a) }

pub fn passing_scores() -> Vec<u64> fails { breactive.CollectionError } {
    let scores: breactive.SourceList<u64> = breactive.SourceList.new([42u64, 7u64, 99u64])
    defer breactive.SourceList.close(move scores)

    let passing = scores
        .stream()?
        .filter_fn(is_passing)
        .sort_fn(descending)
        .as_observable_list()
    defer breactive.ObservableListView.close(move passing)

    scores.edit { mut list =>
        list.push(65)
        list.push(12)
        let _ = list.remove(1)
    }?
    passing.items()? // [99, 65]
}
```

## Module Layout

### Library (`src/`, 54 files, `caps: []`)

| Group | Files |
|---|---|
| **Primitives (6)** | `src/error.blood`, `src/functor.blood`, `src/diagnostics.blood`, `src/scheduler.blood`, `src/delivery.blood`, `src/sync_delivery.blood` |
| **Scalar & Streams (12)** | `src/subscription.blood`, `src/disposal.blood`, `src/activation.blood`, `src/signal.blood`, `src/atomic_signal.blood`, `src/atomic_computed.blood`, `src/cell_reactive.blood`, `src/computed.blood`, `src/effect.blood`, `src/command.blood`, `src/event_bus.blood`, `src/value_stream.blood` |
| **Collections Core & Fluent (14)** | `src/change.blood`, `src/collections_error.blood`, `src/hash.blood`, `src/key_order.blood`, `src/source_lock.blood`, `src/connection.blood`, `src/keyed_delivery.blood`, `src/ordered_emitter.blood`, `src/diff.blood`, `src/source_list.blood`, `src/source_cache.blood`, `src/pipe.blood`, `src/observable.blood`, `src/fluent.blood` |
| **Filter / Transform / Switch / Populate (7)** | `src/ops_filter.blood`, `src/ops_transform.blood`, `src/ops_transform_async.blood`, `src/ops_distinct.blood`, `src/ops_switch_merge.blood`, `src/ops_populate.blood`, `src/ops_option.blood` |
| **Sort / Page / Limit / Control / RefCount (5)** | `src/ops_sort.blood`, `src/ops_page_virtualize.blood`, `src/ops_limit.blood`, `src/ops_stream_control.blood`, `src/ops_ref_count.blood` |
| **Group / Join / Combine / Tree (4)** | `src/ops_group.blood`, `src/ops_join.blood`, `src/ops_combine.blood`, `src/ops_tree.blood` |
| **Numeric / Aggregate / Lifecycle / Side-Effects (6)** | `src/numeric.blood`, `src/ops_aggregate.blood`, `src/ops_true_for.blood`, `src/ops_expire.blood`, `src/ops_lifecycle.blood`, `src/ops_side_effect.blood` |

### Tests & Benchmarks (`tests/` 17 files, `benches/` 1 file)

| Suite | Files |
|---|---|
| **Foundation & Scalar** | `tests/test_helpers.blood`, `tests/wave0_smoke_tests.blood`, `tests/primitives_tests.blood`, `tests/scalar_tests.blood`, `tests/blood_native_tests.blood`, `tests/value_stream_tests.blood` |
| **Collections Core** | `tests/collections_core_tests.blood`, `tests/collections_diff_tests.blood`, `tests/collections_fuzzer_tests.blood` |
| **Operator Suites** | `tests/ops_filter_transform_tests.blood`, `tests/ops_sort_page_stream_tests.blood`, `tests/ops_group_join_tree_tests.blood`, `tests/ops_agg_lifecycle_tests.blood` |
| **Perf, Integration & Docs** | `tests/perf_budget_tests.blood`, `tests/public_api_tests.blood`, `tests/consumer_scenarios_tests.blood`, `tests/doc_examples_tests.blood`, `benches/reactive_benches.blood` |

## Benchmarks

Measured with `blood bench -k bench_ --samples 7 benches/reactive_benches.blood` (`-O3`, Blood `0.0.19 (#bf981923)`, Windows, AMD Ryzen 7 5800X 8-Core), compared against equivalent thread-safe `dXn.Reactive` (`rustc 1.100.0`, `--release`) workloads on the same machine:

| Benchmark | Workload | Median (ns/iter) | p95 (ns/iter) | Peak RSS | `dXn.Reactive` Rust (ns/iter) | Speedup vs Rust |
|---|---|---:|---:|---:|---:|---:|
| `bench_signal_write_read` | Thread-safe lock-free `AtomicSignal<u64>.set()` + `ReadAtomicSignal<u64>.get()` | `5.33` | `5.40` | `4.1 MiB` | `9.7` | **1.82× faster** |
| `bench_computed_diamond_epoch` | Thread-safe `AtomicComputed2` diamond unchanged-epoch `get()` fast path | `7.91` | `9.17` | `4.2 MiB` | `11.9` | **1.50× faster** |
| `bench_delivery_single_sub` | Thread-safe `SyncLinearDelivery<u64, S>` 1-sub monomorphized `EventSink` `push` | `15.85` | `15.89` | `4.1 MiB` | `20.0` | **1.26× faster** |
| `bench_delivery_fanout_4` | Thread-safe `SyncLinearDelivery<u64, S>` 4-sub monomorphized `EventSink` `push` | `21.65` | `30.82` | `4.1 MiB` | `23.2` | **1.07× faster** |
| `bench_inner_join_update` | 128-key `CacheJoin` (`.Inner`) single left update via `apply_left_into` | `109.1` | `111.3` | `4.3 MiB` | `455.3` | **4.17× faster** |
| `bench_live_group_update` | 128-key `CacheGroup` (8 groups) single-item migration via `apply_into` | `204.0` | `205.3` | `4.4 MiB` | `911.1` | **4.47× faster** |
| `bench_list_edit_diff` | 256-item `diff_list_by_with` (8 changed items, reused `ListDiffWorkspace`) | `384.1` | `386.0` | `4.1 MiB` | `696.0` | **1.81× faster** |
| `bench_key_order_lookup_remove` | 512-key `KeyOrder<u64>` `index_of` + `remove_copy` + `insert_copy` | `424.7` | `428.6` | `4.1 MiB` | N/A (`key_order` private) | — |
| `bench_cache_filter_sort_page_pipe` | 128-key `CacheFilter` → `CacheKeyedSort` → `CachePage(0, 16)` single update | `1182.9` | `1183.5` | `4.4 MiB` | `1530.6` | **1.29× faster** |
| `bench_tree_reparent` | 64-node `CacheTree` single-node reparent via `apply_roots` | `1507.8` | `1526.5` | `4.4 MiB` | `795.1` (`Arc<TreeNodeInner>`) | 0.53× (zero-`Arc` arena) |

Notes on workload parity:
- All 4 scalar/delivery benchmarks (`bench_signal_write_read`, `bench_computed_diamond_epoch`, `bench_delivery_single_sub`, `bench_delivery_fanout_4`) compare **thread-safe** Blood-native primitives (`AtomicSignal<u64>`, `AtomicComputed2`, `SyncLinearDelivery<u64, S>`) directly against thread-safe `dXn.Reactive` equivalents (`Signal<u64>`, `Computed` diamond, `DeliveryQueue` synchronous `Arc<dyn Fn>` callbacks). Single-thread/UI-thread `CellSignal<T>` (`~0.24 ns`), `CellComputed` (`~0.48 ns`), and `LocalDelivery` (`~2.2 ns`) are also available for thread-confined graphs.
- `bench_inner_join_update`, `bench_live_group_update`, `bench_list_edit_diff`, and `bench_cache_filter_sort_page_pipe` exercise BReactive's zero-alloc Layer A state machines directly, whereas the `dXn.Reactive` comparison runs through `SourceList`/`SourceCache` locks and synchronous subscriber callbacks.
- `bench_tree_reparent` rebuilds, compares, and clones a pure zero-`Arc` uniquely-owned 64-node flat subtree arena on every reparent, whereas `dXn.Reactive` moves one `Arc<TreeNodeInner>` pointer inside `OnceLock<SourceCache>`.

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
