---
title: How it works
description: The three layers of breactive, the Proposition 3 Dual API, typed errors, the full module map, and explicit non-goals.
group: Start
order: 20
---

`breactive` answers one question: when application state changes, how does everything that depends on it find out cheaply, in order, and with zero hidden allocations or leaks? It organizes around two families of types:

- **Scalar state** for single current values: search text, the selected key, a loading flag, command enablement.
- **Observable collections** for sets of items: grid rows, feed messages, tree nodes. Instead of announcing "something changed, rebuild everything", collections emit typed `ChangeSet` deltas so downstream operators and views update only what moved.

## The three layers

```mermaid
flowchart BT
    P["Primitives<br/>error · collections_error · functor · delivery · subscription · scheduler · diagnostics · source_lock · key_order · diff"]
    S["Scalar state<br/>signal · computed · value_stream · effect · command · event_bus · disposal · activation"]
    C["Collections<br/>change · source_list · source_cache · connection · observable · pipe · ops_*"]
    S --> P
    C --> P
    C -. "reads ValuePipe inputs from" .-> S
```

| Layer | Modules | Key items |
|---|---|---|
| Primitives | `error`, `collections_error`, `functor`, `delivery`, `subscription`, `scheduler`, `diagnostics`, `source_lock`, `key_order`, `diff`, `numeric`, `hash`, `keyed_delivery`, `ordered_emitter` | `ReactiveError`, `CommandError`, `CollectionError`, `DeliveryQueue`, `Subscription`, `Scheduler`, `Diagnostics`, `SourceLock`, `KeyOrder`, `ListDiffWorkspace`, `CacheDiffWorkspace` |
| Scalar state | `signal`, `computed`, `value_stream`, `effect`, `command`, `event_bus`, `disposal`, `activation` | `Signal`, `ReadSignal`, `Computed1`..`Computed3`, `ValuePipe`, `Effect`, `Command`, `AsyncCommand`, `EventBus`, `DisposeBag`, `ViewModelActivator` |
| Collections | `change`, `source_list`, `source_cache`, `connection`, `observable`, `pipe`, `ops_*` | `SourceList`, `SourceCache`, `ChangeSet`, `ListChange`, `CacheChange`, `ChangePipe`, `StartupConnection`, `ObservableList`, `ObservableCache`, incremental operators |

All library code lives in `namespace breactive` with `caps: []`. Host effects (`std.sys.Fs`, `std.sys.Stdio`, `std.sys.Clock`, `std.tasks.Tasks`) are injected via services (`Scheduler`, `Diagnostics`) or confined to `tests/` and application entry points.

## Design rules

| Rule | Consequence |
|---|---|
| UI-neutral & `caps: []` | No UI framework or ambient I/O. Scheduling onto a UI thread or driving async work is explicit. |
| Lock-free mailboxes | Writers push deltas into per-subscriber FIFO `DeliveryQueue` mailboxes; subscribers drain them outside all source locks, eliminating callback deadlocks and re-entrancy crashes. |
| Explicit dependencies | `Computed1`..`Computed3` track only the inputs you pass, backed by atomic `ReactiveEpoch` / `EpochWatch` checks. |
| Incremental by default | Collections emit `ChangeSet` batches of typed changes. Stateful operators keep compact indexes (such as `KeyOrder<K>`) so each upstream batch yields the smallest downstream batch. |
| Zero steady-state allocs | Hot `apply_into` paths (`CacheFilter`, `CacheKeyedSort`, `CachePage`, `CacheGroup`, `CacheJoin`) reuse caller-provided buffers and scratch `Vec` storage, verified with `@budget(max_heap_allocs: 0)`. |
| Linear ownership | Subscribing returns a linear `Subscription`, `DeliveryMailbox`, or `*Connection` handle that must be explicitly closed or disposed. |
| Safe re-entrancy | `SourceLock` checks `Mutex.is_held_by_current_task()` (zero `thread_local!`) and fails with `CollectionError.NestedUpdate` instead of deadlocking. |
| Zero `unsafe` | No `unsafe` blocks, no `thread_local!`, no `Rc`/`RefCell`, and no `Arc<dyn Fn>`. |

## The Proposition 3 Dual API

Blood closures are second-class: inline closures (`{ x => ... }`) can borrow local state without heap allocation, while stored structs cannot hold capturing closures. `breactive` turns this constraint into a clean two-layer API across both value streams and collection operators:

- **Layer A — Affine state machines.** Plain structs (`ListFilter`, `CacheFilter`, `CacheKeyedSort`, `CachePage`, `CacheGroup`, `CacheJoin`, `MapState`, `ScanState`, etc.) own only data and reusable scratch buffers. You pass inline second-class closures directly to `.apply(...)` or `.apply_into(..., mut out_buf)`. This is the fastest path and supports zero-allocation steady-state updates.
- **Layer B — Composable pull pipes.** Linear or affine structs (`ListFilterPipe`, `CacheKeyedSortPipe`, `CacheJoinPipe`, `MapPipe`, etc.) implement `ChangePipe<C>` or `ValuePipe<T>` using functor traits (`Predicate`, `StatePredicate`, `Mapper`, `FallibleMapper`, `KeySelector`, `Comparer`). For stateless function pointers, `*_fn` constructors wrap `FnPredicate`, `FnMapper`, `FnKeySelector`, and `FnComparer` automatically.

```blood
// Layer A: inline closure, reusable state machine
let f: CacheFilter<u64, u64> = CacheFilter.new<u64, u64>()
let out_opt = f.apply(batch) { v => v > 10 }

// Layer B: composable ChangePipe with stateless function pointer
let pipe = CacheFilterPipe.from_fn(conn, is_above_ten)
```

Note that `FnPredicate`, `FnMapper`, `FnKeySelector`, and `FnComparer` are `@derive(Copy)` affine wrappers (single-thread only); for multi-thread pipelines, implement the trait on a plain `@derive(Copy)` struct.

## Errors

Blood uses typed `fails { ... }` effect rows instead of panicking or boxing errors into `dyn Any`:

| Type | Variants | Raised by |
|---|---|---|
| `ReactiveError` | `Poisoned`, `Cycle`, `Disposed`, `External(str)` | `Computed*.get`, `ViewModelActivator`, `ValuePipe.poll_values` |
| `CommandError` | `Disabled`, `Cancelled`, `Failed(str)`, `Reactive(ReactiveError)` | `Command.execute`, `AsyncCommand.execute`, `AsyncCommand.begin` |
| `CollectionError` | `Poisoned`, `MissingKey`, `IndexOutOfRange`, `NestedUpdate`, `Contended`, `Disposed` | `SourceList`, `SourceCache`, `ChangePipe.poll_changes`, `DeliveryQueue.push_single` |
| `TransformError<K, T, E>` | struct `{ error, key, value }` | `CacheTransformSafe` error collection |
| `ListTransformError<T, E>` | struct `{ error, index, value }` | `ListTransformSafe` error collection |

`src/collections_error.blood` converts cleanly between scalar and collection errors (`collection_error_from_reactive`, `reactive_error_from_collection`; note `ReactiveError.Cycle` maps to `CollectionError.NestedUpdate`). `CollectionError` also provides `.message()`, `.is_poisoned()`, `.is_nested()`, `.is_contended()`, and `.is_retryable()`.

```blood
pub fn reentrancy_demo() -> () fails { CollectionError } {
    let list: SourceList<u64> = SourceList.empty<u64>()
    let inner: SourceList<u64> = list.share()

    let _batch = list.edit { mut u =>
        u.push(1)
        // Same-thread re-entry fails NestedUpdate rather than deadlocking.
        let res: Result<ChangeSet<ListChange<u64>>, CollectionError> = try { inner.push(2)? }
        assert res == .Err(.NestedUpdate)
    }?

    assert list.items()? == [1]

    // Cross-layer conversion preserves identity.
    let reactive: ReactiveError = reactive_error_from_collection(.NestedUpdate)
    assert reactive == .External("nested updates are not supported")

    SourceList.close(move inner)
    SourceList.close(move list)
}
```

## Module map

| Area | Files under `src/` | Key items |
|---|---|---|
| Errors & functors | `error.blood`, `collections_error.blood`, `functor.blood` | `ReactiveError`, `CommandError`, `CollectionError`, `Predicate`, `StatePredicate`, `Mapper`, `FallibleMapper`, `KeySelector`, `Comparer`, `Fn*` |
| Diagnostics & scheduling | `diagnostics.blood`, `scheduler.blood` | `ChangeStatistics`, `ChangeSummary`, `DiagnosticsSnapshot`, `Diagnostics`, `Diagnostics.Noop`, `Diagnostics.Live`, `Scheduler`, `ManualScheduler`, `TasksScheduler`, `OperatorTimer` |
| Delivery & locking | `delivery.blood`, `keyed_delivery.blood`, `source_lock.blood`, `ordered_emitter.blood` | `DeliveryQueue`, `DeliveryMailbox`, `KeyedChangeHub`, `KeyedMailbox`, `SourceLock`, `OrderedEmitter` |
| Scalar state | `signal.blood`, `computed.blood`, `value_stream.blood`, `effect.blood`, `command.blood`, `event_bus.blood` | `Signal`, `ReadSignal`, `ReactiveEpoch`, `EpochWatch`, `Computed1`..`Computed3`, `ComputedFromStream`, `ValuePipe`, `ShareHub`, `Effect`, `Command`, `AsyncCommand`, `EventBus` |
| Lifetimes | `subscription.blood`, `disposal.blood`, `activation.blood` | `Subscription`, `CompositeSubscription`, `DisposeBag`, `ViewModelActivator`, `ActivationToken`, `PendingActivation` |
| Collections core | `change.blood`, `key_order.blood`, `diff.blood`, `connection.blood`, `pipe.blood`, `source_list.blood`, `source_cache.blood`, `observable.blood`, `hash.blood`, `numeric.blood` | `ChangeSet`, `ListChange`, `CacheChange`, `PageRequest`, `VirtualRequest`, `KeyOrder`, `ListDiffWorkspace`, `CacheDiffWorkspace`, `StartupConnection`, `ChangePipe`, `SourceList`, `SourceCache`, `ObservableList`, `ObservableCache`, `Numeric`, `NumericAcc` |
| Filtering, distinct, options | `ops_filter.blood`, `ops_distinct.blood`, `ops_option.blood` | `ListFilter`, `CacheFilter`, `ListDynamicFilter`, `CacheDynamicFilter`, `ListFilterMap`, `CacheFilterMap`, `ignore_cache_updates_when`, `ListDistinct`, `CacheDistinct`, `FilterSomePipe` |
| Transforms | `ops_transform.blood`, `ops_transform_async.blood`, `ops_populate.blood` | `ListTransform`, `CacheTransform`, `CacheTransformInline`, `ListTransformSafe`, `CacheTransformSafe`, `ListTransformMany`, `CacheTransformMany`, `CacheAutoRefresh`, `CacheAsyncTransformPipe`, `ListPopulator`, `CachePopulator` |
| Ordering & windowing | `ops_sort.blood`, `ops_page_virtualize.blood`, `ops_limit.blood`, `ops_expire.blood` | `SortOptions`, `ListSort`, `CacheKeyedSort`, `ListPage`, `CachePage`, `CacheSortedPage`, `ListVirtualize`, `CacheVirtualize`, `CacheLimit`, `SourceCacheLimiter`, `CacheExpireState` |
| Relationships | `ops_group.blood`, `ops_join.blood`, `ops_combine.blood`, `ops_tree.blood`, `ops_true_for.blood` | `CacheGroup`, `ListGroup`, `CacheGroupBy`, `ImmutableCacheGrouper`, `CacheJoin`, `CacheJoinMany`, `CombineOperator`, `CacheTree`, `TreeNode`, `CacheTrueForPipe` |
| Aggregates & control | `ops_aggregate.blood`, `ops_lifecycle.blood`, `ops_side_effect.blood`, `ops_stream_control.blood`, `ops_switch_merge.blood`, `ops_ref_count.blood` | `ListSumState`, `CacheSumState`, `ListAvgState`, `ListStdDevState`, `CacheQuery`, `DisposeItem`, `EvaluateItem`, `OnChangesPipe`, `StreamStatus`, `BufferInitial`, `BatchTimed`, `BatchIf`, `ListSwitchState`, `CacheRefCountHub` |

## What this library is not

- **Not a UI framework.** It never touches widgets, windows, or a render loop.
- **Not an async runtime.** Pipelines are pull-driven and synchronous. `AsyncCommand` and `ops_transform_async` run on `std.tasks.Tasks` when invoked; timed operators run against `service Scheduler`.
- **Not implicit fine-grained reactivity.** Every dependency on `Computed1`..`Computed3` is explicit and inspectable.
- **Not an Rx clone or dynamic-typing bus.** By design, `breactive` omits `rxrust` (`changes_rx`), open `dyn Any` downcasting (`of_type` / `AnyItem` — use typed `ListFilterMap` / `CacheFilterMap` over a closed `enum` instead), legacy `SortReason`, legacy `ConnectionStatus::{Errored, Completed}` (use `StreamStatus { Pending, Loaded }`), and `catch_unwind` recovery.

## Lineage

The collection layer preserves the semantics of .NET's DynamicData and Rust's `dXn.Reactive`, adapted to Blood's ownership, effect rows, and zero-allocation buffer model. See [Coming from DynamicData](./coming-from-dynamicdata.md).

Next: [Signals and computed values](./signals.md).