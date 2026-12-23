---
title: Coming from DynamicData and ReactiveUI
description: A side-by-side map of DynamicData and ReactiveUI concepts, operators and behaviors onto BReactive in Blood, and the differences that matter.
group: Guides
order: 230
---

If you have built .NET applications with [DynamicData](https://github.com/reactivemarbles/DynamicData) and [ReactiveUI](https://www.reactiveui.net/), the incremental change-set model will feel familiar. This page maps DynamicData and ReactiveUI concepts onto BReactive (`namespace breactive`, Blood `0.0.19`).

## The same pipeline in both worlds

```csharp
// C# with DynamicData
var subscription = _people.Connect()
    .Filter(this.WhenAnyValue(x => x.SearchText).Select(BuildPredicate))
    .Sort(SortExpressionComparer<Person>.Ascending(p => p.Name))
    .Page(_pageRequests)            // one-based PageRequest
    .ObserveOn(RxApp.MainThreadScheduler)
    .Bind(out _visiblePeople)
    .Subscribe();
```

```blood
namespace breactive_docs_example

@derive(Copy, Eq)
pub struct Person {
    pub id: u64
    pub rank: u64
    pub active: bool
}

priv fn person_active(p: Person) -> bool { p.active }
priv fn person_rank(p: Person) -> u64 { p.rank }
priv fn close_conn(move c: CacheConnection<u64, Person>) { c.close() }

priv fn example_from_dynamicdata() fails { CollectionError } {
    let people = SourceCache.new<u64, Person>()
    let _b = people.add_or_update_key(1, Person { id: 1, rank: 1, active: true })?

    let conn = people.connect()?
    let filtered = CacheFilterPipe.from_fn(move conn, person_active)
    let sorted = sort_keyed_by_key_fn(move filtered, person_rank)
    let paged = page_keyed(move sorted, PageRequest.new(0, 20)) // zero-based
    let batches = paged.poll()?
    assert !batches.is_empty()

    let sorted_back = paged.into_upstream()
    let filtered_back = sorted_back.into_upstream()
    filtered_back.close(close_conn)
    people.close()
}
```

## Key differences

| Topic | DynamicData / Rx.NET | Rust `dXn.Reactive` | BReactive (Blood `0.0.19`) |
|---|---|---|---|
| Stream model | push `IObservable<IChangeSet>` (`OnError`/`OnCompleted`) | push `ChangeStream<C>` / `ValueStream<T>` | pull **Proposition 3 Dual API**: Layer A affine state machines (`apply_into`) + Layer B `ChangePipe<C>` / `ValuePipe<T>` |
| Errors & panics | exceptions, `OnError` | `Result`, `catch_unwind` | typed `fails { ReactiveError \| CommandError \| CollectionError }`, no `catch_unwind` |
| Ownership | `IDisposable`, `CompositeDisposable` | RAII `Drop`, `Arc` | Blood `linear struct` handles with explicit `.share()`, `.close()`, `.dispose()` |
| Closures | delegates / lambdas | `Arc<dyn Fn>` | second-class inline `{ x => ... }` (Layer A), functor traits + single-thread `*_fn` (Layer B) |
| Schedulers | `ObserveOn`, `RxApp.MainThreadScheduler` | `Arc<dyn Scheduler>` | `shareable service Scheduler` (`ManualScheduler` virtual clock, `TasksScheduler` live clock); no `ObserveOn` |
| Diagnostics | custom counters | `#[cfg(feature = "diagnostics")]` | `shareable service Diagnostics default Diagnostics.Noop` + `layer Diagnostics.Live` |
| Aggregation | typed overloads | `TypeId` / `Any` `RunningTotal` | `pub trait Numeric` + `@derive(Copy, Eq)` `NumericAcc` (`Float`, `Signed`, `Unsigned`) |
| Re-entrancy / cycles | runtime rules | `thread_local!` | `Mutex.is_held_by_current_task` (`NestedUpdate`) + explicit `EvalStack` (`ReactiveError.Cycle`) |
| Paging | `PageRequest` is **one-based** | zero-based | `PageRequest` is **zero-based** |
| Async work | `Task` / `IObservable` | `futures` + worker threads | `std.tasks` (`scope`, named `fn` `fork`, `Channel`, `CancelToken`) |
| Non-goals | `OfType`, Rx interop | `AnyItem` / `of_type` | no `rxrust` (`changes_rx`), no `dyn Any` `of_type`/`AnyItem`, no `SortReason`/`ConnectionStatus::{Errored, Completed}` |

## DynamicData API map

### Sources

| DynamicData | BReactive |
|---|---|
| `new SourceList<T>()` | `SourceList.empty<T>()`, `SourceList.new(items)` |
| `new SourceCache<T, TKey>(keySelector)` | `SourceCache.new<K, T>()` (2 type params; explicit key methods) |
| `Edit(updater => ...)` | `edit { mut u => ... }` (`ListUpdater` / `CacheUpdater`) |
| `AddOrUpdate`, `Remove`, `RemoveKey`, `Clear`, `Refresh` | snake_case equivalents (`add_or_update_key`, `remove_key`, `clear`, `refresh_key`) |
| `EditDiff(items, comparer)` | `edit_diff`, `edit_diff_by`, `edit_diff_with` (reusable `*DiffWorkspace`) |
| `Lookup(key)` | `lookup(key)` returning `Option<T>` |
| `Connect()`, `Preview()`, `Changes` | `connect()`, `preview()`, `changes()` |
| `CountChanged` | `count_changed()` (`CountChangedPipe`) |
| `Watch(key)`, `WatchValue(key)` | `watch`, `watch_value`, `watch_optional` |
| `SuspendNotifications()` | `suspend_notifications()` |
| `AsObservableList()`, `AsObservableCache()` | `as_observable_list()`, `as_observable_cache()`, `ObservableListView`, `ObservableCacheView` |
| `ToObservableChangeSet()` | `ListValueAdapterState`, `CacheValueAdapterState`, `ValueTo*ChangeSetPipe` |
| `PopulateInto`, `PopulateFrom` | `populate_{list,cache}_{into,from,from_batches}`, `ListPopulator`, `CachePopulator` |

### Operators

| DynamicData | BReactive |
|---|---|
| `Filter` (static / state / dynamic / observable) | `{List,Cache}Filter`, `{List,Cache}DynamicFilter`, `{List,Cache}Filter*Pipe`, `{List,Cache}FilterOnObservable` |
| `Transform`, `TransformSafe`, `TransformMany`, `TransformAsync` | `{List,Cache}Transform*`, `CacheTransformInline`, `{List,Cache}TransformSafe*`, `*TransformMany*`, `*AsyncTransform*` |
| `Sort`, `SortAndPage`, `SortAndVirtualize` | `ListSort*`, `CacheKeyedSort*`, `CacheSortedPage`, `CacheSortedVirtualize` |
| `Page`, `Virtualise`, `Top` | `{List,Cache}Page`, `{List,Cache}Virtualize`, `page_*`, `virtualize_*`, `top_list`, `top_keyed` |
| `Group`, `GroupWithImmutableState` | `CacheGroup`, `ListGroup`, `CacheGroupBy`, `Immutable*Grouper`, `*GroupPipe` |
| `InnerJoin`, `LeftJoin`, `RightJoin`, `FullJoin`, `...JoinMany` | `CacheJoin`, `CacheJoinMany`, `{inner,left,right,full}_join{,_many}{,_fn}` |
| `And`, `Or`, `Xor`, `Except` (static and dynamic) | `{cache,list}_{and,or,xor,except}{,_many}`, `Dynamic{Cache,List}CombinePipe` |
| `TransformToTree` | `CacheTree` (`TreeNode`, `TreeSubNode`), `transform_to_tree{,_with_predicate}{,_fn}` |
| `AutoRefresh` | `CacheAutoRefresh`, `ListAutoRefresh`, `*AutoRefreshPipe` (compose with `BatchTimed` for buffering) |
| `DisposeMany`, `AsyncDisposeMany` | `DisposeItem`, `AsyncDisposeItem`, `FallibleAsyncDisposeItem`, `*DisposePipe`, `CacheAsyncDisposePipe` |
| `OnItemAdded/Removed/Updated/Refreshed`, `InvokeEvaluate` | `on_{list,cache}_item_*`, `EvaluateItem`, `eval_*_batch`, `*EvalPipe` |
| `DistinctValues` | `ListDistinct`, `CacheDistinct`, `*DistinctPipe` |
| `TrueForAll`, `TrueForAny` | `{Cache,List}TrueForItemState`, `TrueForState`, `CacheTrueForPipe` |
| `QueryWhenChanged` | `ListQueryState`, `CacheQueryState` (`CacheQuery<K, T>`) |
| `Count`, `Sum`, `Avg`, `Max`, `Min`, `StdDev` | `*Count*`, `*IsEmpty*`, `*Sum*` (`Numeric`), `*Avg*`, `*StdDev*`, `*Extreme*` |
| `LimitSizeTo`, `ExpireAfter` | `{Cache,List}Limit*`, `Source*Limiter`, `{Cache,List}Expire*`, `expire_source_*` |
| `Switch`, `RefCount` | `{List,Cache}SourceSwitch`, `{List,Cache}RefCountHub` / `*Sub` |
| `StartWithEmpty`, `NotEmpty`, `SkipInitial`, `DeferUntilLoaded` | `StartWithEmpty*`, `not_empty`, `SkipInitial*`, `DeferUntilLoaded*` |
| `BufferInitial`, `Batch`, `BatchIf`, `BufferIf`, `MonitorStatus` | `BufferInitial*`, `BatchTimed*`, `BatchCount*`, `BatchIf*` (`buffer_if*`), `MonitorStatus*` (`StreamStatus`) |
| `CollectUpdateStats` | `shareable service Diagnostics default Diagnostics.Noop`, `layer Diagnostics.Live` |
| `OfType` | **Non-goal** (use a closed enum + `CacheFilterMap` / `ListFilterMap`) |

## ReactiveUI map

| ReactiveUI | BReactive |
|---|---|
| `[Reactive]` property, `RaiseAndSetIfChanged` | `Signal<T>` with `set` |
| `WhenAnyValue(x => x.A)` | `signal.values()` / `signal.changes()` |
| `WhenAnyValue(x => x.A, x => x.B, ...)` | `Computed1..3` (`combine2_*_fn`, `combine3_*_fn`) |
| `ObservableAsPropertyHelper` (`ToProperty`) | `Computed1..3`, or `ComputedFromStream<T>` |
| `ReactiveCommand.Create` / `CreateFromTask` | `Command` / `AsyncCommand` (pass action closure to `.execute(...)`) |
| `canExecute` / `IsExecuting` | `with_can_execute(ReadSignal<bool>)` / `is_executing()` |
| `ThrownExceptions` | `fails { CommandError }` and `CommandState.Failed(str)` |
| `MessageBus` | `EventBus<T>` / `EventStream<T>` |
| `IActivatableViewModel`, `ViewModelActivator` | `ViewModelActivator`, `ActivationToken`, `PendingActivation` |
| `DisposeWith`, `CompositeDisposable` | `dispose_with`, `DisposeBag`, `CompositeSubscription` |
| `ObserveOn` | pull mailboxes drained on the UI frame loop |

## Behaviors that may surprise you

- **`Command` does not store its action closure:** pass the action inline to `cmd.execute() { ... }` because Blood closures are second-class.
- **`PageRequest` is zero-based and unclamped:** reset to `PageRequest.new(0, size)` when filters narrow results.
- **`NestedUpdate` rejects same-thread re-entry** immediately via `Mutex.is_held_by_current_task` instead of recursing or deadlocking.
- **`count` stays silent on an always-empty source:** seed `0` or use `CacheIsEmptyPipe` / `ListIsEmptyPipe`.
- **`Fn*` wrappers are single-thread only:** use ZST/data functor structs for cross-thread `Portable + Shareable` pipelines.

Next: [Contributing and releases](./contributing.md).
