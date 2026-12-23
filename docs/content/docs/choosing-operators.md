---
title: Choosing an operator
description: Decision tables mapping reactive collection behaviors onto BReactive's Layer A state machines and Layer B ChangePipe wrappers.
group: Collections
order: 160
---

BReactive follows the **Proposition 3 Dual API**:

- **Layer A (affine state machines):** plain structs like `CacheFilter`, `CacheKeyedSort`, `CachePage`, `CacheGroup`, and `CacheJoin`. They accept inline second-class closures `{ x => ... }`, keep reusable scratch `Vec` buffers, and expose `apply_into` methods capable of **zero steady-state heap allocations** (verified under `@budget(max_heap_allocs: 0)`).
- **Layer B (`ChangePipe<C>` / `ValuePipe<T>` wrappers):** composable linear/affine pipe adapters backed by functor traits (`Predicate`, `StatePredicate`, `OwnedMapper`, `FallibleMapper`, `KeySelector`, `Comparer`) and single-thread `*_fn` shorthands.

Use the tables below to choose the right primitive or operator.

## Start from the data

| You have | Use | Why |
|---|---|---|
| One value that changes | `Signal<T>` (`ReadSignal<T>`) | [Signals](./signals.md) |
| A value derived from 1-3 readables | `Computed1`, `Computed2`, `Computed3` | glitch-free, Trap 3 `EpochWatch` O(1) fast path |
| A value held from a stream | `ComputedFromStream<T>` | bridges `ValuePipe` / streams to `ReadSignal<T>` |
| A one-shot event ("saved") | `EventBus<T>` / `EventStream<T>` | non-replaying; supports non-`Clone` `T` via `emit_single` |
| Items with a stable key | `SourceCache<K, T>` | keys, keyed sorting, joins, `watch(key)` |
| Items where position/duplicates matter | `SourceList<T>` | indexes, `AddRange`, `Move` |
| Full snapshots from a poll or query | `edit_diff*` or `*SnapshotDiffer` | minimal changes, row identity preserved |
| Stream of single items or batches | `populate_*`, `ValueTo*ChangeSetPipe` | [Materialization](./materialization.md) |

## Which items appear

| You want | Use |
|---|---|
| a fixed condition | `ListFilter` / `CacheFilter`, `ListFilterPipe` / `CacheFilterPipe` (`from_fn`) |
| a condition driven by a state value/stream | `ListDynamicFilter` / `CacheDynamicFilter`, `ListFilterWithStatePipe` / `CacheFilterWithStatePipe` |
| a predicate chosen at runtime | `ListFilterDynamicPipe` / `CacheFilterDynamicPipe` |
| per-item visibility stream | `CacheFilterOnObservable` / `ListFilterOnObservable` |
| filter and map in one pass | `ListFilterMap` / `CacheFilterMap`, `ListFilterMapPipe` / `CacheFilterMapPipe` |
| ignore or include updates selectively | `ignore_cache_updates_when`, `include_cache_updates_when`, or `add_or_update_if_changed` |
| immutable batch filtering | `filter_immutable_list_batch`, `filter_immutable_cache_batch` |
| set union / intersection / xor / difference | `cache_{and,or,xor,except}{,_many}`, `list_{and,or,xor,except}{,_many}`, `Dynamic{Cache,List}CombinePipe` |
| all / any item matches a condition or stream | `CacheTrueForItemState`, `ListTrueForItemState`, `TrueForState`, `CacheTrueForPipe` |

:::note Non-goal: no open `dyn Any` / `of_type`
BReactive intentionally omits `of_type::<U>()` and `AnyItem`. Model heterogeneous rows with a closed Blood `enum` and filter with `CacheFilterMap` / `ListFilterMap`.
:::

## What each item looks like

| You want | Use |
|---|---|
| a pure projection | `ListTransform` / `CacheTransform`, `ListTransformPipe` / `CacheTransformPipe` |
| in-place update preserving projection state | `CacheTransformInline` |
| a fallible projection that keeps errors per item | `ListTransformSafe` / `CacheTransformSafe`, `CacheTransformSafePipe`, `try_transform_cache_batch` |
| recomputing on refreshes or forced passes | `with_refresh(true)`, `force_transform` |
| several children per item | `ListTransformMany` / `CacheTransformMany`, `ListTransformManyPipe` |
| bounded async worker projections | `CacheAsyncTransformState`, `ListAsyncTransformState`, `CacheAsyncTransformPipe`, `ListAsyncTransformPipe` (`std.tasks`) |
| immutable batch mapping | `transform_immutable_{cache,list}_batch` |

## In what order

| You want | Use |
|---|---|
| a sorted list from a list | `ListSort`, `ListSortPipe`, `sort_list_by`, `sort_list_fn`, `sort_list_by_key_fn` |
| a sorted grid keeping row identity | `CacheKeyedSort`, `CacheKeyedSortPipe`, `sort_keyed_by`, `sort_keyed_by_fn`, `sort_keyed_by_key_fn` |
| dynamic sort order changes | `set_comparer` with `SortOptions` reset thresholds |
| sorting a cache into list changes | `CacheSortToListPipe` |
| tracking output positions | `update_index` / `update_index_with` |

## How many are visible

| You want | Use |
|---|---|
| paged results with `PageRequest` / `PageResponse` | `ListPage` / `CachePage`, `page_list`, `page_keyed` |
| a scroll window with `VirtualRequest` / `VirtualResponse` | `ListVirtualize` / `CacheVirtualize`, `virtualize_list`, `virtualize_keyed` |
| combined sort + page / virtualize | `CacheSortedPage`, `CacheSortedVirtualize` |
| the first *n* items | `top_list(upstream, n)`, `top_keyed(upstream, n)` |
| a bounded feed (newest *n*) | `CacheLimit` / `ListLimit`, `limit_cache_size_to`, `limit_list_size_to`, `SourceCacheLimiter`, `SourceListLimiter` |
| timer-based item expiration | `CacheExpireState` / `ListExpireState`, `CacheExpirePipe` / `ListExpirePipe`, `expire_source_{cache,list}` |

## Summaries and structure

| You want | Use |
|---|---|
| count, emptiness, sum, average, std dev | `ListCount*` / `CacheCount*`, `ListIsEmpty*` / `CacheIsEmpty*`, `*Sum*` (`Numeric`), `*Avg*`, `*StdDev*` |
| min / max | `*Extreme*` (`TotalComparable`), or `CacheKeyedSort` + `top_keyed(1)` for large data |
| full collection snapshot per batch | `ListQueryState` / `CacheQueryState` (`CacheQuery<K, T>`) |
| live or immutable groups | `CacheGroup`, `ListGroup`, `CacheGroupBy`, `ImmutableCacheGrouper`, `ImmutableListGrouper`, `*GroupPipe` |
| distinct values / facets | `ListDistinct` / `CacheDistinct`, `ListDistinctPipe` / `CacheDistinctPipe` |
| 1:1 joins by key | `CacheJoin`, `{inner,left,right,full}_join{,_fn}` |
| 1:many joins | `CacheJoinMany`, `{inner,left,right,full}_join_many{,_fn}` |
| cycle-safe tree from parent IDs | `CacheTree` (`TreeNode`, `TreeSubNode`), `transform_to_tree{,_with_predicate}{,_fn}` |
| one key's updates without scanning all watchers | `SourceCache.watch`, `watch_value`, `watch_optional` |

## When it is delivered

| You want | Use |
|---|---|
| pause while dragging or importing | `BatchIf`, `batch_if`, `buffer_if`, `batch_if_with_timeout`, `buffer_if_with_timeout` |
| coalesce bursts over a time window | `BatchTimed`, `batch_timed` (`service Scheduler`) |
| flush every *n* changes | `BatchCount`, `batch_count` |
| coalesce the startup burst | `BufferInitial`, `buffer_initial` |
| loading state (`Pending` / `Loaded`) | `MonitorStatus`, `monitor_status` (`StreamStatus`) |
| skip the initial snapshot | `SkipInitial`, `skip_initial` |
| emit an initial empty batch | `StartWithEmpty`, `start_with_empty` |
| suppress empty batches | `filter_not_empty`, `not_empty` |
| filter by change reason | match `Change.reason()` (`ListChangeReason` / `CacheChangeReason`) |

## Lifetimes, sharing, and diagnostics

| You want | Use |
|---|---|
| re-evaluate items on external triggers | `CacheAutoRefresh`, `ListAutoRefresh`, `*AutoRefreshPipe` |
| item cleanup on remove / replace / close | `DisposeItem`, `AsyncDisposeItem`, `FallibleAsyncDisposeItem`, `*DisposePipe`, `CacheAsyncDisposePipe` |
| read-only handle over a source | `ObservableList`, `ObservableCache` |
| local materialized view of a pipe | `ObservableListView`, `ObservableCacheView` |
| share one upstream pipeline | `ListRefCountHub` / `CacheRefCountHub` |
| switch to the latest inner source | `ListSourceSwitch` / `CacheSourceSwitch` |
| tap batches or changes | `tap_*`, `OnChangesPipe`, `ForEachChangePipe`, `ForEachItemChangePipe` |
| runtime counters and gauges | `shareable service Diagnostics default Diagnostics.Noop`, `layer Diagnostics.Live` |

:::note Non-goals
BReactive omits `rxrust` (`changes_rx`), `dyn Any` `of_type`, legacy `SortReason`, and `ConnectionStatus::{Errored, Completed}`.
:::

## A worked Layer B pipeline

A filtered, keyed-sorted, paged view built with `*_fn` shorthands and materialized into an `ObservableListView` (explicitly unwinding every linear handle on exit):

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
priv fn close_cache_conn(move c: CacheConnection<u64, Person>) { c.close() }

priv fn example_pipeline() fails { CollectionError } {
    let people = SourceCache.new<u64, Person>()
    let _b1 = people.add_or_update_key(1, Person { id: 1, rank: 30, active: true })?
    let _b2 = people.add_or_update_key(2, Person { id: 2, rank: 10, active: true })?
    let _b3 = people.add_or_update_key(3, Person { id: 3, rank: 20, active: false })?
    let _b4 = people.add_or_update_key(4, Person { id: 4, rank: 5, active: true })?

    let conn = people.connect()?
    let filtered = CacheFilterPipe.from_fn(move conn, person_active)
    let sorted = sort_keyed_by_key_fn(move filtered, person_rank)
    let paged = page_keyed(move sorted, PageRequest.new(0, 2))
    let _batches = paged.poll()?

    // Visible page contains ranks 5 (id 4) and 10 (id 2).
    let sorted_back = paged.into_upstream()
    let filtered_back = sorted_back.into_upstream()
    filtered_back.close(close_cache_conn)
    people.close()
}
```

Next: [Application patterns](./application-patterns.md), then [Recipes](./recipes.md).
