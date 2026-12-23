---
title: Item lifecycle
description: Subscribe to per-item updates, filter on per-item streams, run lifecycle hooks, and dispose item resources in BReactive.
group: Collections
order: 130
---

Items are often more than plain data. A row model may carry a `Signal`, a file entry may track a resource handle, or a job may require asynchronous cleanup. The operators in `src/ops_lifecycle.blood`, `src/ops_transform.blood`, `src/ops_filter.blood`, `src/ops_true_for.blood`, and `src/ops_switch_merge.blood` track per-item state across arrivals, updates, refreshes, removals, clears, and teardown.

Every lifecycle state machine expects explicit cleanup in Blood: linear pipe handles (`ListDisposePipe`, `CacheDisposePipe`, `CacheAsyncDisposePipe`, `CacheTrueForPipe`, `CacheMergeManyPipe`) must be closed via `.close(...)`, `.close_and_await(...)`, or `.into_pipe(...)`.

| You want | Use |
|---|---|
| a filter, sort, or group to re-evaluate when an item changes | `CacheAutoRefresh`, `ListAutoRefresh`, `CacheAutoRefreshPipe`, `ListAutoRefreshPipe` |
| to show an item only while a per-item boolean is `true` | `CacheFilterOnObservable`, `ListFilterOnObservable` |
| to merge several collection change streams into one | `merge_list_change_sets`, `merge_cache_change_sets` (`ListMergeManyPipe`, `CacheMergeManyPipe`) |
| to react to items arriving, updating, refreshing, or leaving | `on_list_item_*`, `on_cache_item_*` |
| to finalize resources when items leave or are replaced | `DisposeItem`, `ListDisposeState`, `CacheDisposeState`, `ListDisposePipe`, `CacheDisposePipe` |
| to finalize resources asynchronously on worker tasks | `AsyncDisposeItem`, `FallibleAsyncDisposeItem`, `async_dispose_many*`, `CacheAsyncDisposePipe` |
| to run an evaluation hook on refreshed items | `EvaluateItem`, `eval_cache_batch`, `eval_list_batch`, `invoke_cache_evaluate_with` |
| "all match" or "any matches" over items or per-item streams | `CacheTrueForItemState`, `ListTrueForItemState`, `TrueForState`, `CacheTrueForPipe` |

:::note Differences from upstream `dXn.Reactive`
BReactive does not ship `auto_refresh_buffered` (compose `CacheAutoRefresh` with `BatchTimed` / `OperatorTimer` from [Stream control and aggregation](./stream-control.md#stream-controls) instead), `transform_on_observable`, `group_on_observable`, `subscribe_many`, or `when_value_changed*`. Use `on_cache_item_*`, `CacheDisposeState` / `ListDisposeState`, `DisposeBag`, and `Signal.values()` / `Signal.changes()` directly.
:::

## Auto-refresh

`CacheAutoRefresh<K, T>` and `ListAutoRefresh<T>` (Layer A) remember live items so you can emit targeted `Refresh` batches when a predicate matches or when an external `ValuePipe` trigger fires. Refreshes flow downstream so filters re-test items, sorts reposition them, and groupers move them without replacing the item itself.

```blood
namespace breactive_docs_example

priv fn example_auto_refresh() {
    let refreshes = CacheAutoRefresh.new<u64, u64>()
    let src: ChangeSet<CacheChange<u64, u64>> = ChangeSet.new([
        CacheChange.Add { key: 1, current: 10, current_index: .Some(0) },
        CacheChange.Add { key: 2, current: 100, current_index: .Some(1) },
    ], 1)
    let _forwarded = refreshes.apply_source(src)

    // Inject a Refresh for matching keys without replacing entries.
    let maybe_batch = refreshes.refresh_matching { key, _val => key == 1 }
    match maybe_batch {
        .Some(batch) => assert batch.len() == 1
        .None => assert false
    }
}
```

For Layer B pull pipelines, wrap an upstream `ChangePipe` and a trigger `ValuePipe<Trig>` with `CacheAutoRefreshPipe.new(move upstream, move trigger)` or `ListAutoRefreshPipe.new(move upstream, move trigger)`.

:::warning Prefer `changes()` over `values()` for refresh triggers
`Signal.values()` delivers the current value immediately when subscribed. Passing it as a refresh trigger fires an unnecessary startup refresh across every item. Use `Signal.changes()` (or another stream that emits only on change) when you only want subsequent edits to trigger refreshes.
:::

To coalesce high-frequency refresh bursts, place `BatchTimed<C>` or `BatchTimedPipe` downstream of auto-refresh, driven by `shareable service Scheduler` (see [Concurrency and platforms](./concurrency.md#schedulers)).

## Filtering on per-item streams

`CacheFilterOnObservable<K, T>` and `ListFilterOnObservable<T>` show an item only while its per-item boolean state is `true`; items stay hidden until toggled `true`. Both track monotonic item generations (`generation_of`) so stale notifications from an older item version are ignored after an update or removal.

```blood
namespace breactive_docs_example

priv fn example_filter_on_observable() {
    let f = CacheFilterOnObservable.new<u64, str>()
    let src: ChangeSet<CacheChange<u64, str>> = ChangeSet.new([
        CacheChange.Add { key: 1, current: "bg", current_index: .Some(0) },
        CacheChange.Add { key: 2, current: "overlay", current_index: .Some(1) },
    ], 1)
    let initial = f.apply_source(src) { _k, _v, _gen => {} }
    assert initial.is_none()

    let gen1 = f.generation_of(1) ?? 0
    match f.toggle(1, gen1, true) {
        .Some(shown) => assert shown.len() == 1
        .None => assert false
    }
}
```

## Merging collection streams

When combining a fixed set of collection change streams, use `ListMergeManyPipe<T>` (`merge_list_change_sets`) or `CacheMergeManyPipe<K, T>` (`merge_cache_change_sets`). For caches, the first source owning a key wins on duplicate keys; `CacheMergeManyPipe.poll_by` lets a comparator pick the winner. Two-stream merges are available via `ListMergePipe` and `CacheMergePipe` (see [Materialization and population](./materialization.md#merging-fixed-sets-of-streams)).

## Lifecycle callbacks

These helpers inspect each change and **return the original `ChangeSet` unchanged** for side effects tied to item arrival, update, refresh, or removal:

| Function | Runs for |
|---|---|
| `on_list_item_added(move batch, action)` | each added list item (including `AddRange`) |
| `on_list_item_removed(move batch, action)` | each removed list item (including `RemoveRange` and `Clear`) |
| `on_list_item_refreshed(move batch, action)` | each refreshed list item |
| `on_cache_item_added(move batch, action)` | each added cache `(key, item)` |
| `on_cache_item_updated(move batch, action)` | each updated cache `(key, current, previous)` |
| `on_cache_item_removed(move batch, action)` | each removed cache `(key, previous)` (including `Clear`) |
| `on_cache_item_refreshed(move batch, action)` | each refreshed cache `(key, item)` |

For per-item `Subscription` tracking without a built-in `subscribe_many`, store handles inside your own keyed `DisposeBag` or `CompositeSubscription` driven by `on_cache_item_added` and `on_cache_item_removed`, and call `.close()` when tearing down the view (see [Lifetimes and disposal](./lifetimes.md)).

## Disposing items

Items that own resources should be finalized when removed, replaced, cleared, or when the downstream pipe closes. BReactive provides Layer A state trackers (`ListDisposeState<T>`, `CacheDisposeState<K, T>`) and Layer B linear pipes (`ListDisposePipe<T, P>`, `CacheDisposePipe<K, T, P>`).

| Type / Trait | Role |
|---|---|
| `DisposeItem` | synchronous `dispose(item)` hook invoked on removal, replacement, and pipe close |
| `EvaluateItem` | evaluation hook invoked on `Refresh` before forwarding (`eval_cache_batch`, `eval_list_batch`, `invoke_cache_evaluate_with`, `CacheEvalPipe`, `ListEvalPipe`) |
| `ListDisposeState<T>` / `CacheDisposeState<K, T>` | track live items; `apply_batch_by` skips disposing equal replacements, and `take_remaining` drains live items on teardown |
| `ListDisposePipe<T, P>` / `CacheDisposePipe<K, T, P>` | forward batches first, then finalize removed/replaced items; `.close(...)` disposes remaining items and returns the upstream pipe |

```blood
namespace breactive_docs_example

@derive(Copy, Eq)
pub struct FileRow {
    pub id: u64
    pub rev: u64
}

impl DisposeItem for FileRow {
    fn dispose(item: FileRow) {
        // Release external resource handle identified by item.id.
        let _id = item.id
    }
}

priv fn example_dispose_state() {
    let st = CacheDisposeState.new<u64, FileRow>()
    let b1: ChangeSet<CacheChange<u64, FileRow>> = ChangeSet.new([
        CacheChange.Add { key: 1, current: FileRow { id: 1, rev: 1 }, current_index: .Some(0) },
    ], 1)
    let disposed1 = st.apply_batch_by(b1) { a, b => a == b }
    assert disposed1.is_empty()

    // Replacing key 1 with a new revision returns the previous entry for finalization.
    let b2: ChangeSet<CacheChange<u64, FileRow>> = ChangeSet.new([
        CacheChange.Update {
            key: 1,
            current: FileRow { id: 1, rev: 2 },
            previous: FileRow { id: 1, rev: 1 },
            current_index: .Some(0),
            previous_index: .Some(0),
        },
    ], 2)
    let disposed2 = st.apply_batch_by(b2) { a, b => a == b }
    assert disposed2.len() == 1
    assert disposed2[0].value.rev == 1

    // Teardown drains all remaining items.
    let rem = st.take_remaining()
    assert rem.len() == 1
}
```

### Asynchronous disposal

Because Blood traits cannot declare associated `Future` types or `needs` rows directly, `AsyncDisposeItem` and `FallibleAsyncDisposeItem` are pure traits executed via `std.tasks`:

- `async_dispose_many(items)` and `async_dispose_many_fallible(items)` run finalizers concurrently via `std.tasks.for_n_unordered` (requiring `needs { std.tasks.Tasks }`) and return counts in `AsyncDisposeResult { succeeded, failed }`.
- `CacheAsyncDisposePipe<K, T, P>` queues removed and replaced entries as batches are polled (`queued_count()`, `is_completed()`), runs them with `flush_async()` / `flush_fallible()`, and drains remaining items on `close_and_await(...)`.
- Unlike Rust's `catch_unwind`, Blood propagates typed failures via `FallibleAsyncDisposeItem` and `Result` rather than catching panics.

## All and any over per-item streams

`src/ops_true_for.blood` implements both item-predicate tracking and per-item observable streams:

- **Direct item predicates:** `CacheTrueForItemState<K, T>` and `ListTrueForItemState<T>` parameterized by `TrueForMode` (`All` or `Any`). Call `ensure_initial()` to emit the initial boolean reflecting an empty or populated collection.
- **Per-item observable streams:** `TrueForState<K, T, U>` (Layer A) and `CacheTrueForPipe<K, T, U, P, Sub, Sel, Cond>` (Layer B, constructed with `CacheTrueForPipe.all` or `CacheTrueForPipe.any` using `KeyedStreamFactory` and `ItemValuePredicate`). Child streams are tracked in a linear `Vec` via `push_linear` / `pop_linear`; values emitted during initial setup fold into the start evaluation without flickering `false`, and errors propagate without leaking child handles.

Next: [Stream control and aggregation](./stream-control.md).
