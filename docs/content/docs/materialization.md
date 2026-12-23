---
title: Materialization and population
description: End pipelines in observable wrappers, feed sources from streams and snapshot diffs, bound them with limits and expiry, and share them with ref_count.
group: Collections
order: 150
---

Pipelines end somewhere and begin somewhere. **Materialization** turns a change stream back into queryable state (`src/observable.blood`). **Population** feeds a source from a value stream (`src/ops_populate.blood`) or a full snapshot diff (`src/diff.blood`). **Bounding** keeps collections finite (`src/ops_limit.blood`, `src/ops_expire.blood`). **Composition** switches between sources and shares pipelines (`src/ops_switch_merge.blood`, `src/ops_ref_count.blood`).

## Observable wrappers

`ObservableList<T>` and `ObservableCache<K, T>` are **read-only linear handles** over existing sources with the same queries and stream openers (`items`, `len` / `count`, `is_empty`, `version`, `read`, `connect`, `changes`, `preview`, `count_changed`, and for caches `contains_key`, `lookup`, `keys`, `key_values`, `watch`, `watch_value`, `watch_optional`), but no mutators. Share handles with `.share()` and release them with `.close()`.

To materialize any `ChangePipe` without allocating a backing `SourceList` or `SourceCache`, use `ObservableListView<T, P>` or `ObservableCacheView<K, T, P>`. Call `.sync()` to pull pending batches into the local snapshot, read state via `.items()`, `.lookup()`, `.keys()`, or `.version()`, and reclaim the upstream pipe via `.into_pipe()`.

| Type | Backing |
|---|---|
| `source.as_observable_list()` / `ObservableList.from_source(source)` | read-only handle sharing an existing `SourceList<T>` |
| `source.as_observable_cache()` / `ObservableCache.from_source(source)` | read-only handle sharing an existing `SourceCache<K, T>` |
| `ObservableListView.new(move pipe)` | local materialized list kept current on `.sync()` |
| `ObservableCacheView.new(move pipe)` | local materialized cache keeping stream keys and positions on `.sync()` |

Expose observable wrappers as the public surface of a service or ViewModel while keeping the mutable `SourceList` or `SourceCache` private.

For ergonomic pipelines, open a fluent `ListStream` or `CacheStream` via `source.stream()?` (`src/fluent.blood`), chain operators (`.filter_fn`, `.transform`, `.sort_fn`, `.sort_keyed_fn`, `.page`, `.virtualize`, `.limit_size_to`, `.distinct`), materialize with `.as_observable_list()` / `.as_observable_cache()`, and close the entire pipeline in one call via `ClosePipe`:

```blood
namespace breactive_docs_example

priv fn asc_i64(a: i64, b: i64) -> Ordering { a.cmp(b) }

priv fn example_observable_view() -> () fails { CollectionError } {
    // 1. Seed a SourceList with defer cleanup.
    let source: SourceList<i64> = SourceList.new([3i64, 1i64, 2i64])
    defer SourceList.close(move source)

    // 2. Chain sort -> live view; ObservableListView.close closes every upstream stage.
    let view = source
        .stream()?
        .sort_fn(asc_i64)
        .as_observable_list()
    defer ObservableListView.close(move view)

    assert view.items()? == [1i64, 2i64, 3i64]

    // 3. Subsequent source edits flow incrementally into the view.
    let _b = source.push(0i64)?
    assert view.items()? == [0i64, 1i64, 2i64, 3i64]
}
```

For mirroring into a caller-owned `Vec<T>`, use `apply_list_changes` (`src/diff.blood`) or `apply_cache_clone_changes` (`src/ops_side_effect.blood`) (BReactive does not ship a `bind_to_vec` background subscription).

## Population

`src/ops_populate.blood` feeds existing sources from `ChangePipe` or `ValuePipe` inputs and adapts `ValuePipe` streams into change sets.

### Feeding an existing source

| Function | Input | Behavior |
|---|---|---|
| `populate_list_into(mut pipe, dst)` | `ChangePipe<ListChange<T>>` | applies each batch in one `dst.edit` |
| `populate_cache_into(mut pipe, dst)` | `ChangePipe<CacheChange<K, T>>` | preserves the stream's keys and positions |
| `populate_list_from(mut pipe, dst)` | `ValuePipe<T>` | appends each emitted item |
| `populate_list_from_batches(mut pipe, dst)` | `ValuePipe<Vec<T>>` | appends each `Vec<T>` as a range |
| `populate_cache_from(mut pipe, dst, key_fn)` | `ValuePipe<T>` | adds or updates each emitted item |
| `populate_cache_from_batches(mut pipe, dst, key_fn)` | `ValuePipe<Vec<T>>` | adds or updates each batch in one edit |

Because linear `pipe: P` (`P: ?Discard`) cannot be abandoned across `?` returns, `populate_*` helpers borrow `mut pipe: P` and return the count of applied batches/items (`fails { CollectionError }`).

For retry-safe delivery when a destination edit may fail (for example `CollectionError.Contended` or `CollectionError.NestedUpdate`), use `ListPopulator<T, P>` or `CachePopulator<K, T, P>`. Failed batches stay buffered in a `std.VecDeque` in FIFO order and retry on the next step; `step_collect_errors()` returns `(applied, Vec<CollectionError>)` and `step_with_errors(on_error)` invokes a callback outside the retry loop.

### Adapting a `ValuePipe` to a change stream

- Layer A: `ListValueAdapterState<T>` (`push_value`, `push_batch`) and `CacheValueAdapterState<K, T>` (`upsert_value`, `upsert_batch`).
- Layer B: `ValueToListChangeSetPipe<P, T>` and `ValueToCacheChangeSetPipe<P, K, T, KS>`.
- Options: `ChangeSetAdapterOptions.default_options()`, `.limit(size)`, and `.with_expire_after(...)`. Cache limits evict the least recently added or updated key (size `0` traps/is invalid — validate user inputs first).

:::note No `create_*_change_stream` factory
BReactive does not wrap imperative producers in `create_list_change_stream` / `create_cache_change_stream`. Construct a `SourceList` or `SourceCache`, call `.share()` to hand a writer handle to the producer, connect readers with `.connect()`, and close every handle explicitly on teardown.
:::

## Snapshot diff bridges

When an API produces complete snapshots (polls, file listings, queries), `src/diff.blood` computes minimal incremental deltas while keeping row identity and reusing scratch `Vec` buffers (Trap 2):

| Type / Function | Input | Behavior |
|---|---|---|
| `diff_list`, `diff_list_by`, `diff_list_by_with` | `[T]` old and new slices | positional list diff; `*_with` reuses `ListDiffWorkspace` for 0 steady-state heap allocations |
| `minimal_moves_within` | key sequences + `CacheDiffWorkspace<K>` | minimal `Move` emission |
| `ListSnapshotDiffer<T>` | successive `[T]` snapshots | retains previous snapshot and emits `ChangeSet<ListChange<T>>` |
| `CacheSnapshotDiffer<K, T>` | successive `[T]` snapshots + `key_fn` | emits removes, updates, adds, and moves |
| `OptionalSnapshotDiffer<K, T>` | successive `Option<T>` values | emits changes for a zero-or-one item cache |
| `SourceList.edit_diff*` / `SourceCache.edit_diff*` | snapshot directly into a source | publishes only changed items (`edit_diff_with` reuses a workspace) |

## Size limits

`src/ops_limit.blood` bounds collections using an O(1) amortized `WriteOrder` (`std.VecDeque` + `Map` with compaction) and `KeyOrder<K>`:

| Type / Function | Applies to | Effect |
|---|---|---|
| `CacheLimit<K, T>`, `ListLimit<T>` | Layer A state | keeps the `max_size` newest entries; `apply_with_expired` returns evicted entries |
| `limit_cache_size_to` (`CacheLimitPipe`), `limit_list_size_to` (`ListLimitPipe`) | Layer B `ChangePipe` | bounds the **view** without touching the source (`poll_with_expired` reports evictions) |
| `SourceCacheLimiter<K, T>`, `SourceListLimiter<T>` | live source handle | `attach`, `poll_expired`, and `close`; removes oldest entries from the **source** itself (oldest-first expired order) |

Use a **view** limiter when only one screen should cap rows, and a **source** limiter when canonical memory must stay bounded.

## Expiration

`src/ops_expire.blood` drives item expiration via an O(log n) `ExpiryQueue<I>` min-heap + position map (`peak_len <= live`) and `ExpiryTimer` wired to `shareable service Scheduler`:

| Type / Function | Effect |
|---|---|
| `TtlSelector<T>` / `FnTtlSelector<T>` | returns `Option<u64>` TTL in nanoseconds (`.None` keeps the item) |
| `CacheExpireState<K, T>`, `ListExpireState<T>` | Layer A stream expiration (`apply_source_with`, `expire_due`) |
| `CacheExpirePipe`, `ListExpirePipe` (`cache_expire_after_fn`, `list_expire_after_fn`) | Layer B stream expiration (`poll`, `on_timer_fired`, `close`) |
| `SourceCacheExpireState`, `SourceListExpireState`, `expire_source_cache`, `expire_source_list` | removes expired items from the backing source itself |

Adding, updating (caches), or replacing (lists) an item resets its deadline; refreshes and moves do not. Removing an item early cancels its entry from `ExpiryQueue` immediately. Drive tests deterministically with `ManualScheduler` (no sleeps required).

## Switching sources

`ListSourceSwitch<T>` and `CacheSourceSwitch<K, T>` (`src/ops_switch_merge.blood`) follow the latest inner source, built on Layer A `ListSwitchState<T>` and `CacheSwitchState<K, T>`. Calling `switch_to` or `switch_to_with_errors` clears the previous source's items, increments the generation counter so stale notifications from the previous inner are ignored, closes the old connection, and connects the new one.

## Sharing a pipeline: `ref_count`

Each `connect()` builds its own delivery mailbox and operator chain. When multiple consumers need one shared pipeline, `src/ops_ref_count.blood` provides `ListRefCountHub<T>` / `ListRefCountSub<T>` and `CacheRefCountHub<K, T>` / `CacheRefCountSub<K, T>`:

- Uses `RefCountPhase` (`Idle`, `Starting`, `Connected`) with `active_gen` rollback and stale-generation rejection (`finish_start`, `rollback_start`).
- Tracks keyed snapshot state with `KeyOrder<K>` (replacing upstream's O(n) `Vec<K>` linear scan).
- Delivers snapshot-before-live `VersionedChangeSet` batches through `DeliveryQueue` (preserving Trap 1 single-subscriber direct-move and Trap 3 O(1) atomic `has_pending()`).
- Closing the last `ListRefCountSub` / `CacheRefCountSub` returns `true` so the caller tears down the upstream connection.

## Merging fixed sets of streams

`src/ops_switch_merge.blood` provides:

- Two-stream: `ListMergePipe` and `CacheMergePipe` (Layer A: `ListMergeState`, `CacheMergeState`).
- Multi-stream: `merge_list_change_sets` (`ListMergeManyPipe`) and `merge_cache_change_sets` (`CacheMergeManyPipe`, with `poll_by` comparator tie-breaking when a key appears in multiple inputs).

## `Option` helpers

`src/ops_option.blood` provides standalone helpers and `ValuePipe` adapters over `Option<T>`:

- Value helpers: `option_convert_some`, `option_convert_some_optional`, `option_convert_or`, `option_or_else`, `option_on_some`, `option_on_none`, `option_value_or_result`.
- Collection helpers: `ItemWithIndex<T>`, `duplicates_by`, `first_or_optional`, `index_of_optional`, `index_of_optional_by`, `index_of_many`, `index_of_many_with`.
- Batch helpers: `filter_some_batch`, `map_some_batch`, `map_some_optional_batch`, `unwrap_or_batch`, `unwrap_or_default_batch`, `value_or_result_batch`.
- Layer B `ValuePipe` adapters: `FilterSomePipe`, `MapSomePipe`, `MapSomeOptionalPipe`, `UnwrapOrPipe`, `UnwrapOrDefaultPipe`, `ValueOrResultPipe`.
- Cache/list step helpers: `filter_some_cache_pipe_step`, `filter_some_list_pipe_step`.

Next: [Choosing an operator](./choosing-operators.md).
