---
title: Transforms
description: Map list and cache items incrementally with sync, inline, safe/fallible, forced, async (std.tasks), and one-to-many transforms in breactive.
group: Collections
order: 100
---

A transform projects each upstream item into a derived value (a row ViewModel, a label, a parsed record) while storing per-item projections so updates, moves, refreshes, and removals avoid recomputing unaffected items.

| Need | Layer A state machine | Layer B `ChangePipe` |
|---|---|---|
| Pure projection | `ListTransform`, `CacheTransform` | `ListTransformPipe`, `CacheTransformPipe` |
| Previous projection (list) or previous item (cache) | `ListTransform.apply_with_context`, `CacheTransform.apply_with_previous` | — |
| Persistent projection mutated in place | `CacheTransformInline` | — |
| Fallible parsing without breaking the pipeline | `ListTransformSafe`, `CacheTransformSafe` | `CacheTransformSafePipe` (`take_errors`) |
| Forced re-transform (theme/locale change) | `CacheTransform.force_transform`, `CacheTransformSafe.force_transform` | — |
| Bounded async transforms on `std.tasks` | `ListAsyncTransformState`, `CacheAsyncTransformState`, `CacheAsyncTransformManyState` | `ListAsyncTransformPipe`, `CacheAsyncTransformPipe` |
| One-to-many flattening | `ListTransformMany`, `CacheTransformMany` | `ListTransformManyPipe` |
| Stateless immutable mapping | `transform_immutable_list_batch`, `transform_immutable_cache_batch` | — |

## List transforms

`ListTransform<U>` (`new()`, `with_refresh(transform_on_refresh: bool)`, `destinations()`, `apply`, `apply_with_context`, `apply_with_mapper`):

- `apply(batch) { item => proj }` transforms each item; `Refresh` forwards the existing projection unless `with_refresh(true)` is used.
- `apply_with_context(batch) { item, prev_proj, idx => proj }` receives the previous **projection** (`Option<U>`) and its `u64` index so UI-only row state can be carried across replacements.
- Layer B `ListTransformPipe` uses `OwnedMapper<T, U>` (plus `with_refresh` and `from_u64_fn`).

```blood
pub fn list_transform_demo() -> () fails { CollectionError } {
    let nums: SourceList<u64> = SourceList.new<u64>([1, 2, 3])
    let conn: ListConnection<u64> = nums.connect()?
    let tx: ListTransform<u64> = ListTransform.new<u64>()

    for batch in conn.poll_changes()? {
        let _out = tx.apply(move batch) { n => n * 10 }
    }
    assert tx.destinations() == [10, 20, 30]

    let rep = nums.replace(1, 5)?
    let _out2 = tx.apply(move rep) { n => n * 10 }
    assert tx.destinations() == [10, 50, 30]

    ListConnection.close(move conn)
    SourceList.close(move nums)
}
```

## Cache transforms

`CacheTransform<K, T, U>` (`new()`, `with_refresh(bool)`, `apply`, `apply_with_key`, `apply_with_previous`, `force_transform`, `apply_with_mapper`):

- `apply(batch) { item => proj }` and `apply_with_key(batch) { item, key => proj }` project values while retaining keys and indexes.
- `apply_with_previous(batch) { current, prev_item, key => proj }` receives the previous **source item** (`Option<T>`). To reuse and mutate a persistent *projection* object per key, use `CacheTransformInline`.
- `force_transform(should_force, tx)` re-runs the projection for every tracked item matching `should_force(item, key)`.

### Inline transforms (`CacheTransformInline`)

`CacheTransformInline.apply(batch, create, update_inline)` creates one projection per key and mutates it in place on each `Update`, emitting a `Refresh` instead of replacing the object:

```blood
@derive(Eq, Show)
pub struct CounterRow {
    pub value: u64
    pub edits: u64
}

pub fn inline_transform_demo() -> () fails { CollectionError } {
    let src: SourceCache<u64, u64> = SourceCache.new<u64, u64>()
    let b1 = src.add_or_update_key(1, 10)?
    let b2 = src.add_or_update_key(1, 25)?

    let tx: CacheTransformInline<u64, u64, CounterRow> =
        CacheTransformInline.new<u64, u64, CounterRow>(false)
    let out1 = tx.apply(
        move b1,
        { v => CounterRow { value: v, edits: 0 } },
        { mut row, v => row.value = v; row.edits += 1 },
    )
    let out2 = tx.apply(
        move b2,
        { v => CounterRow { value: v, edits: 0 } },
        { mut row, v => row.value = v; row.edits += 1 },
    )
    assert out1.is_some()
    assert out2.is_some() // Refresh carrying CounterRow { value: 25, edits: 1 }

    SourceCache.close(move src)
}
```

## Fallible transforms (`transform_safe`)

Instead of catching panics with `catch_unwind`, fallible transforms accept typed `Result<U, E>` functions (or `FallibleMapper<T, U, E>`):

- Layer A `CacheTransformSafe.apply(move batch, tx, on_error)` invokes `on_error(move TransformError { error, key, value })` and omits failed entries without aborting the batch. If an update fails for a previously valid key, the old entry is removed cleanly.
- Layer A `ListTransformSafe.apply(move batch, tx, on_error)` reports `ListTransformError { error, index, value }`.
- Layer B `CacheTransformSafePipe` buffers errors internally for retrieval via `take_errors()`.
- `try_transform_cache_batch` provides a stateless helper for one-shot batches.

## Async transforms (`src/ops_transform_async.blood`)

Async transforms execute bounded concurrent jobs using `std.tasks` and `std.tasks.CancelSource` — zero OS-thread-per-subscription bloat and zero `catch_unwind`:

| Item | Purpose |
|---|---|
| `TransformAsyncOptions { maximum_concurrency: Option<u64>, transform_on_refresh: bool }` | Concurrency limit and refresh policy (`default_opts()`, `new`). |
| `AsyncJobOutcome<O>` | `Done(O)`, `Cancelled`, or `Failed(str)`. |
| `AsyncTransformTask<T, U>` | Trait with `run_task(s, item, cancel: std.tasks.CancelSource) -> U`. |
| `AsyncFallibleTask<T, U, E>` | Trait with `try_run_task(...) -> Result<U, E>`. |
| `AsyncManyTask<T, C>` | Trait with `run_many_task(...) -> Vec<C>`. |
| `AsyncCancellation<I>` | Sequence-numbered cancellation registry (`next_message`, `supersede`, `is_superseded`, `clear`, `close`). |
| `run_bounded_async_jobs` / `run_bounded_fallible_jobs` / `run_bounded_many_jobs` | Bounded batch runners respecting `maximum_concurrency`. |
| `CacheAsyncTransformState`, `CacheAsyncTransformManyState`, `ListAsyncTransformState` | Layer A state machines tracking superseding keys and cancellation. |
| `CacheAsyncTransformPipe`, `ListAsyncTransformPipe` | Layer B `ChangePipe` wrappers (`cancel()`, `close()`). |

When a later batch replaces or removes an item, `AsyncCancellation.supersede` cancels earlier sequence numbers so stale results can never overwrite newer values.

## One-to-many transforms (`transform_many`)

- `ListTransformMany<U>`: `apply(batch) { parent => Vec<U> }` keeps each parent's children contiguous in parent order and diffs children on replacement or refresh.
- `CacheTransformMany<K, CK, C>`: `apply(move batch, { parent => Vec<C> }, { child => child.id })` produces a keyed `ChangeSet<CacheChange<CK, C>>`, emitting removes and adds only for children that changed.
- Layer B `ListTransformManyPipe` wraps `OwnedMapper<T, Vec<U>>`.

## Auto-refresh

`CacheAutoRefresh` / `ListAutoRefresh` (and Layer B `CacheAutoRefreshPipe` / `ListAutoRefreshPipe`) synthesize `Refresh` batches when a trigger `ValuePipe` fires, feeding filters, sorts, and `with_refresh(true)` transforms.

## Pitfalls

- **Confusing list vs cache `with_previous`.** `ListTransform.apply_with_context` passes the previous *projection* (`Option<U>`); `CacheTransform.apply_with_previous` passes the previous *source item* (`Option<T>`). Use `CacheTransformInline` to retain and mutate a projection object per key.
- **Forgetting to call `cancel()` / `close()` on async transform pipes.** Closing cancels pending `AsyncCancellation` sequences so superseded jobs stop promptly.
- **Forgetting `with_refresh(true)`** when a projection depends on mutable fields refreshed via `refresh_key`.

Next: [Sorting, paging and virtualization](./sorting-paging.md).