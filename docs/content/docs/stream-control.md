---
title: Stream control and aggregation
description: Batch, buffer and pause delivery, reduce collections with Numeric and NumericAcc, observe pipelines, and collect diagnostics via the Diagnostics service.
group: Collections
order: 140
---

This guide covers operators that shape **when** batches are delivered (`src/ops_stream_control.blood`), operators that reduce collections to **scalars** (`src/numeric.blood`, `src/ops_aggregate.blood`), side-effect helpers (`src/ops_side_effect.blood`), and zero-overhead diagnostics via `shareable service Diagnostics` (`src/diagnostics.blood`).

## Stream controls

BReactive replaces upstream's legacy `ConnectionStatus::{Pending, Loaded, Errored, Completed}` with a closed two-state enum:

```blood
@derive(Copy, Eq, Ord, Hash, Show)
pub enum StreamStatus {
    Pending
    Loaded
}
```

Failures travel in typed `fails { CollectionError }` rows rather than as terminal stream status variants.

| Layer A / Function | Layer B Pipe | Behavior |
|---|---|---|
| `StartWithEmpty` | `start_with_empty` (`StartWithEmptyPipe`) | emits an empty `ChangeSet` first, then forwards upstream |
| `filter_not_empty` | `not_empty` (`NotEmptyPipe`) | drops empty batches |
| `DeferUntilLoaded` | `defer_until_loaded` (`DeferUntilLoadedPipe`) | suppresses everything until the first non-empty batch |
| `SkipInitial` | `skip_initial` (`SkipInitialPipe`) | drops the first non-empty batch (the `connect()` snapshot) |
| `MonitorStatus` | `monitor_status` (`MonitorStatusPipe`) | emits `StreamStatus.Pending` immediately, then `StreamStatus.Loaded` on the first batch |
| `BufferInitial<C>` | `buffer_initial` (`BufferInitialPipe`) | holds batches for `window_ns` after the first one, merges them via `flatten_change_sets`, then passes through |
| `BatchTimed<C>` | `batch_timed` (`BatchTimedPipe`) | arms a timer on the first batch; merges everything until the timer fires (does not re-arm while flushing until `end_flush()` runs) |
| `BatchCount<C>` | `batch_count` (`BatchCountPipe`) | accumulates until at least `threshold` changes are buffered, then emits them merged |
| `BatchIf<C>` | `batch_if`, `buffer_if`, `batch_if_with_timeout`, `buffer_if_with_timeout` (`BatchIfPipe`) | while paused (`ValuePipe<bool>`), buffers batches; flushes merged on resume or timeout |

"Merged" means `flatten_change_sets` concatenates buffered changes in order, moving elements without cloning (Trap 1), into one `ChangeSet` carrying the last batch's version.

### Timing and `service Scheduler`

Timed operators never accept `Arc<dyn Scheduler>` and never call `sleep`. Instead they declare `needs { Scheduler }` using `shareable service Scheduler` from `src/scheduler.blood`:

- **Tests / virtual clock:** provide `ManualScheduler(clock.share_state())` (pure, `caps: []`). Time stands still until `clock.advance_ns(delta_ns)` returns due `task_id`s, which you pass to `.fire(task_id)`.
- **Live apps:** provide `TasksScheduler` (`needs { std.sys.Clock }`) backed by `TasksClock`.
- Every timed operator manages cancellation and stale-generation guards through `OperatorTimer`. Call `.close()` on timed pipes to disarm pending timers before dropping them.

```blood
namespace breactive_docs_example

priv fn example_batch_timed(src: SourceCache<u64, u64>) fails { CollectionError } {
    let clock = ManualClock.new()
    let cs = clock.share_state()
    provide { ManualScheduler(move cs) } {
        let conn = src.connect()?
        let batcher = BatchTimed.new<CacheChange<u64, u64>>(20_000_000) // 20 ms in ns

        let _b1 = src.add_or_update_key(1, 10)?
        let _b2 = src.add_or_update_key(2, 20)?

        // Feed incoming batches into BatchTimed; the window holds both changes.
        for batch in ChangePipe.poll_changes(mut conn)? {
            let emitted = batcher.ingest(move batch)
            assert emitted.is_none()
        }
        assert batcher.is_armed()

        let due = clock.advance_ns(20_000_000)
        assert due.len() == 1
        match batcher.fire(due[0]) {
            .Some(merged) => assert merged.len() == 2
            .None => assert false
        }
        batcher.end_flush()
        batcher.close()
        conn.close()
    }
    clock.close()
}
```

### Pausing delivery with `BatchIf`

Use `batch_if` (or its alias `buffer_if`) to suspend updates during drags or bulk imports and emit them as one merged batch on resume. `batch_if_with_timeout` / `buffer_if_with_timeout` flushes automatically after a timeout even if still paused. When re-arming a paused `Signal<bool>` after a timeout auto-resumes, call `Signal.replace(true)` rather than `Signal.set(true)` (equality suppression would ignore `true` if the signal still held `true`).

## Incremental aggregation and `Numeric`

Upstream Rust used `TypeId` / `Any` inside `RunningTotal`. BReactive replaces that with a closed, zero-reflection `@derive(Copy, Eq)` accumulator and a trait (`src/numeric.blood`):

```blood
@derive(Copy, Eq)
pub enum NumericAcc {
    Float { sum: f64, comp: f64 }
    Signed(i64)
    Unsigned(u64)
}

pub trait Numeric { ... } // implemented for i32, i64, u32, u64, f32, f64
```

Floating-point helpers (`FloatSum`, `StdDevTotals`, `std_dev_from_totals`) use compensated Neumaier summation so adding and removing a large magnitude (beyond `RECOMPUTE_MAGNITUDE`) preserves precision, and non-finite values are tracked separately so sums recover once infinities or `NaN` leave. `total_cmp_f64`, `total_eq_f64`, `total_cmp_f32`, `total_eq_f32`, and `TotalComparable` provide total ordering where `NaN` compares deterministically.

| Layer A State | Layer B Pipe / Shorthand | Complexity / Behavior |
|---|---|---|
| `ListCountState`, `CacheCountState` | `ListCountPipe`, `CacheCountPipe` | O(1); emits `u64` when count changes |
| `EmptinessState` | `ListIsEmptyPipe`, `CacheIsEmptyPipe` | O(1); emits initial `bool`, then only on flip |
| `ListSumState<N>`, `CacheSumState<K, N>` | `ListSumPipe`, `CacheSumPipe`, `list_sum_by_fn`, `cache_sum_by_fn` | O(1) via `Numeric` / `NumericAcc` |
| `ListAvgState`, `CacheAvgState<K>` | `ListAvgPipe`, `CacheAvgPipe`, `list_avg_by_fn`, `cache_avg_by_fn` | O(1) Neumaier running mean (`empty_value` when empty) |
| `ListStdDevState`, `CacheStdDevState<K>` | `ListStdDevPipe`, `CacheStdDevPipe`, `list_std_dev_by_fn`, `cache_std_dev_by_fn` | O(1) via `StdDevTotals` (`fallback_value` when undefined) |
| `ListExtremeState<S>`, `CacheExtremeState<K, S>` | `ListExtremePipe`, `CacheExtremePipe`, `list_min_by_fn`, `list_max_by_fn`, `cache_min_by_fn`, `cache_max_by_fn` | snapshot extremum over `TotalComparable`; emits only when it changes |
| `ListQueryState<T>`, `CacheQueryState<K, T>` | `ListQueryPipe`, `CacheQueryPipe` | full snapshot (`Vec<T>` or `CacheQuery<K, T>`) per batch |

Prefer incremental aggregates (`ListCountState`, `ListSumState`, `CacheAvgState`, `CacheStdDevState`) for live counters and summaries. For a live maximum over a large collection, `CacheKeyedSort` followed by `top_keyed(1)` avoids scanning the full collection on removals. For facets, use `CacheDistinct` / `ListDistinct` from `src/ops_distinct.blood`.

## Filtering by change reason

BReactive does not ship `where_reasons_are`, `where_reasons_are_not`, `suppress_refresh`, or `treat_moves_as_remove_add` pipe adapters, and has no legacy `SortReason` enum. Every change exposes `.reason()` returning `ListChangeReason` or `CacheChangeReason` (`@derive(Copy, Eq, Ord, Hash, Show, std.Json)`), so reason filtering is a direct `match` over `batch.changes`:

```blood
namespace breactive_docs_example

priv fn collect_removed_keys<K: std.Clone, T>(batch: ChangeSet<CacheChange<K, T>>) -> Vec<K> {
    let removed: Vec<K> = []
    for change in batch.changes {
        if change.reason() is .Remove {
            match change {
                .Remove { key, .. } => removed.push(key.clone())
                _ => {}
            }
        }
    }
    removed
}
```

Keep `Refresh` changes alive upstream of filters, sorts, groupers, and `CacheTransform` configured with `with_refresh(true)` so in-place re-evaluation keeps working.

## Side effects and flattening

`src/ops_side_effect.blood` provides Layer A tap functions (returning the original `ChangeSet` unchanged) and Layer B linear pipe wrappers implementing `ChangeAction<C>`, `BatchAction<C>`, and `ItemChangeAction<T>` (plus `FnChangeAction`, `FnBatchAction`, `FnItemChangeAction`, and `*_fn` constructors):

| Helper / Pipe | Purpose |
|---|---|
| `tap_on_changes` / `OnChangesPipe` / `on_changes_fn` | observe each `ChangeSet<C>` unchanged |
| `tap_for_each_change` / `ForEachChangePipe` / `for_each_change_fn` | observe each individual `C` change unchanged |
| `tap_for_each_item_change` / `ForEachItemChangePipe` / `for_each_item_change_fn` | expand list ranges into `ListItemChange<T>` callbacks while forwarding the original batch |
| `flatten_list_item_changes` / `flatten_list_item_changes_into` / `ListFlattenItemChangesPipe` | turn list batches into `ListItemChange<T>` streams |
| `CacheFlattenChangesPipe` | flatten cache batches into individual `CacheChange<K, T>` records |
| `flatten_buffer` | merge `[ChangeSet<C>]` into an `Option<ChangeSet<C>>` |
| `apply_cache_clone_changes` | apply cache changes directly into a caller-owned `Vec<T>` mirror |

## Diagnostics service

Instead of Rust's compile-time `#[cfg(feature = "diagnostics")]` gate and `collect_update_stats()` / `retained_implicit_batch_count()` globals, BReactive exposes a zero-cost service (`src/diagnostics.blood`):

```blood
pub shareable service Diagnostics default Diagnostics.Noop {
    fn record_change_batch(adds: u64, updates: u64, removes: u64, moves: u64, refreshes: u64)
    fn record_startup_buffered(delta: i64)
    fn record_keyed_delivery(matched: bool)
    fn snapshot() -> DiagnosticsSnapshot
}
```

- **Default (`Diagnostics.Noop`):** all ops are empty bodies and `snapshot()` returns `DiagnosticsSnapshot.empty()` with zero runtime overhead.
- **Live (`layer Diagnostics.Live`):** tracks batch counts (`batches`, `adds`, `updates`, `removes`, `moves`, `refreshes`), buffered startup batches (`startup_buffered`, replacing `retained_implicit_batch_count()`), and keyed watcher routing (`keyed_hits`, `keyed_misses`) in a `Shared<Mutex<DiagnosticsSnapshot>>`.
- `ChangeStatistics` and `ChangeSummary` (`combine(previous, latest_raw, timestamp_ns)`) are also available for tracking per-batch vs cumulative counts using explicit monotonic `timestamp_ns` values (never requiring `SystemTime`).

```blood
namespace breactive_docs_example

priv fn example_diagnostics() {
    provide { Diagnostics.Live } {
        Diagnostics.record_change_batch(3, 1, 0, 0, 0)
        Diagnostics.record_keyed_delivery(true)
        let snap = Diagnostics.snapshot()
        assert snap.batches == 1
        assert snap.adds == 3
        assert snap.updates == 1
        assert snap.keyed_hits == 1
    }
}
```

Next: [Materialization and population](./materialization.md).
