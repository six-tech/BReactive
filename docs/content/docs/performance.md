---
title: Performance
description: "The cost model of BReactive, Traps 1-3, zero-allocation Layer A apply_into APIs, @budget(max_heap_allocs: 0), and Blood benchmarks."
group: Guides
order: 210
---

The cost of an update is proportional to **what changed**, not to the size of the collection or the number of derived views. BReactive pairs the **Proposition 3 Dual API** with three structural fast paths (Traps 1–3) so steady-state updates avoid cloning and heap allocation.

## The three fast paths (Traps 1–3)

### Trap 1 — `DeliveryQueue` 1-subscriber direct move and zero-copy `move`

`DeliveryQueue<T>` (`src/delivery.blood`) stages writes through a single `inbox: Channel<T>` and commits in global FIFO order. When exactly one subscriber is attached, `push` and `push_single` move the value directly into that subscriber's channel with **zero clones** (verified zero heap allocations after warmup even for heap-backed `str` values longer than the 23-byte SSO threshold). `push_single` also supports non-`Clone` payloads (used by `EventBus.emit_single`). Across operators, `flatten_change_sets` and `poll_changes` move batches directly instead of cloning.

### Trap 2 — Reusable scratch `Vec` buffers and `@budget(max_heap_allocs: 0)`

Layer A affine state machines retain pre-reserved scratch buffers across updates and accept caller-owned output `Vec`s so steady-state updates perform **zero heap allocations**:

| Operator | Zero-alloc steady-state API |
|---|---|
| `CacheFilter<K, T>` | `with_capacity(cap)` + `apply_into(move batch, pred)` |
| `CacheKeyedSort<K, T>` | `apply_keyed_into(batch, cmp, mut out)` (pre-reserve `out`) |
| `CachePage<K, T>` | `reserve(total_cap, page_cap)` + `apply_into(batch, mut out)` |
| `CacheGroup<K, T, GK>` | `with_capacity(cap)` + `reserve_scratch(cap)` + `apply_into(move batch, mut out_outer) { ... }` |
| `CacheJoin<K, L, R, U>` | `with_capacity(kind, cap)` + `reserve_scratch(cap)` + `apply_{left,right}_into(batch, mut out) { ... }` |
| `diff_list_by_with` / `edit_diff_with` | reusable `ListDiffWorkspace` / `CacheDiffWorkspace<K>` |

`tests/perf_budget_tests.blood` verifies these paths with `@budget(max_heap_allocs: 0)` wrappers and `std.perf.heap_allocs()` delta checks after warmup (`heap_allocs()` is monotonic cumulative, so always compare `after - before`).

### Trap 3 — O(1) atomic fast paths (`EpochWatch` and `has_pending`)

- `Computed1..3` hold an `EpochWatch` (`CachePadded<Atomic<u64>>` generation). When the upstream `ReactiveEpoch` has not moved, reads succeed via one atomic `Acquire` load without acquiring a mutex or recomputing inputs.
- `DeliveryQueue.has_pending()`, `DeliveryMailbox.has_pending()`, and `ChangePipe.has_pending()` check `pending_count == 0` with one O(1) atomic load before touching any channel or lock.

## Operator state at a glance

| Operator | Keeps | Steady-state cost |
|---|---|---|
| `ListFilter` / `CacheFilter` | inclusion state + reusable scratch | O(batch size); 0 allocs via `apply_into` |
| `filter_immutable_*`, `transform_immutable_*` | nothing | O(batch size) |
| `ListDynamicFilter` / `CacheDynamicFilter` | tracked items | small per source change; `set_state` re-tests items and emits only flips |
| `CacheKeyedSort` | `KeyOrder<K>` + sorted entries + scratch | O(log n) insert/move; `SortOptions` controls reset threshold |
| `ListSort` | sorted copy + diff workspace | O(n) per change; minimal `Move` emission on resort |
| `CachePage` / `CacheVirtualize` | ordered view + window + scratch | proportional to window shift; 0 allocs via `apply_into` |
| `CacheGroup` / `ListGroup` | group map + member `KeyOrder` + scratch | touches only affected groups; 0 allocs via `apply_into` |
| `CacheJoin` / `CacheJoinMany` | both sides' items + desired order + scratch | touches affected keys; 0 allocs on `CacheJoin.apply_*_into` |
| `CacheTree` | flat contiguous `Vec<TreeSubNode<K, T>>` arena | zero recursive heap nodes; attach-time cycle check |
| `ListDiffWorkspace` / `CacheDiffWorkspace` | reusable diff buffers | minimal deltas; 0 allocs after warmup |
| `ListRefCountHub` / `CacheRefCountHub` | `KeyOrder<K>` snapshot (fixes upstream O(n) `Vec<K>` scan) | shared across subscribers |
| `ListCount*` / `CacheCount*`, `*Sum*`, `*Avg*`, `*StdDev*` | `NumericAcc` / `FloatSum` / `StdDevTotals` | O(1) per change |
| `*Extreme*` | snapshot extremum (`TotalComparable`) | O(n) on removal of current extremum |
| `ListDistinct` / `CacheDistinct` | ref-counted `DistinctCounts<V>` | O(1) per change |
| `ListQueryState` / `CacheQueryState` | full materialized copy | clones snapshot per batch |

## Rules for fast pipelines

- **Batch writes in one `edit`.** One `edit` emits one `ChangeSet` and one pass downstream.
- **Suppress no-op updates at the source.** Prefer `add_or_update_if_changed`, `add_or_update_by`, and `Signal.set` (over `Signal.replace`).
- **Diff snapshots instead of reloading.** Call `edit_diff_with` with a reused workspace instead of `load` (`Clear` + re-add).
- **Keep keys through sorting and windowing.** Use `CacheKeyedSort` + `CachePage` / `CacheVirtualize` for grids.
- **Use `Numeric` incremental aggregates** (`*Count*`, `*Sum*`, `*Avg*`, `*StdDev*`) rather than `CacheQueryState` scans.
- **Share expensive pipelines** via `ListRefCountHub` / `CacheRefCountHub` or `ObservableListView` / `ObservableCacheView`.
- **Keep `Diagnostics.Noop` in production** (the default layer compiles away diagnostics work); enable `layer Diagnostics.Live` only when profiling or testing.
- **Avoid `str.clear()` in pure hot paths:** `std.text.clear` invokes runtime ops outside the pure allowlist and taints pure tests to `HostEffectful`. Reuse `std.bytes.Bytes` (`clear()` resets `len = 0`) or start from an inline SSO `""` literal (`<= 23` bytes).
- **Avoid silent clones:** prefer `view_of()` / `get_view()` over cloning `Vec`/`Map` elements; keep hot `@derive(Copy)` structs `<= 64B` to avoid `large_copy_struct` lint findings.
- **Put `@budget(max_heap_allocs: 0)` on outer test wrappers**, not cross-unit inner-loop leaves (cross-unit calls emit a runtime heap-deadline save/restore frame).

## Review checklist

- [ ] Multi-item writes happen inside a single `edit`.
- [ ] Unchanged snapshots use `edit_diff*` with a reused workspace, not `load`.
- [ ] Hot loops check `has_pending()` (Trap 3) and reuse `apply_into` output buffers (Trap 2).
- [ ] Grids use keyed sorting + paging/virtualization (`CacheKeyedSort` + `CachePage` / `CacheVirtualize`).
- [ ] Counters and totals use incremental `Numeric` aggregates, not snapshot scans.
- [ ] Expensive multi-consumer pipelines share one upstream via `CacheRefCountHub` / `ListRefCountHub`.
- [ ] `Diagnostics.Live` is scoped only to measurements and tests.
- [ ] Keyed per-row observers use `SourceCache.watch(key)` rather than scanning all items.

## Benchmarks

BReactive uses Blood's built-in `std.perf.Bencher` (not Criterion). All 10 benchmarks live in `benches/reactive_benches.blood`:

| Benchmark | Measures |
|---|---|
| `bench_signal_write_read` | `Signal.set` + `Signal.get` loop |
| `bench_computed_diamond_epoch` | `Computed2` diamond read hitting the `EpochWatch` fast path |
| `bench_delivery_single_sub` | `DeliveryQueue` 1-subscriber direct-move fast path |
| `bench_delivery_fanout_4` | `DeliveryQueue` 4-subscriber FIFO fan-out |
| `bench_key_order_lookup_remove` | `KeyOrder<K>` ticketed lookup and lazy Fenwick removal |
| `bench_list_edit_diff` | `diff_list_by_with` reusing `ListDiffWorkspace` |
| `bench_cache_filter_sort_page_pipe` | `CacheFilter` + `CacheKeyedSort` + `CachePage` pipeline |
| `bench_live_group_update` | `CacheGroup` incremental member update |
| `bench_inner_join_update` | `CacheJoin` inner join steady-state update |
| `bench_tree_reparent` | `CacheTree` reparenting in the flat `TreeSubNode` arena |

Run the suite with:

```text
blood bench -k bench_ --samples 5 benches/reactive_benches.blood
```

Next: [Troubleshooting](./troubleshooting.md).
