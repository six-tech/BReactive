---
title: Performance
description: "The cost model of BReactive, Traps 1-3, zero-allocation Layer A apply_into APIs, @budget(max_heap_allocs: 0), and Blood benchmarks."
group: Guides
order: 210
---

The cost of an update is proportional to **what changed**, not to the size of the collection or the number of derived views. BReactive pairs the **Proposition 3 Dual API** with three structural fast paths (Traps 1–3) so steady-state updates avoid cloning and heap allocation.

## The three fast paths (Traps 1–3)

### Trap 1 — Packed-meta `DeliveryQueue` direct move & monomorphized `SyncDelivery`

- `DeliveryQueue<T>` (`src/delivery.blood`) packs `FAST_BIT`, `in_flight`, and `fast_pushed` into one cache-padded `Atomic<u64>`. When one subscriber is active, `push` and `push_single` move items directly into the bounded Vyukov ring with **zero Mutex locks and zero clones** (`18.92 ns`, verified zero heap allocations even for heap-backed `str` > 23 B), while `DeliveryMailbox.pop()` advances its single-consumer `popped` counter with a plain `.Release` store (zero RMW).
- For synchronous monomorphized fan-out (the Blood counterpart to Rust's `Arc<dyn Fn(&T)>` callbacks), `src/sync_delivery.blood` provides `EventSink<T>` + `LinearSink` with thread-safe `SyncDelivery<T, S>` / `SyncLinearDelivery<T, S>` (`15.85 ns` 1-sub, `21.65 ns` 4-sub) and zero-lock single-thread `LocalDelivery<T, S>` (`2.19 ns` 4-sub) and `LocalDeliveryQueue<T>` (`6.22 ns` 4-sub).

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

BReactive uses Blood's built-in `std.perf.Bencher` (`-O3`, Blood `0.0.19 (#bf981923)`, Windows, AMD Ryzen 7 5800X, 7 samples) in `benches/reactive_benches.blood`, compared against equivalent thread-safe `dXn.Reactive` (`rustc 1.100.0`, `--release`) workloads on the same machine:

| Benchmark | Measures | Blood `-O3` (ns/iter) | Rust `dXn.Reactive` (ns/iter) | Speedup vs Rust |
|---|---|---:|---:|---:|
| `bench_signal_write_read` | Thread-safe lock-free `AtomicSignal<u64>.set()` + `get()` | `5.33` | `9.7` | **1.82× faster** |
| `bench_computed_diamond_epoch` | Thread-safe `AtomicComputed2` diamond unchanged-epoch `get()` | `7.91` | `11.9` | **1.50× faster** |
| `bench_delivery_single_sub` | Thread-safe `SyncLinearDelivery<u64, S>` 1-sub `push` | `15.85` | `20.0` | **1.26× faster** |
| `bench_delivery_fanout_4` | Thread-safe `SyncLinearDelivery<u64, S>` 4-sub `push` | `21.65` | `23.2` | **1.07× faster** |
| `bench_inner_join_update` | 128-key `CacheJoin` inner join steady-state update | `109.1` | `455.3` | **4.17× faster** |
| `bench_live_group_update` | 128-key `CacheGroup` incremental member update | `204.0` | `911.1` | **4.47× faster** |
| `bench_list_edit_diff` | 256-item `diff_list_by_with` reusing `ListDiffWorkspace` | `384.1` | `696.0` | **1.81× faster** |
| `bench_key_order_lookup_remove` | 512-key `KeyOrder<u64>` ticketed lookup and lazy Fenwick removal | `424.7` | N/A | — |
| `bench_cache_filter_sort_page_pipe` | 128-key `CacheFilter` → `CacheKeyedSort` → `CachePage` pipeline | `1182.9` | `1530.6` | **1.29× faster** |
| `bench_tree_reparent` | 64-node `CacheTree` reparenting in the flat `TreeSubNode` arena | `1507.8` | `795.1` | 0.53× (zero-`Arc`) |

Run the suite with:

```sh
blood bench -k bench_ --samples 7 benches/reactive_benches.blood
```

Next: [Troubleshooting](./troubleshooting.md).
