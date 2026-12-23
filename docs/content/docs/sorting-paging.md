---
title: Sorting, paging and virtualization
description: Incremental sorting with minimal moves, keyed vs list sorting, pages, scroll windows, top-n, and zero-alloc apply_into paths in breactive.
group: Collections
order: 110
---

Sorting operators maintain an ordered view of upstream items and emit only the moves, inserts, updates, and removals caused by each delta. Windowing operators then slice that ordered view into a page, a scroll window, or the top *n* items.

## Choosing an operator family

| Input | Needed output | Layer A state machine | Layer B `ChangePipe` |
|---|---|---|---|
| List | Sorted list | `ListSort<T>` | `ListSortPipe`, `ListSortByKeyPipe` (`sort_list_by`, `sort_list_fn`, `sort_list_by_key_fn`) |
| Cache | Sorted **keyed** stream (preserves row identity) | `CacheKeyedSort<K, T>` | `CacheKeyedSortPipe`, `CacheKeyedSortByKeyPipe` (`sort_keyed_by`, `sort_keyed_by_fn`, `sort_keyed_by_key_fn`) |
| Cache | Sorted **list** (drops keys) | `CacheKeyedSort.apply_to_list` | `CacheSortToListPipe` (`sort_cache_to_list_fn`) |
| List | Page / scroll window / top *n* | `ListPage<T>`, `ListVirtualize<T>` | `ListPagePipe`, `ListVirtualPipe` (`page_list`, `virtualize_list`, `top_list`) |
| Sorted keyed cache | Keyed page / scroll window / top *n* | `CachePage<K, T>`, `CacheVirtualize<K, T>` | `CachePageKeyedPipe`, `CacheVirtualKeyedPipe` (`page_keyed`, `virtualize_keyed`, `top_keyed`) |
| Cache | Fused sort + page / virtualize (list output) | `CacheSortedPage<K, T>`, `CacheSortedVirtualize<K, T>` | — |

Prefer the **keyed** family whenever rows keep identity (selection, focus, expansion, animations). Erasing keys early forces downstream views to track rows by position.

## Sorting lists (`ListSort<T>`)

`ListSort<T>` uses binary-search insertion and removal over the sorted vector, plus minimal-move dynamic resorting via `minimal_moves_within` (`src/diff.blood`):

- `new()`, `reserve(cap)`, `len()`, `is_empty()`, `version()`, `items()`, `to_vec()`.
- `apply_into(batch, cmp, mut out)` / `apply(batch, cmp)` / `apply_by_key(batch, key_fn)`.
- `resort_into(cmp, mut out)` / `resort(cmp)` / `resort_by_key(key_fn)`.
- Layer B `ListSortPipe.set_comparer(...)` triggers an incremental resort emitting minimal `Move`s (bounded by `RESORT_MOVE_BUDGET = 16_384`).

```blood
pub fn list_sort_demo() -> () fails { CollectionError } {
    let words: SourceList<str> = SourceList.new<str>(["pear", "fig", "banana"])
    let conn: ListConnection<str> = words.connect()?
    let sort: ListSort<str> = ListSort.new<str>()

    for batch in conn.poll_changes()? {
        let _out = sort.apply_by_key(move batch) { w => w.len() }
    }
    assert sort.to_vec() == ["fig", "pear", "banana"]

    let add = words.push("kiwi")?
    let _out2 = sort.apply_by_key(move add) { w => w.len() }
    assert sort.to_vec() == ["fig", "pear", "kiwi", "banana"] // stable among equal lengths

    ListConnection.close(move conn)
    SourceList.close(move words)
}
```

## Sorting caches (`CacheKeyedSort<K, T>`)

`CacheKeyedSort<K, T>` maintains source-order tie-breaking, a `KeyOrder<K>` index for O(1) key-to-position lookup, reusable scratch `Vec` buffers for **zero steady-state heap allocations**, and configurable `SortOptions`:

- `DEFAULT_SORT_RESET_THRESHOLD: u64 = 256`
- `DEFAULT_SORT_LARGE_ADD_THRESHOLD: u64 = 64`
- `SortOptions.defaults()` / `SortOptions.new(reset_threshold, large_add_threshold)`

Key methods: `new()`, `with_options(config)`, `reserve(cap)`, `len()`, `is_empty()`, `version()`, `entries()`, `index_of(key)`, `options()`, `set_options(config)`, `update_index_with(...)`, `apply_keyed_into(batch, cmp, mut out_buf)`, `apply_keyed`, `apply_keyed_by_key`, `resort_keyed_into`, `resort_keyed`, `apply_to_list`, `resort_to_list`.

```blood
@derive(Eq, Show)
pub struct FileEntry {
    pub id: u64
    pub size: u64
}

pub fn keyed_sort_zero_alloc_demo() -> () fails { CollectionError } {
    let files: SourceCache<u64, FileEntry> = SourceCache.new<u64, FileEntry>()
    let sort: CacheKeyedSort<u64, FileEntry> = CacheKeyedSort.new<u64, FileEntry>()
    sort.reserve(16)
    let out_buf: Vec<CacheChange<u64, FileEntry>> = Vec.with_capacity(16)

    let b1 = files.add_or_update_range([
        FileEntry { id: 1, size: 300 },
        FileEntry { id: 2, size: 10 },
        FileEntry { id: 3, size: 20 },
    ]) { f => f.id }?

    let _emitted: bool = sort.apply_keyed_into(b1, { a, b => a.size.cmp(b.size) }, mut out_buf)
    assert sort.index_of(2) == .Some(0)
    assert sort.index_of(3) == .Some(1)
    assert sort.index_of(1) == .Some(2)

    // Re-sort descending in place using the same output buffer.
    out_buf.clear()
    let _moved: bool = sort.resort_keyed_into({ a, b => b.size.cmp(a.size) }, mut out_buf)
    assert sort.index_of(1) == .Some(0)

    SourceCache.close(move files)
}
```

## Paging, virtualization, and top-*n*

Request and response structs live in `src/change.blood` (zero-based `u64` indexes, deriving `Copy, Eq, Ord, Hash, Show, std.Json`):

| Struct | Fields |
|---|---|
| `PageRequest` | `page: u64`, `size: u64` (`new`, `empty`, `default_req` with `PAGE_DEFAULT_SIZE = 25`, `start_index`, `end_index`) |
| `PageResponse` | `visible_count: u64`, `page: u64`, `total_count: u64`, `total_pages: u64` (`new`, `compute`) |
| `VirtualRequest` | `start: u64`, `size: u64` (`new`) |
| `VirtualResponse` | `visible_count: u64`, `start: u64`, `total_count: u64` |
| `PageChangeSet<T>` / `KeyedPageChangeSet<K, T>` | `changes`, `response: PageResponse` |
| `VirtualChangeSet<T>` / `KeyedVirtualChangeSet<K, T>` | `changes`, `response: VirtualResponse` |

### Keyed pages (`CachePage<K, T>`) and scroll windows (`CacheVirtualize<K, T>`)

Both reserve scratch storage via `reserve(total_cap, window_cap)` and expose `apply_into(batch, mut out) -> Option<PageResponse>` (or `Option<VirtualResponse>`) for zero-allocation steady-state updates:

```blood
pub fn page_demo() -> () fails { CollectionError } {
    let people: SourceCache<u64, u64> = SourceCache.new<u64, u64>()
    let pager: CachePage<u64, u64> = CachePage.with_request<u64, u64>(PageRequest.new(0, 2))
    pager.reserve(16, 4)
    let out: Vec<CacheChange<u64, u64>> = Vec.with_capacity(8)

    let b = people.edit { mut u =>
        for id in 1..6 {
            u.add_or_update_key(id, id * 10)
        }
    }?
    let resp = pager.apply_into(b, mut out).unwrap()
    assert resp == PageResponse.new(2, 0, 5, 3)

    // Advance to page 2 (1 remaining item).
    out.clear()
    let resp2 = pager.set_request(PageRequest.new(2, 2)).unwrap().response
    assert resp2 == PageResponse.new(1, 2, 5, 3)

    SourceCache.close(move people)
}
```

### Fused sort + window

`CacheSortedPage<K, T>` and `CacheSortedVirtualize<K, T>` combine sorting and windowing inside a single operator emitting list changes for only the visible rows — ideal when downstream widgets do not require keys.

### Top-*n*

`top_list(upstream, n)` and `top_keyed(upstream, n)` reuse `ListVirtualPipe` / `CacheVirtualKeyedPipe` with `VirtualRequest.new(0, n)`.

## Non-goal: no `SortReason`

Unlike upstream Rust `dXn.Reactive` (which kept a never-emitted `SortReason` enum for DynamicData compatibility), `breactive` deliberately omits `SortReason` from `src/change.blood`.

## Pitfalls

- **Forgetting `into_upstream()` on Layer B sort/page pipes.** Pipes wrapping a linear `ListConnection` / `CacheConnection` expose `into_upstream(move pipe) -> P` so callers can close the underlying connection handle cleanly.
- **Unreserved steady-state buffers.** Call `.reserve(...)` on `CacheKeyedSort`, `CachePage`, `CacheVirtualize`, and caller `out_buf` before hot loops to guarantee zero heap allocations.
- **Mutating a sort key without `Refresh`.** Emit `refresh_key` or invoke `resort_keyed` whenever sort order depends on an updated value.

Next: [Grouping, joins and trees](./grouping-joins.md).