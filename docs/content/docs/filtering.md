---
title: Filtering
description: Static, dynamic, state-driven, update, and typed filter-map operators for lists and caches in breactive.
group: Collections
order: 90
---

A filter decides **which** items reach a view. Stateful filters keep compact inclusion tracking so each upstream `ChangeSet` turns into the smallest correct downstream batch. Pick the operator matching how criteria change.

| Criteria | Layer A state machine | Layer B `ChangePipe` |
|---|---|---|
| Fixed for the pipeline's life | `ListFilter`, `CacheFilter` | `ListFilterPipe`, `CacheFilterPipe` (`from_fn`) |
| Driven by changing state (search text, toggle) | `ListDynamicFilter`, `CacheDynamicFilter` | `ListFilterWithStatePipe`, `CacheFilterWithStatePipe` |
| Driven by a stream of `Predicate` values | `ListDynamicFilter`, `CacheDynamicFilter` | `ListFilterDynamicPipe`, `CacheFilterDynamicPipe` |
| Driven by per-item observables | `ListFilterOnObservable`, `CacheFilterOnObservable` | — (generation-tagged `toggle`) |
| Immutable items, pure predicate | `filter_immutable_list_batch`, `filter_immutable_cache_batch` | — |
| Narrowing / downcasting closed enums | `ListFilterMap`, `CacheFilterMap` | `ListFilterMapPipe`, `CacheFilterMapPipe` |
| Dropping noisy cache `Update`s | `ignore_cache_updates_when`, `include_cache_updates_when` | — |

## Static filters (`ListFilter` and `CacheFilter`)

Both Layer A filters support zero-allocation steady-state execution via `apply_into` + `emitted_view()`, plus convenience `apply(...) -> Option<ChangeSet<...>>`:

```blood
pub fn static_filter_demo() -> () fails { CollectionError } {
    let numbers: SourceList<u64> = SourceList.new<u64>([1, 2, 3, 4, 5, 6])
    let conn: ListConnection<u64> = numbers.connect()?
    let filter: ListFilter<u64> = ListFilter.with_capacity<u64>(6)

    for batch in conn.poll_changes()? {
        let _n: u64 = filter.apply_into(move batch) { n => n % 2 == 0 }
        // filter.emitted_view() holds AddRange [2, 4, 6] without allocating a return Vec.
        assert filter.visible_count() == 3
    }

    let edit_batch: ChangeSet<ListChange<u64>> = numbers.edit { mut u =>
        u.push(8)
        let _old = u.remove(1) // removes 2
    }?
    let _out = filter.apply(move edit_batch) { n => n % 2 == 0 }
    assert filter.visible_count() == 3

    ListConnection.close(move conn)
    SourceList.close(move numbers)
}
```

For Layer B pipelines, `ListFilterPipe.from_fn(upstream, pred_fn)` and `CacheFilterPipe.from_fn(upstream, pred_fn)` wrap stateless `fn(T) -> bool` pointers (or pass a custom `@derive(Copy)` `Predicate<T>` implementation to `.new(...)`).

### Refresh re-evaluation

A `Refresh` makes `ListFilter` and `CacheFilter` re-test the item, emitting `Add` (newly matching), `Remove` (no longer matching), or `Refresh` (still matching).

### Stateless immutable filters

`filter_immutable_list_batch(batch, pred, suppress_empty)` and `filter_immutable_cache_batch(batch, pred, suppress_empty)` keep no inclusion state and pass matching changes straight through. Use `ListFilter` / `CacheFilter` whenever item state can change in place or refreshes may flip inclusion.

## Dynamic filters

When filter criteria change at runtime, update the state rather than rebuilding the pipeline:

- **Layer A:** `ListDynamicFilter<T, S>` and `CacheDynamicFilter<K, T, S>` expose `set_state(move next_state, pred)` and `apply_source(move batch, pred)`.
- **Layer B:** `ListFilterWithStatePipe` / `CacheFilterWithStatePipe` pair a `ChangePipe` with a `ValuePipe<S>` and a `StatePredicate<S, T>`; `ListFilterDynamicPipe` / `CacheFilterDynamicPipe` accept a `ValuePipe<F>` where `F: Predicate<T>`.

Semantics:

1. **No item passes before the first state arrives.** Feed `signal.values()` (not `changes()`) so the initial state flows immediately.
2. Source changes are filtered incrementally against the latest state.
3. Calling `set_state` re-tests tracked items and emits **only transitions** — items that stayed included are neither removed nor re-added.

```blood
@derive(Eq, Show)
pub struct Book {
    pub isbn: u64
    pub tag: str
}

pub fn dynamic_filter_demo() -> () fails { CollectionError } {
    let books: SourceCache<u64, Book> = SourceCache.new<u64, Book>()
    let _b = books.add_or_update_range([
        Book { isbn: 1, tag: "sys" },
        Book { isbn: 2, tag: "web" },
        Book { isbn: 3, tag: "sys" },
    ]) { b => b.isbn }?

    let conn: CacheConnection<u64, Book> = books.connect()?
    let filter: CacheDynamicFilter<u64, Book, str> = CacheDynamicFilter.new<u64, Book, str>()

    let _s1 = filter.set_state("sys") { tag, book => book.tag == tag }
    for batch in conn.poll_changes()? {
        let out = filter.apply_source(move batch) { tag, book => book.tag == tag }
        assert out.unwrap().changes.len() == 2
    }

    // Flipping state emits only removals for 1 & 3 and add for 2.
    let flipped = filter.set_state("web") { tag, book => book.tag == tag }
    assert flipped.unwrap().changes.len() == 3

    CacheConnection.close(move conn)
    SourceCache.close(move books)
}
```

## Per-item observable filters

`CacheFilterOnObservable<K, T>` and `ListFilterOnObservable<T>` track per-item inclusion driven by external per-item streams with generation tokens (`generation_of(key)`, `apply_source(...)`, `toggle(key, gen, include)`). Stale toggles from replaced or removed items carry an old `gen` and are ignored automatically.

## Update filters (cache)

To drop noisy `CacheChange.Update` entries while forwarding `Add`, `Remove`, `Refresh`, `Move`, and `Clear` unchanged:

- `ignore_cache_updates_when(batch) { current, previous => bool }` drops matching updates (returning `.None` if the batch becomes empty).
- `include_cache_updates_when(batch) { current, previous => bool }` keeps only matching updates.

Put update filters early before expensive transforms, or prevent identical updates at the source with [`add_or_update_if_changed`](./sources.md).

## Typed `filter_map` (replacing `of_type` / `AnyItem`)

`breactive` deliberately omits open `dyn Any` downcasting (`AnyItem` and `of_type::<U>()`). Instead, model heterogeneous items with a closed `enum` and filter/extract with `ListFilterMap` / `CacheFilterMap` (or Layer B `ListFilterMapPipe` / `CacheFilterMapPipe` with `OwnedMapper<T, Option<U>>`):

```blood
@derive(Eq, Show)
pub enum Shape {
    Circle(u64)
    Square(u64)
}

pub fn shape_filter_map_demo() -> () fails { CollectionError } {
    let shapes: SourceCache<u64, Shape> = SourceCache.new<u64, Shape>()
    let _b = shapes.edit { mut u =>
        u.add_or_update_key(1, .Circle(10))
        u.add_or_update_key(2, .Square(20))
        u.add_or_update_key(3, .Circle(30))
    }?
    let conn: CacheConnection<u64, Shape> = shapes.connect()?
    let fm: CacheFilterMap<u64, Shape, u64> = CacheFilterMap.new<u64, Shape, u64>()

    for batch in conn.poll_changes()? {
        let circles = fm.apply(move batch) { shape =>
            match shape {
                .Circle(r) => .Some(r)
                .Square(_) => .None
            }
        }
        assert circles.unwrap().changes.len() == 2
    }

    CacheConnection.close(move conn)
    SourceCache.close(move shapes)
}
```

## Pitfalls

- **Filtering before the first dynamic state.** `CacheDynamicFilter.apply_source` emits nothing until `set_state` has been called (or `values()` yields an initial state in `CacheFilterWithStatePipe`).
- **Assuming `emitted_view()` persists across calls.** `apply_into` clears its internal output buffer at the start of each call; consume or forward `emitted_view()` before calling `apply_into` again.
- **Mutating items without a `Refresh`.** Filters cannot see interior mutations until `refresh_key` / `refresh_all` is emitted.

Next: [Transforms](./transforms.md).