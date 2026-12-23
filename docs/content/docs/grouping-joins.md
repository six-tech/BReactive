---
title: Grouping, joins and trees
description: Live and immutable grouping, cache joins (Inner/Left/Right/Full and many), set combiners, flat-to-tree hierarchies, true_for, and distinct values in breactive.
group: Collections
order: 120
---

These operators express relationships across items and across collections: grouping by key, joining two caches, combining multiple streams with set logic, building parent-child trees, evaluating collection-wide boolean predicates, and tracking distinct facet values.

## Grouping (`src/ops_group.blood`)

Three styles trade per-group granularity against simplicity:

| Style | Layer A state machine | Layer B `ChangePipe` | Output |
|---|---|---|---|
| **Live groups** | `CacheGroup<K, T, GK>`, `ListGroup<T, GK>` | `CacheGroupPipe` (`cache_group`, `cache_group_fn`), `ListGroupPipe` (`list_group`, `list_group_fn`) | Outer stream of group handles (`LiveCacheGroup` / `LiveListGroup`) plus per-group member batches (`drain_member_batches`, `drain_member_into`) |
| **Immutable groups** | `ImmutableCacheGrouper<K, T, GK>`, `ImmutableListGrouper<T, GK>` | `cache_group_immutable[_fn]`, `list_group_immutable[_fn]` | Fresh snapshots (`ImmutableCacheGroup`, `ImmutableListGroup`) for each touched group |
| **Snapshot grouping** | `CacheGroupBy<K, T, GK>` | `CacheGroupByPipe` (`cache_group_by[_fn]`) | Sorted list of `RayGroup<GK, T>` (`{ key, items }`) |

Stateless snapshot helpers `group_cache_snapshot`, `group_immutable_cache_snapshot`, and `group_immutable_list_snapshot` are also available.

### Live cache groups (`CacheGroup`)

`CacheGroup` tracks group appearance/disappearance on the outer stream while routing membership changes into per-group queues:

- `with_capacity(cap)` and `reserve_scratch(cap)` pre-allocate storage so `apply_into(move batch, mut out_outer) { item => group_key }` runs with **zero steady-state heap allocations**.
- `regroup_all(...)` re-evaluates every tracked item when grouping criteria change.
- `group_count()`, `item_count()`, `group_keys()`, `group_id_of`, `group_view`, `group_member_keys`, `group_items`.
- `LiveCacheGroupStream` provides a linear subscribable stream per live group (`share`, `close`, `connect`, `count`, `apply_batch`).

```blood
@derive(Eq, Show)
pub struct Ticket {
    pub id: u64
    pub status: str
}

pub fn live_group_demo() -> () fails { CollectionError } {
    let tickets: SourceCache<u64, Ticket> = SourceCache.new<u64, Ticket>()
    let grouper: CacheGroup<u64, Ticket, str> = CacheGroup.with_capacity<u64, Ticket, str>(4)
    grouper.reserve_scratch(8)
    let out_outer: Vec<CacheChange<str, LiveCacheGroup<u64, Ticket, str>>> = Vec.with_capacity(4)

    let b1 = tickets.add_or_update_range([
        Ticket { id: 1, status: "open" },
        Ticket { id: 2, status: "closed" },
        Ticket { id: 3, status: "open" },
    ]) { t => t.id }?

    let _g1: u64 = grouper.apply_into(move b1, mut out_outer) { t => t.status }
    assert grouper.group_count() == 2
    assert grouper.group_member_keys("open") == [1, 3]

    // Moving ticket 3 and ticket 1 to "closed" empties and removes "open".
    out_outer.clear()
    let b2 = tickets.add_or_update_range([
        Ticket { id: 3, status: "closed" },
        Ticket { id: 1, status: "closed" },
    ]) { t => t.id }?
    let _g2: u64 = grouper.apply_into(move b2, mut out_outer) { t => t.status }
    assert grouper.group_count() == 1
    assert grouper.group_keys() == ["closed"]

    SourceCache.close(move tickets)
}
```

A group emptied and refilled inside **one** source batch keeps its identity.

## Joins (`src/ops_join.blood`)

`CacheJoin<K, L, R, U>` joins two keyed caches under `JoinKind { Inner, Left, Right, Full }`. `CacheJoinMany<K, L, R, U>` supports one-to-many right-side groups (`group_view`, `drain_group_batches`).

| Layer A | Layer B `ChangePipe` | Convenience constructors |
|---|---|---|
| `CacheJoin` (`inner`, `left`, `right`, `full`, `with_capacity`, `reserve_scratch`) | `CacheJoinPipe` (`into_parts`) | `inner_join[_fn]`, `left_join[_fn]`, `right_join[_fn]`, `full_join[_fn]` |
| `CacheJoinMany` (`new(kind)`) | `CacheJoinManyPipe` (`into_parts`) | `inner_join_many[_fn]`, `left_join_many[_fn]`, `right_join_many[_fn]`, `full_join_many[_fn]` |

Functor traits: `JoinMapper<L, R, U>` (`FnJoinMapper`) and `JoinManyMapper<L, R, U>` (`FnJoinManyMapper`). For zero steady-state allocations, pre-size with `CacheJoin.with_capacity(kind, cap)` + `reserve_scratch(cap)` and call `apply_left_into(batch, mut out) { l, r => ... }` / `apply_right_into(batch, mut out) { l, r => ... }`.

```blood
pub fn inner_join_demo() -> () fails { CollectionError } {
    let users: SourceCache<u64, str> = SourceCache.new<u64, str>()
    let scores: SourceCache<u64, u64> = SourceCache.new<u64, u64>()
    let join: CacheJoin<u64, str, u64, (str, u64)> = CacheJoin.with_capacity(.Inner, 8)
    join.reserve_scratch(8)
    let out: Vec<CacheChange<u64, (str, u64)>> = Vec.with_capacity(8)

    let ub = users.add_or_update_key(1, "Amy")?
    let sb = scores.add_or_update_key(1, 95)?

    let _jl: u64 = join.apply_left_into(ub, mut out) { _k, name, score =>
        match (name, score) {
            (.Some(n), .Some(s)) => .Some((n, s))
            _ => .None
        }
    }
    assert join.len() == 0 // waiting for right side

    out.clear()
    let _jr: u64 = join.apply_right_into(sb, mut out) { _k, name, score =>
        match (name, score) {
            (.Some(n), .Some(s)) => .Some((n, s))
            _ => .None
        }
    }
    assert join.lookup(1) == .Some(("Amy", 95))

    SourceCache.close(move scores)
    SourceCache.close(move users)
}
```

## Set combiners (`src/ops_combine.blood`)

Combine two, many, or a dynamic set of streams using `CombineOperator { And, Or, Xor, Except }`:

| Scope | Caches | Lists |
|---|---|---|
| Two streams | `cache_and`, `cache_or`, `cache_xor`, `cache_except` (`CacheCombine2Pipe`) | `list_and`, `list_or`, `list_xor`, `list_except` (`ListCombine2Pipe`) |
| Static `Vec` of streams | `cache_and_many`, `cache_or_many`, `cache_xor_many`, `cache_except_many` (`CacheCombineManyPipe`) | `list_and_many`, `list_or_many`, `list_xor_many`, `list_except_many` (`ListCombineManyPipe`) |
| Dynamic sources | `DynamicCacheCombinePipe` (`add_source`, `remove_source_at`, `move_source`, `clear_sources`) | `DynamicListCombinePipe` (`add_source`, `remove_source_at`, `move_source`, `clear_sources`) |

All combiner pipes expose `into_pipes()` so linear upstream connections can be closed cleanly when tearing down.

## Trees (`src/ops_tree.blood`)

`CacheTree<K, T>` (and Layer B `TreePipe` / `FilteredTreePipe` via `transform_to_tree[_fn]` / `transform_to_tree_with_predicate[_fn]`) transforms a flat keyed cache whose items name their parent key into a hierarchy of `TreeNode<K, T>` and `TreeSubNode<K, T>`:

- Late-arriving parents adopt waiting children.
- Removing a parent promotes its children to roots.
- Updating an item's pivot key reparents the subtree incrementally.
- Cycles are detected safely without infinite recursion (`cycle_edge_count()`, `has_cycle_edge()`).

`TreeNode<K, T>` exposes `key()`, `item()`, `parent_key()`, `is_root()`, `depth()`, `child_count()`, `descendant_count()`, `children_keys()`, `subtree_view()`, `same_identity()`, `find_child_view()`, and `find_descendant_view()`.

```blood
@derive(Eq, Show)
pub struct Folder {
    pub id: u64
    pub parent: u64 // 0 = root
    pub name: str
}

pub fn tree_demo() -> () fails { CollectionError } {
    let folders: SourceCache<u64, Folder> = SourceCache.new<u64, Folder>()
    let b = folders.add_or_update_range([
        Folder { id: 1, parent: 0, name: "home" },
        Folder { id: 2, parent: 1, name: "docs" },
        Folder { id: 3, parent: 2, name: "drafts" },
    ]) { f => f.id }?

    let tree: CacheTree<u64, Folder> = CacheTree.new<u64, Folder>()
    let _out = tree.apply_roots(b) { f => f.parent }
    assert tree.root_keys() == [1]
    assert tree.depth_of(3) == .Some(2)
    assert !tree.has_cycle_edge()

    // Removing folder 2 promotes "drafts" (3) to a root.
    let rm = folders.remove_key(2)?
    let _out2 = tree.apply_roots(rm) { f => f.parent }
    assert tree.is_root(3)

    SourceCache.close(move folders)
}
```

## `true_for_all` and `true_for_any` (`src/ops_true_for.blood`)

Reduce a list or cache to a `bool` using `TrueForMode { All, Any }`:

- **Item predicates:** `CacheTrueForItemState` / `ListTrueForItemState`, and Layer B `CacheTrueForItemPipe` (`cache_true_for_all_fn`, `cache_true_for_any_fn`) / `ListTrueForItemPipe` (`list_true_for_all_fn`, `list_true_for_any_fn`).
- **Per-item observable streams:** `TrueForState<K, T, U>` and Layer B `CacheTrueForPipe` using `KeyedStreamFactory<K, T, Sub>` and `ItemValuePredicate<T, U>`.
- Empty collections evaluate to `true` for `All` and `false` for `Any`. Unemitted child streams count as `false`.

See [Item lifecycle](./item-lifecycle.md) and [Recipes](./recipes.md) for form-validation patterns.

## Distinct values (`src/ops_distinct.blood`)

`ListDistinct<V>` and `CacheDistinct<K, V>` (plus `DistinctCounts<V>` and Layer B `ListDistinctPipe` / `CacheDistinctPipe`) maintain reference counts per extracted value and emit list deltas only when a value's count transitions `0 -> 1` or `1 -> 0` — ideal for category pickers, tag clouds, and filter facets.

```blood
pub fn distinct_demo() -> () fails { CollectionError } {
    let tags: SourceCache<u64, str> = SourceCache.new<u64, str>()
    let distinct: CacheDistinct<u64, str> = CacheDistinct.new<u64, str>()

    let b1 = tags.edit { mut u =>
        u.add_or_update_key(1, "tools")
        u.add_or_update_key(2, "garden")
        u.add_or_update_key(3, "tools")
    }?
    let _o1 = distinct.apply(b1) { t => t }
    assert distinct.count_of("tools") == 2

    let b2 = tags.remove_key(1)?
    let o2 = distinct.apply(b2) { t => t }
    assert o2.is_none() // "tools" still held by key 3
    assert distinct.count_of("tools") == 1

    SourceCache.close(move tags)
}
```

Next: [Per-item observables and item lifecycle](./item-lifecycle.md).