---
title: The collection model
description: Sources, ChangeSet batches, ListChange and CacheChange, KeyOrder, ChangePipe, and StartupConnection in breactive.
group: Collections
order: 70
---

A `Signal<Vec<T>>` replaces the entire vector on every change, forcing every observer to re-diff, re-filter, re-sort, and re-render everything. An observable collection publishes **what changed**, and every operator downstream maintains just enough indexed state to transform that delta into its own minimal delta.

## The model

```mermaid
flowchart TB
    W["writes<br/>edit · add_or_update · remove_key"] --> S[("SourceList / SourceCache<br/>owns items + SourceLock")]
    S -- "connect()" --> F["CacheFilter / ListFilter"] --> T["CacheKeyedSort"] --> P["CachePage / CacheVirtualize"]
    P --> O["consumer<br/>(UI binding, ObservableCacheView, ...)"]
    S -- "connect()" --> A["count / sum / avg"] --> V["ValuePipe"]
```

- A **source** (`SourceList<T>` or `SourceCache<K, T>`) owns authoritative mutable state protected by `SourceLock`.
- `connect()` returns a linear `ListConnection<T>` or `CacheConnection<K, T>` delivering an initial snapshot followed by live `ChangeSet` batches.
- **Operators** follow the Proposition 3 Dual API: affine Layer A state machines (`apply` / `apply_into`) and composable Layer B `ChangePipe<C>` adapters (`has_pending` / `poll_changes`).
- **Aggregates** (`ops_aggregate.blood`) reduce change batches into scalar counts, sums, averages, standard deviations, and extremes using `Numeric` and `NumericAcc`.

## Change sets

```blood
@derive(Eq, Show)
pub struct ChangeSet<C> {
    pub changes: Vec<C>
    pub version: u64
}
```

A `ChangeSet<C>` is one atomic batch: one source `edit` produces one batch carrying `changes: Vec<C>` and a monotonic `version: u64`. Helpers include `ChangeSet.new`, `ChangeSet.empty`, `is_empty()`, and `len()`.

**Changes inside a batch apply in order.** Each index refers to the collection as it stands after all earlier changes in the same batch, so applying changes front to back always leaves a consistent state. All indexes use `u64`.

### `ListChange<T>`: position first

| Variant | Meaning |
|---|---|
| `Add { index: u64, item: T }` | Insert `item` at `index`. |
| `AddRange { index: u64, items: Vec<T> }` | Insert `items` starting at `index`. |
| `Replace { index: u64, old: T, new: T }` | Replace the item at `index`. |
| `Move { from: u64, to: u64, item: T }` | Remove at `from`, then insert at `to`. |
| `Remove { index: u64, old: T }` | Remove the item at `index`. |
| `RemoveRange { index: u64, old: Vec<T> }` | Remove `old.len()` items starting at `index`. |
| `Refresh { index: u64, item: T }` | Re-evaluate the item at `index`. |
| `Clear { old: Vec<T> }` | Remove every item. |

`ListChange.reason()` returns `ListChangeReason` (`Add`, `AddRange`, `Replace`, `Remove`, `RemoveRange`, `Refresh`, `Move`, `Clear`).

### `CacheChange<K, T>`: identity first

| Variant | Meaning |
|---|---|
| `Add { key: K, current: T, current_index: Option<u64> }` | Insert a new key. |
| `Update { key: K, current: T, previous: T, current_index: Option<u64>, previous_index: Option<u64> }` | Replace an existing key's value. |
| `Remove { key: K, previous: T, previous_index: Option<u64> }` | Remove a key. |
| `Refresh { key: K, current: T, current_index: Option<u64> }` | Re-evaluate the value under `key`. |
| `Move { key: K, current: T, current_index: u64, previous_index: u64 }` | Key moved in an ordered view. |
| `Clear { previous: Vec<CacheEntry<K, T>> }` | Remove every `(key, value)` entry. |

`CacheChange.reason()` returns `CacheChangeReason` (`Add`, `Update`, `Remove`, `Refresh`, `Move`, `Clear`), and `CacheChange.key_view()` borrows the entry's key as `Option<view K>`.

Every operator follows one **index contract**: an index refers to the *emitting operator's own output*, or `.None` when positions are unknown. An `Update` with `previous_index != current_index` means remove at `previous_index` and insert at `current_index`.

```blood
pub fn batch_demo() -> () fails { CollectionError } {
    let list: SourceList<str> = SourceList.new<str>(["a", "b"])
    let conn: ListConnection<str> = list.connect()?

    let _edited = list.edit { mut u =>
        u.push("c")
        u.push("d") // adjacent appends coalesce into AddRange
        let _removed = u.remove(0)
    }?

    let batches: Vec<ChangeSet<ListChange<str>>> = conn.poll_changes()?
    // batches[0]: initial snapshot AddRange { index: 0, items: ["a", "b"] }
    // batches[1]: AddRange { index: 2, items: ["c", "d"] }, Remove { index: 0, old: "a" }
    assert batches.len() == 2

    ListConnection.close(move conn)
    SourceList.close(move list)
}
```

## `ChangePipe<C>` and `KeyOrder<K>`

Layer B pipelines compose around the `ChangePipe<C>` trait in `src/pipe.blood`:

```blood
pub trait ChangePipe<C> {
    fn has_pending(s: Self) -> bool
    fn poll_changes(mut s: Self) -> Vec<ChangeSet<C>> fails { CollectionError }
}
```

- `has_pending()` is an O(1) lock-free atomic check so idle loops skip locking and allocation completely.
- `drain_pipe(mut pipe, mut out) -> u64` and `poll_all_changes(mut pipe) -> Vec<ChangeSet<C>>` drain queued batches across any `ChangePipe<C>`.
- `KeyOrder<K>` (`src/key_order.blood`) pairs a dense ordered `Vec<K>` with a `Map<K, KeyTicket>` so `index_of`, `contains_key`, `insert`, `move_to`, and `remove` maintain stable output indexes efficiently across `SourceCache`, `CacheKeyedSort`, `CacheLimit`, and `CacheRefCountHub`.

## `connect()` vs `changes()` vs `preview()`

| Method | Initial snapshot? | Delivery ordering | Use for |
|---|---|---|---|
| `connect()` | **Yes** (`snapshot_version` recorded) | snapshot first, then live batches with `version > snapshot_version` | Views, caches, operators needing current items |
| `changes()` | No | live batches only | Event loggers, reactions to future edits |
| `preview()` | No | live batches on a separate preview queue | Pre-commit reactions before reading main `changes()` |

`StartupConnection<C>` (`src/connection.blood`) coordinates snapshot-before-live ordering with a closed lifecycle enum (buffering, draining, live, disposed) and zero dropped or duplicated batches. When `Diagnostics.Live` is provided, `receive_diag`, `start_with_diag`, and `dispose_diag` track the `startup_buffered` gauge automatically.

## `SourceList` or `SourceCache`?

| Question | `SourceList<T>` | `SourceCache<K, T>` |
|---|---|---|
| Do items have a unique stable key? | No (duplicates allowed) | Yes (`K: Eq + Hash`) |
| Keyed lookup, update, or removal | Linear scan | O(1) map lookup + `KeyOrder<K>` |
| Preserves insertion / move order | Yes | Yes |
| Supports joins, trees, `watch(key)` | No | Yes |
| Best for | ordered logs, duplicate-allowing lists | entities, rows, documents, records |

## Non-goals in the change model

- **No `SortReason`.** Legacy DynamicData `SortReason` is intentionally omitted.
- **No `ConnectionStatus::{Errored, Completed}`.** Stream status uses `StreamStatus { Pending, Loaded }` in `src/ops_stream_control.blood`.
- **No open `dyn Any` items.** Use typed enums with `ListFilterMap` / `CacheFilterMap` instead of `AnyItem` / `of_type`.

Next: [Sources](./sources.md).