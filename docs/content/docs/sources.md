---
title: Sources
description: Authoritative collection state with SourceList and SourceCache, batch edits, diffing, watching keys, notification suspension, and SourceLock re-entrancy.
group: Collections
order: 80
---

`SourceList<T>` and `SourceCache<K, T>` are the authoritative mutable collections in `breactive`. Both are linear handles backed by `SourceLock<S>` (with zero `thread_local!`), duplicate via `.share()`, release via `.close()`, and publish typed `ChangeSet` deltas to per-subscriber `DeliveryQueue` mailboxes.

## `SourceList<T>`

Create with `SourceList.empty<T>()` or `SourceList.new<T>(move items)`. Reads return owned snapshots or borrow inside `read`; all fallible methods declare `fails { CollectionError }`.

### Reading

- `items() -> Vec<T>`, `get(index: u64) -> Option<T>`, `len() -> u64`, `is_empty() -> bool`, `version() -> u64`, `contains(item: T) -> bool`.
- `read(body)` runs an inline closure over the slice view while holding the lock.

### Writing

Single-operation methods emit one batch each: `push`, `add_range`, `insert`, `insert_range`, `replace`, `replace_item`, `move_item`, `remove`, `remove_item`, `remove_many`, `remove_range`, `refresh`, `refresh_with`, `refresh_all`, `clear`, `load`, `edit_diff`, `edit_diff_by`, `edit_diff_with`.

For multi-step atomic changes, use `edit` (or `edit_at_version`), which exposes `mut u: ListUpdater<T>` and publishes **one** `ChangeSet<ListChange<T>>`:

```blood
pub fn list_edit_demo() -> () fails { CollectionError } {
    let items: SourceList<str> = SourceList.new<str>(["a", "b"])
    let batch: ChangeSet<ListChange<str>> = items.edit { mut u =>
        u.push("c")
        u.push("d")
        let _old = u.replace(0, "A")
    }?
    assert items.items()? == ["A", "b", "c", "d"]
    assert batch.version == 1

    SourceList.close(move items)
}
```

`ListUpdater<T>` mirrors every write plus in-lock reads (`items()`, `len()`, `is_empty()`, `get(index)`).

## `SourceCache<K, T>`

Create with `SourceCache.new<K, T>()`. Unlike Rust `dXn.Reactive`, `SourceCache.new` does **not** store a key-selector closure (Blood closures are second-class); pass the key inline when calling item-based methods, or use explicit `*_key` variants.

### Reading

- `count() -> u64`, `is_empty() -> bool`, `version() -> u64`, `contains_key(key) -> bool`, `lookup(key) -> Option<T>`.
- `keys() -> Vec<K>`, `items() -> Vec<T>`, `key_values() -> Vec<CacheEntry<K, T>>`.
- `read(body)` borrows a `CacheView<K, T>` (`lookup`, `contains_key`, `count`, `is_empty`, `keys`, `index_of`).

### Writing and equality-aware upserts

| Method | Key source | Publishes `Update` when equal? |
|---|---|---|
| `add_or_update(move item) { t => t.id }` | inline `key_fn` | Yes |
| `add_or_update_if_changed(move item) { t => t.id }` | inline `key_fn` | **No** (`std.Eq`) |
| `add_or_update_by(move item, key_fn, eq_fn)` | inline `key_fn` | **No** (custom `eq_fn`) |
| `add_or_update_key(move key, move item)` | explicit `key` | Yes |
| `add_or_update_key_at(move key, move item, index)` | explicit `key` | Yes (inserts at `index`) |
| `add_or_update_key_if_changed(move key, move item)` | explicit `key` | **No** (`std.Eq`) |
| `add_or_update_range(move items) { t => t.id }` | inline `key_fn` | Yes |
| `add_or_update_range_if_changed(move items) { t => t.id }` | inline `key_fn` | **No** (`std.Eq`) |

Additional single operations: `remove_key`, `remove_keys`, `refresh_key`, `refresh_all`, `move_key`, `clear`, `load`, `edit_diff`, `edit_diff_by`, `edit_diff_with`, and atomic `edit` / `edit_at_version` yielding `mut u: CacheUpdater<K, T>`.

```blood
@derive(Eq, Show)
pub struct User {
    pub id: u64
    pub name: str
}

pub fn cache_edit_demo() -> () fails { CollectionError } {
    let users: SourceCache<u64, User> = SourceCache.new<u64, User>()
    let _b = users.edit { mut u =>
        u.add_or_update(User { id: 1, name: "Amy" }) { x => x.id }
        u.add_or_update(User { id: 2, name: "Bob" }) { x => x.id }
        u.add_or_update(User { id: 3, name: "Cid" }) { x => x.id }
        let _r = u.remove_key(2)
        let _m = u.move_key(3, 0)
    }?

    assert users.keys()? == [3, 1]
    assert users.lookup(1)? == .Some(User { id: 1, name: "Amy" })

    // Equality-aware upsert emits an empty batch when unchanged.
    let noop = users.add_or_update_if_changed(User { id: 1, name: "Amy" }) { x => x.id }?
    assert noop.is_empty()

    SourceCache.close(move users)
}
```

### Snapshot diffing (`edit_diff`)

When an external API returns a fresh snapshot rather than deltas, `edit_diff` (and `ListSnapshotDiffer` / `CacheSnapshotDiffer` / `OptionalSnapshotDiffer` in `src/diff.blood`) computes the minimal `Add` / `Remove` / `Update` / `Move` batch using reusable `ListDiffWorkspace` / `CacheDiffWorkspace<K>` scratch buffers.

## Observing sources

| Method | List | Cache | Behavior |
|---|---|---|---|
| `connect()` | Yes | Yes | Initial snapshot (`ListConnection` / `CacheConnection`), then live batches |
| `connect_with_hooks(...)` | Yes | Yes | Test/coordination hooks around subscribe and snapshot |
| `changes()` | Yes | Yes | Live batches only (`ListChangesPipe` / `CacheChangesPipe`) |
| `preview()` | Yes | Yes | Separate preview mailbox (`ListPreviewPipe` / `CachePreviewPipe`) |
| `count_changed()` | Yes | Yes | `CountChangedPipe` (`has_pending`, `poll_counts`) |
| `watch(key)` | — | Yes | `CacheWatchConnection<K, T>` for one key (snapshot first) |
| `watch_value(key)` | — | Yes | `CacheWatchValuePipe<K, T>` (latest value per batch) |
| `watch_optional(key)` | — | Yes | `CacheWatchOptionalPipe<K, T>` (`Option<T>`, duplicates suppressed) |

```blood
pub fn watch_optional_demo() -> () fails { CollectionError } {
    let settings: SourceCache<str, u64> = SourceCache.new<str, u64>()
    let _b1 = settings.add_or_update_key("volume", 7)?
    let brightness: CacheWatchOptionalPipe<str, u64> = settings.watch_optional("brightness")

    let _b2 = settings.add_or_update_key("brightness", 50)?
    let _b3 = settings.add_or_update_key("volume", 8)? // different key: ignored
    let _b4 = settings.remove_key("brightness")?

    let seen: Vec<Option<u64>> = brightness.poll_options()?
    assert seen == [.Some(50), .None]

    CacheWatchOptionalPipe.close(move brightness)
    SourceCache.close(move settings)
}
```

Note that `breactive` deliberately omits `changes_rx()` (`rxrust`).

## Notification suspension

`suspend_notifications()` returns a linear `ListNotificationSuspension<T>` or `CacheNotificationSuspension<K, T>` guard. While any guard is held, edits mutate state and advance versions immediately while holding back published batches. Calling `.resume()` on the final guard publishes **one** combined batch (`.close()` also releases the guard).

```blood
pub fn suspend_demo() -> () fails { CollectionError } {
    let cache: SourceCache<u64, u64> = SourceCache.new<u64, u64>()
    let changes: CacheChangesPipe<u64, u64> = cache.changes()

    let guard: CacheNotificationSuspension<u64, u64> = cache.suspend_notifications()?
    let _a = cache.add_or_update_key(1, 10)?
    let _b = cache.add_or_update_key(2, 20)?
    let _c = cache.remove_key(1)?
    assert !changes.has_pending()

    CacheNotificationSuspension.resume(move guard)?
    let batches: Vec<ChangeSet<CacheChange<u64, u64>>> = changes.poll_changes()?
    assert batches.len() == 1
    assert batches[0].changes.len() == 3

    CacheChangesPipe.close(move changes)
    SourceCache.close(move cache)
}
```

Guards nest; prefer a single `edit` when you control all writes directly.

## Re-entrancy and `SourceLock`

`SourceLock<S>` (`src/source_lock.blood`) protects every source without `thread_local!`:

1. **Same-task re-entry fails immediately.** Before locking, `SourceLock` checks `Mutex.is_held_by_current_task()` and returns `CollectionError.NestedUpdate` instead of deadlocking. Always use `ListUpdater` / `CacheUpdater` read methods inside `edit`.
2. **Mailbox draining runs outside locks.** Subscribers drain `DeliveryQueue` mailboxes after source edits release `SourceLock`, so writing back into the same source from a subscriber is safe (just include a stopping condition or use `add_or_update_if_changed` to avoid infinite feedback loops).
3. **Contention policy.** `with_lock_policy` supports non-blocking attempts returning `CollectionError.Contended` (check with `err.is_retryable()`). A poisoned mutex reports `CollectionError.Poisoned`.

| Error | Condition |
|---|---|
| `CollectionError.NestedUpdate` | Source accessed from inside its own `edit` on the same task |
| `CollectionError.Contended` | Non-blocking lock held by another task |
| `CollectionError.Poisoned` | Previous holder panicked/trapped while holding `SourceLock` |

Next: [Filtering](./filtering.md).