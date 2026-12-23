---
title: Signals and computed values
description: Signal, ReadSignal, ReactiveEpoch, and Computed1..3 in breactive, with versions, equality suppression, and glitch-free derivation.
group: Scalar state
order: 30
---

A signal is a single observable current value. Reach for it for search text, a selected key, a sort mode, a page request, or a loading flag: any single value that changes over time and that other code reads or watches.

```blood
let query: Signal<str> = Signal.new<str>("blood")
assert query.get() == "blood"

let _ch: Option<SignalChange<str>> = query.set("reactive")
assert query.get() == "reactive"
assert query.version() == 1
Signal.close(move query)
```

## `Signal<T>` and `ReadSignal<T>`

A `Signal<T>` is a `linear struct` backed by a `Shared<Mutex<SignalState<T>>>`, a lock-free `ReactiveEpoch`, and a `DeliveryQueue<SignalChange<T>>`. Call `.share()` to create another handle to the **same** state, `.read_only()` to hand out a `ReadSignal<T>`, and `.close()` to release each handle:

```blood
let original: Signal<u64> = Signal.new<u64>(1)
let handle: Signal<u64> = original.share()
let ro: ReadSignal<u64> = original.read_only()

let _ch = handle.set(2)
assert original.get() == 2
assert ro.get() == 2

ReadSignal.close(move ro)
Signal.close(move handle)
Signal.close(move original)
```

Values stored in a signal require `std.Portable` (plus `std.Clone` and `std.Storable` for reading/writing, and `std.Eq` for equality-suppressing `set`).

### Reading

| Method | Returns | Notes |
|---|---|---|
| `get()` | `T` | Clones the current value. |
| `read(reader)` | `R` | Runs an inline closure `T -> R` while holding the lock. |
| `read_with(reader)` | `R` | Functor variant taking `F: SignalReader<T, R>`. |
| `try_get()` | `Option<T>` | Non-blocking read; returns `.None` if contended. |
| `try_read(reader)` | `Option<R>` | Non-blocking borrowed read. |
| `version()` | `u64` | `0` until the first committed write, then incremented (wrapping to `1`, never `0`). |
| `epoch_id()`, `epoch_load()` | `u64` | Atomic epoch identifier and counter used by `EpochWatch`. |

> **Do not write to the same signal inside `read`:** Blood's `Mutex` traps on same-task re-entry. Extract what you need inside `read`, release the lock, then write.

### Writing

Every write commits atomically, advances both `version` and `ReactiveEpoch`, and pushes a `SignalChange<T>` (`previous`, `current`, `version`) into the signal's `DeliveryQueue`:

| Method | Publishes when | Returns |
|---|---|---|
| `set(move value)` | `value != current` (`std.Eq`) | `Option<SignalChange<T>>` (`.None` if equal) |
| `set_if_changed(move value)` | alias for equality-checked write | `Option<SignalChange<T>>` |
| `set_by(move value, eq_fn)` | `!eq_fn(current, value)` | `Option<SignalChange<T>>` |
| `replace(move value)` | always, even if equal | `SignalChange<T>` |
| `update(updater)` | always; mutates `(mut T) -> ()` in place | `SignalChange<T>` |
| `update_with(move updater)` | always; functor `F: SignalUpdater<T>` | `SignalChange<T>` |
| `try_update(updater)` | only if closure returns `.Ok(())` | `Result<Option<SignalChange<T>>, E>` |

```blood
let count: Signal<u64> = Signal.new<u64>(0)

// Equal write is suppressed; version remains 0.
assert count.set(0).is_none()

let ch: SignalChange<u64> = count.set(5).unwrap()
assert ch.previous == 0 && ch.current == 5 && ch.version == 1

// replace publishes even when equal (useful for re-arming triggers).
let _r: SignalChange<u64> = count.replace(5)
assert count.version() == 2

// In-place mutation without cloning beforehand.
let _u: SignalChange<u64> = count.update { mut v => v += 1 }
assert count.get() == 6

Signal.close(move count)
```

Use `set` for UI-bound state so duplicate writes cost nothing downstream. Use `replace` when repeating the same value must still notify (for example, re-arming a paused `batch_if_with_timeout` trigger whose signal still holds `true`).

### Fast-path epoch checks (`ReactiveEpoch` and `EpochWatch`)

Each signal carries a cache-padded atomic `ReactiveEpoch`. Observers hold an `EpochWatch` storing the last verified counter value. Checking `watch.is_fresh()` is a single atomic acquire load with zero mutex locking and zero allocation — this powers the unchanged-input fast path in `Computed1`..`Computed3`.

## Observing: `values()` and `changes()`

| Method | Return type | Emits current value first? | Use for |
|---|---|---|---|
| `values()` | `SignalValueStream<T>` | **Yes**, captured as `baseline` after subscribing | Rendering: initial state plus updates |
| `changes()` | `SignalChangeStream<T>` | No | Reacting to transitions (`previous`, `current`, `version`) |

Both types are linear mailboxes implementing `ValuePipe<T>` (see [Value streams and subscriptions](./streams.md)) with `has_pending()`, `pop()`, `drain_into(mut out)`, `drain_with(handler)`, and `close()`. Because `values()` subscribes to `DeliveryQueue` **before** reading the baseline snapshot, no write concurrent with subscribing can be lost.

```blood
let mode: Signal<str> = Signal.new<str>("light")
let values: SignalValueStream<str> = mode.values()
let changes: SignalChangeStream<str> = mode.changes()

let _c = mode.set("dark")

let seen_vals: Vec<str> = []
let _n1: u64 = values.drain_into(mut seen_vals)
assert seen_vals == ["light", "dark"]

let seen_prev: Vec<str> = []
let _n2: u64 = changes.drain_with { ch => seen_prev.push(ch.previous) }
assert seen_prev == ["light"]

SignalChangeStream.close(move changes)
SignalValueStream.close(move values)
Signal.close(move mode)
```

## Computed values (`Computed1`, `Computed2`, `Computed3`)

Derived scalar state lives in `Computed1<S1, T, F>`, `Computed2<SrcA, SrcB, A, B, T, F>`, and `Computed3<SrcA, SrcB, SrcC, A, B, C, T, F>`. Because Blood closures are second-class, derived mappers implement small functor traits — or use the `*_fn` shorthands for stateless function pointers:

| Arity | Functor trait | Constructors | `*_fn` shorthands |
|---|---|---|---|
| 1 | `ComputedMapper<S, T>` (`compute`) | `Computed1.new`, `Computed1.new_distinct` | `derive_u64_fn`, `derive_distinct_u64_fn`, `derive_i64_fn`, `derive_bool_fn`, `derive_str_fn` |
| 2 | `Combiner2<A, B, T>` (`combine`) | `Computed2.from_signals`, `Computed2.from_diamond_1`, `Computed2.from_readable_init` | `combine2_u64_fn`, `combine2_pair_fn`, `combine2_str_fn` |
| 3 | `Combiner3<A, B, C, T>` (`combine`) | `Computed3.from_signals` | `combine3_i64_fn`, `combine3_triple_fn` |

All three expose `get() -> T fails { ReactiveError }`, `is_verified_fresh() -> bool`, `read_signal() -> ReadSignal<T>`, and `changes() -> SignalChangeStream<T>` (`Computed1` and `Computed2` also expose `values()`). `Computed1` additionally provides `sync()` and `get_any()` (when `T` does not implement `Eq`).

```blood
priv fn times_ten(x: u64) -> u64 { x * 10 }
priv fn make_pair(a: u64, b: u64) -> (u64, u64) { (a, b) }

pub fn diamond_demo() -> () fails { ReactiveError } {
    let a: Signal<u64> = Signal.new<u64>(1)
    let b: Computed1<u64, u64, FnComputedMapper<u64, u64>> =
        derive_u64_fn(a.read_only(), times_ten)
    let pair: Computed2<ReadSignal<u64>, ReadSignal<u64>, u64, u64, (u64, u64), FnCombiner2<u64, u64, (u64, u64)>> =
        Computed2.from_diamond_1(a.read_only(), b.read_signal(), FnCombiner2.new(make_pair))

    assert pair.get()? == (1, 10)

    let _c = a.set(2)
    // Reading pair reconciles InputVersions atomically: never (2, 10).
    assert pair.get()? == (2, 20)

    // Subsequent read with unchanged epochs skips recomputation (O(1) atomic check).
    assert pair.is_verified_fresh()
    assert pair.get()? == (2, 20)

    Computed2.close_diamond_1(move pair)
    Computed1.close(move b)
    Signal.close(move a)
}
```

### Glitch-free diamonds and cycle detection

- **`InputVersions`** (`one`, `two`, `three`, `supersedes`) tracks which upstream versions produced the cached output so stale partial combinations are never published.
- **Cycle detection:** `read_versioned_with_stack` passes a `Vec<u64>` evaluation stack (zero `thread_local!`) and fails with `ReactiveError.Cycle` if a computed node re-enters itself.
- **Equality suppression:** `Computed1.new_distinct` and `derive_distinct_u64_fn` suppress downstream publications when the derived result equals the previous value.
- **More than three inputs:** Compose computed values or store related fields in one `Signal<MyStruct>`.
- **Bridging a `ValuePipe` into a `ReadSignal`:** `ComputedFromStream<T>` polls any `ValuePipe<T>` (`poll()`, `push_latest(move val)`, `get()`, `read_signal()`, `detach()`, `close()`).

### Lifetime

`Computed1`..`Computed3` are linear and not implicitly cloned. Close them with `Computed1.close`, `Computed2.close_signals` (or `close_diamond_1`), and `Computed3.close_signals`. Any `ReadSignal` previously taken via `read_signal()` remains safely readable, frozen at its last derived value.

## Lock-free `AtomicSignal<T>` & `AtomicComputed1..2`

For any 64-bit atomic scalar (`u8`..`u64`, `i8`..`i64`, `bool`, `f32`, `f64`, or any user type implementing `AtomicScalar`), `AtomicSignal<T>` (`src/atomic_signal.blood`) stores values in a cache-padded `Atomic<u64>` with **zero `Mutex`** and **zero staging `Channel`** (`5.33 ns` multi-writer `set` + `get`, `0.96 ns` single-writer):

```blood
priv fn multiply(a: u64, b: u64) -> u64 { a * b }

pub fn atomic_price_demo() -> u64 fails { ReactiveError } {
    // Lock-free cross-thread signals with automatic defer cleanup.
    let price = AtomicSignal.new(1250u64)
    defer AtomicSignal.close(move price)

    let qty = AtomicSignal.new(4u64)
    defer AtomicSignal.close(move qty)

    // Fluent derivation on ReadAtomicSignal (zero Mutex, zero Channel).
    let total = price.read_only().combine2_u64(qty.read_only(), multiply)
    defer AtomicComputed2.close_signals(move total)

    let _ch = qty.set(2u64)
    total.get()? // 2500
}
```

`AtomicSignal<T>` and `ReadAtomicSignal<T>` implement `Readable<T>`, support `set`, `set_single_writer`, `replace`, `version`, `changes()`, `values()`, and pair with `AtomicComputed1` / `AtomicComputed2` (`src/atomic_computed.blood`) for `7.91 ns` glitch-free diamond reads.

## Single-thread `CellSignal<T>` & `CellComputed1..2`

When state stays on a single thread (such as a UI loop), `CellSignal<T>`, `CellEpoch`, `CellComputed1`, and `CellComputed2` (`src/cell_reactive.blood`) use `std.cell.Cell<T>` (`T: Copy + Storable`) with **zero atomics**, **zero locks**, and **non-linear value semantics** (no `.close()` required):

```blood
priv fn multiply(a: u64, b: u64) -> u64 { a * b }

pub fn cell_price_demo() -> u64 {
    // Non-linear single-thread signals (~0.24 ns R/W, zero close() ceremony).
    let price = CellSignal.new(1250u64)
    let qty = CellSignal.new(4u64)
    let total = price.combine2_u64(qty, multiply)

    let _ch = qty.set(2u64)
    total.get(price, qty) // 2500
}
```

## Fluent derivation methods (`src/fluent.blood`)

All three read handles expose fluent dot-chaining methods:
- `ReadSignal`: `.derive(move f)`, `.derive_distinct(move f)`, `.derive_{u64,i64,bool,str}(fn)`, `.combine2(move other, move f)`, `.combine2_{u64,i64,bool,str}(move other, fn)`
- `ReadAtomicSignal`: `.derive(move f)`, `.derive_distinct(move f)`, `.derive_{u64,i64,bool}(fn)`, `.combine2(move other, move f)`, `.combine2_{u64,i64,bool}(move other, fn)`
- `CellSignal`: `.derive(move f)`, `.derive_{u64,i64,bool}(fn)`, `.combine2(other, move f)`, `.combine2_{u64,i64,bool}(other, fn)`

## Choosing a shape

| Situation | Use |
|---|---|
| Cross-thread scalar (`u64`, `i64`, `bool`, `f64`, `AtomicScalar`) | `AtomicSignal<T>` / `ReadAtomicSignal<T>` + `AtomicComputed1..2` |
| Single-thread / UI-thread `Copy` value (zero atomics, no `close()`) | `CellSignal<T>` + `CellComputed1..2` |
| Cross-thread arbitrary heap/struct value (`str`, `Vec`, structs) | `Signal<T>` / `ReadSignal<T>` + `Computed1..3` |
| Moment that must not replay ("saved") | [`EventBus<T>`](./commands-events.md) |
| Many items with identity, filtering, or sorting | [`SourceCache` or `SourceList`](./collections-model.md) |

Next: [Value streams and subscriptions](./streams.md).