---
title: Value streams and subscriptions
description: ValuePipe, its Layer A state machines and Layer B pipe adapters, Subscription handles, and DeliveryQueue in breactive.
group: Scalar state
order: 40
---

Every scalar observable in `breactive` — signals, computed values, event buses, count monitors, and collection response feeds — converges on one pull-based trait: `ValuePipe<T>`. This page explains how value pipes compose, how `Subscription` and `CompositeSubscription` manage teardown, and how `DeliveryQueue<T>` delivers items with zero cloning on the single-subscriber fast path.

## `ValuePipe<T>`

```blood
pub trait ValuePipe<T> {
    fn has_pending(s: Self) -> bool
    fn poll_values(mut s: Self) -> Vec<T> fails { ReactiveError }
}
```

Why pull-based mailboxes instead of stored callback closures?

- **Zero lock-re-entrancy crashes.** Producers only append to a queue; consumers call `poll_values()` outside all locks.
- **O(1) idle check.** `has_pending()` inspects atomic counters before taking any lock or allocating a `Vec`.
- **No terminal error or completion channel.** There is no Rx completion or error callback; `fails { ReactiveError }` reports setup or cycle errors, and domain failures stay in your value types (e.g., `Result<Data, str>` or `CommandState`).

Built-in types implementing `ValuePipe<T>`:

| Type | Produced by | Item type |
|---|---|---|
| `VecValuePipe<T>` | `VecValuePipe.from_vec(move items)` | `T` (testing / seeds) |
| `SignalValueStream<T>` | `signal.values()`, `read_signal.values()` | `T` (baseline + updates) |
| `SignalChangeStream<T>` | `signal.changes()`, `read_signal.changes()` | `SignalChange<T>` |
| `EventMailbox<T>` | `bus.subscribe()`, `stream.subscribe()` | `T` (transient events) |
| `DeliveryMailbox<T>` | `queue.subscribe()` | `T` |
| `ShareSubscriber<T>` | `ShareHub<T>` | `T` |

## Dual API operators

`src/value_stream.blood` exposes both **Layer A** state machines (accepting inline `{ x => ... }` closures) and **Layer B** composable `ValuePipe<T>` adapters (using functor traits plus `from_*_fn` shorthands):

| Operator | Layer A state | Layer B pipe | Functor trait / shorthand |
|---|---|---|---|
| Map | `MapState<U>` | `MapPipe` | `OwnedMapper<T, U>`, `from_u64_fn`, `from_str_fn` |
| Map error | `MapErrState<T, F>` | `MapErrPipe` | `OwnedMapper<E, F>`, `from_str_fn` |
| Start with | `StartWithState<T>` | `StartWithPipe` | initial value |
| Filter | `FilterState<T>` | `FilterPipe` | `Predicate<T>`, `from_fn` |
| Filter map | `FilterMapState<U>` | `FilterMapPipe` | `OwnedMapper<T, Option<U>>`, `from_u64_fn` |
| Distinct | `DistinctState<T>` | `DistinctPipe`, `DistinctByPipe` | `std.Eq` or `ValueEquality<T>`, `from_fn` |
| Skip / Take | `SkipState`, `TakeState`, `TakeUntilState` | `SkipPipe`, `TakePipe`, `TakeUntilPipe` | `count: u64` or notifier `ValuePipe<U>` |
| Combine | `MergeState`, `CombineLatestState`, `WithLatestFromState` | `MergePipe`, `CombineLatestPipe`, `WithLatestFromPipe` | `ValueCombiner<A, B, R>`, `from_u64_fn`, `from_str_fn` |
| Accumulate | `ScanState<A>`, `PairwiseState<T>` | `ScanPipe`, `PairwisePipe` | `ValueAccumulator<A, T>`, `from_u64_fn` |
| Switch | `SwitchMapState<K, U>` | `SwitchMapPipe` | generation-tagged inner streams |
| Timed | `DebounceState`, `ThrottleState`, `SampleState` | `DebouncePipe`, `ThrottlePipe`, `SamplePipe` | requires `needs { Scheduler }` |

Stateless function-pointer wrappers (`FnEquality`, `FnOwnedMapper`, `FnValueCombiner`, `FnAccumulator`) are `@derive(Copy)` affine structs matching `FnPredicate` and `FnMapper` in `src/functor.blood`.

```blood
priv fn is_non_empty(text: str) -> bool { text.len() > 0 }

pub fn value_pipe_example() -> () fails { ReactiveError } {
    let input: Signal<str> = Signal.new<str>("")
    let vals: SignalValueStream<str> = input.values()
    let pipe = FilterPipe.from_fn(
        SkipPipe.new(move vals, 1),
        is_non_empty,
    )

    let _c1 = input.set("help")
    let _c2 = input.set("")
    let _c3 = input.set("quit")

    let out: Vec<str> = pipe.poll()?
    assert out == ["help", "quit"]

    Signal.close(move input)
}
```

### Sharing a stream (`ShareHub<T>`)

`ShareHub.new(replay: bool)` multicasts one upstream pull into multiple `ShareSubscriber<T>` mailboxes. With `replay: true`, late subscribers immediately receive the latest value; call `ShareHub.close(move h)` and `ShareSubscriber.close(move s)` when done.

### Timed operators (`Scheduler`)

`DebouncePipe`, `ThrottlePipe`, and `SamplePipe` declare `needs { Scheduler }` instead of spawning OS threads or sleeping:

- In production, provide `TasksScheduler` (backed by `std.sys.Clock`).
- In tests, provide `ManualScheduler(clock.share_state())` and advance virtual nanoseconds deterministically via `ManualClock.advance_ns(delta_ns)` — zero sleeps, zero flakiness!

## `Subscription` and `CompositeSubscription`

`Subscription` is a linear handle owning a structured teardown kind (flag, atomic counter, tag log, `std.tasks.CancelSource`, or child list) executed **exactly once** on `.dispose()`. Because it is linear, the compiler catches accidentally discarding a subscription at the end of a statement.

| Constructor / Method | Purpose |
|---|---|
| `Subscription.empty()` | No-op subscription. |
| `Subscription.from_flag(...)` / `.from_counter(...)` / `.from_tag_log(...)` / `.from_cancel(...)` | Structured teardown actions without storing capturing closures. |
| `Subscription.many(move subs)` | Combines a `Vec<Subscription>` into one linear handle (disposed FIFO). |
| `sub.dispose()` | Runs teardown once, consuming the handle. |
| `dispose_with(move sub, bag)` | Moves the subscription into a [`DisposeBag`](./lifetimes.md). |

`CompositeSubscription` manages a growable list of subscriptions (`new`, `add`, `len`, `is_empty`, `dispose`).

## `DeliveryQueue<T>` and `DeliveryMailbox<T>`

The fan-out primitive powering `Signal`, `EventBus`, `SourceList`, and `SourceCache` is public so you can build custom observables with identical guarantees:

| Method | Behavior |
|---|---|
| `DeliveryQueue.new()` / `.share()` / `.close()` | Linear handle to a shared subscriber list and atomic pending counter. |
| `subscribe() -> DeliveryMailbox<T>` | Registers a FIFO mailbox for future items. |
| `push(move item)` | Broadcasts to every subscriber in subscription order; uses the **single-subscriber zero-clone direct-move fast path** when exactly 1 subscriber is attached. |
| `push_single(move item) -> bool fails { CollectionError }` | Moves a non-`Clone` item directly when `<= 1` subscriber exists; fails `CollectionError.Contended` if more than 1 subscriber is attached. |
| `has_subscribers()`, `subscriber_count()` | Current active subscriber queries. |
| `has_pending()`, `pending_count()` | O(1) lock-free atomic pending checks (Trap 3 fast path). |

`DeliveryMailbox<T>` exposes `id() -> SubscriberId`, `has_pending()`, `pending_count()`, `pop() -> Option<T>`, `drain_into(mut out) -> u64`, `drain_with(handler) -> u64`, `unsubscribe() -> bool`, and `close()`.

```blood
let queue: DeliveryQueue<u64> = DeliveryQueue.new<u64>()
let rx: DeliveryMailbox<u64> = queue.subscribe()

queue.push(50)
queue.push(100)

let seen: Vec<u64> = []
let _n: u64 = rx.drain_with { pct =>
    seen.push(pct)
    if pct == 50 {
        // Re-entrant enqueue never recurses: drained in FIFO order.
        queue.push(75)
    }
}
assert seen == [50, 100, 75]

DeliveryMailbox.close(move rx)
DeliveryQueue.close(move queue)
```

## Monomorphized synchronous delivery (`src/sync_delivery.blood`)

When you want Rust-style inline synchronous fan-out without per-subscriber channel round-trips, implement `EventSink<T>` (plus `LinearSink` for linear handlers owning `Shared<...>` handles):

| Type | Thread safety | Use case |
|---|---|---|
| `SyncDelivery<T, S>` | Cross-thread (`linear`) | Inline fan-out to non-linear `Portable` `EventSink<T>` handlers |
| `SyncLinearDelivery<T, S>` | Cross-thread (`linear`) | Inline fan-out to linear `EventSink<T> + LinearSink` handlers (`15.85 ns` 1-sub / `21.65 ns` 4-sub) |
| `LocalDelivery<T, S>` | Single-thread | Zero-lock inline fan-out (`~2.19 ns` 4-sub, non-linear) |
| `LocalDeliveryQueue<T>` | Single-thread | Zero-lock `VecDeque<T>` FIFO mailbox queue (`~6.22 ns` 4-sub, non-linear) |

> **Non-reentrant contract for `SyncDelivery` / `SyncLinearDelivery`:** handlers run under the bus's single lock, so handlers must not push back into or unsubscribe from the same bus instance (use `DeliveryQueue<T>` when re-entrant pushes are needed).

## Non-goals and pitfalls

- **No `rxrust` bridge.** `breactive` does not expose `changes_rx()`; compose with `ValuePipe<T>` and `ChangePipe<C>` directly.
- **Keep draining mailboxes outside locks.** `drain_with` runs your handler after releasing internal locks so handlers can safely write back into sources or signals.
- **Close unused mailboxes.** An open, undrained `DeliveryMailbox` retains pushed items until popped or closed. Call `close()` (or `unsubscribe()`) promptly when a consumer stops listening.

Next: [Effects, disposal and activation](./lifetimes.md).