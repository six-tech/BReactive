---
title: Effects, disposal and activation
description: Own reactive lifetimes with Subscription, Effect, DisposeBag, and ViewModelActivator so work stops deterministically when views close.
group: Scalar state
order: 50
---

Every reactive connection in `breactive` is a **linear handle** (`Subscription`, `DeliveryMailbox`, `Effect`, `*Connection`, or `*Pipe`). It stays alive until you explicitly dispose or close it, and the Blood compiler enforces that you never forget to tear it down. Pick the owner whose lifetime matches the work.

| Tool | Lifetime it models |
|---|---|
| `Subscription` / `CompositeSubscription` | one teardown action or a fixed group |
| `Effect<T>` | one mailbox side-effect watcher owned by a component |
| `DisposeBag` | many subscriptions sharing one owner (thread-safe) |
| `ViewModelActivator` | the period during which at least one view shows a ViewModel |
| [collection lifecycle operators](./item-lifecycle.md) | one item inside a collection |

## `Subscription` and `CompositeSubscription`

Because Blood forbids storing capturing closures in structs, `Subscription` encodes concrete, allocation-light teardown kinds rather than arbitrary boxed closures:

| Constructor | Action on `.dispose()` |
|---|---|
| `Subscription.empty()` | No-op. |
| `Subscription.from_flag(...)` | Sets a shared flag atomically. |
| `Subscription.from_counter(move count)` | Increments a shared `CachePadded<Atomic<u64>>`. |
| `Subscription.from_tag_log(tag, move log)` | Records `tag` in a shared `Mutex<Vec<u64>>` (useful for verifying teardown order). |
| `Subscription.from_cancel(move source)` | Cancels and closes a `std.tasks.CancelSource`. |
| `Subscription.many(move items)` | Disposes each child `Subscription` in FIFO order. |

`CompositeSubscription` holds a growable list of subscriptions (`new`, `from_vec`, `add`, `len`, `is_empty`, `dispose`) for single-owner code.

## `Effect<T>`

`Effect.watch(move mailbox)` wraps a `DeliveryMailbox<T>` so a struct field can own one side-effect subscription and drain it explicitly outside all locks:

| Method | Behavior |
|---|---|
| `Effect.watch(move mailbox)` | Starts watching `mailbox` (`is_active() == true`). |
| `is_active()` | `true` until `stop()` or `dispose()`. |
| `has_pending()` | O(1) atomic check before draining. |
| `drain(handler)` | Drains queued items into inline closure `T -> ()` outside locks. |
| `drain_with_handler(handler)` | Functor variant taking `H: EffectHandler<T>` (`on_value`). |
| `stop()` | Unsubscribes and marks inactive while retaining the struct. |
| `dispose()` | Unsubscribes and consumes the linear `Effect<T>`. |

```blood
pub fn auto_save_demo() {
    let document: Signal<str> = Signal.new<str>("draft")
    let changes: SignalChangeStream<str> = document.changes()
    // Build an Effect over any raw DeliveryMailbox<T> (e.g. from DeliveryQueue or EventStream).
    let bus: EventBus<str> = EventBus.new<str>()
    let eff: Effect<str> = Effect.watch(bus.stream().subscribe_raw())

    bus.emit("draft v2")
    let saved: Vec<str> = []
    let _n: u64 = eff.drain { text => saved.push(text) }
    assert saved == ["draft v2"]

    let _stopped: bool = eff.stop()
    bus.emit("draft v3")
    assert !eff.has_pending()

    Effect.dispose(move eff)
    EventBus.close(move bus)
    SignalChangeStream.close(move changes)
    Signal.close(move document)
}
```

## `DisposeBag`

A `DisposeBag` is a thread-safe linear container that disposes all collected subscriptions together. Once disposed, it stays disposed: adding a new `Subscription` after `dispose()` disposes it immediately **outside** the bag's `Mutex`, so teardown may safely query or re-enter the bag without deadlocking.

| Method | Behavior |
|---|---|
| `DisposeBag.new()` | Creates an empty, live bag. |
| `share()` / `close()` | Shares or releases a handle to the same bag. |
| `add(move sub)` | Stores `sub`, or disposes it immediately if already disposed. |
| `dispose_with(move sub, bag)` | Helper moving a `Subscription` into `bag`. |
| `dispose_composite_with(move comp, bag)` | Moves a `CompositeSubscription` into `bag` as one entry. |
| `add_child(move child)` | Moves a child bag's subscriptions into the parent bag and closes `child`. |
| `clear()` | Disposes stored subscriptions in FIFO order while keeping the bag live. |
| `dispose()` | Disposes every stored subscription and marks the bag permanently disposed. Idempotent. |
| `is_disposed()`, `len()`, `is_empty()` | State queries. |

```blood
pub fn dispose_bag_demo() {
    let bag: DisposeBag = DisposeBag.new()
    let count: Shared<std.sync.CachePadded<Atomic<u64>>> =
        Shared.new(std.sync.CachePadded.new(Atomic.new(0u64)))

    dispose_with(Subscription.from_counter(count.share()), bag)
    bag.dispose()
    assert bag.is_disposed()
    assert count.with({ p => p.value.load(.Acquire) }) == 1

    // Adding after dispose tears down immediately outside the lock.
    dispose_with(Subscription.from_counter(count.share()), bag)
    assert count.with({ p => p.value.load(.Acquire) }) == 2

    DisposeBag.close(move bag)
    Shared.release(move count)
}
```

## `ViewModelActivator`

Views come and go: tabs switch, dialogs open, rows scroll in and out. `ViewModelActivator` models reference-counted activation generations so a ViewModel holds view-scoped subscriptions only while at least one view is active.

| Type / Method | Behavior |
|---|---|
| `ViewModelActivator.new()` / `.share()` / `.close()` | Linear handle to the activator state. |
| `activate() -> ActivationToken` | Starts a generation on the `0 -> 1` transition; increments the count otherwise. |
| `activate_with(setup) -> ActivationToken fails { ReactiveError }` | Starts a generation and runs inline `setup: (DisposeBag) -> Result<(), ReactiveError>` strictly outside the lock. If `setup` fails, the generation bag is disposed and the error propagates. |
| `when_activated_scoped(setup) -> () fails { ReactiveError }` | Runs inline `setup` once against the currently active generation's bag; does nothing when inactive. |
| `begin_pending() -> Option<PendingActivation>` | Two-phase activation for callers needing manual control (`bag()`, `commit() -> ActivationToken`, `abort()`). |
| `is_active() -> bool`, `active_count() -> u64` | Current activation state and live token count. |
| `ActivationToken.dispose(move t)` | Decrements the count; disposing the final token of the current generation disposes that generation's `DisposeBag`. |
| `ActivationToken.is_active()`, `.generation()` | Inspect whether the token's generation is still live. |

Unlike Rust `dXn.Reactive`, `breactive` intentionally omits storing captured `when_activated` closures inside `ViewModelActivator` (and omits the `ActivatableViewModel` trait). Instead, ViewModels pass inline setup closures to `activate_with` or `when_activated_scoped`, keeping the library free of boxed closures and `Arc<dyn Fn>`.

```blood
pub fn activator_demo() -> () fails { ReactiveError } {
    let activator: ViewModelActivator = ViewModelActivator.new()
    let disposed_count: Shared<std.sync.CachePadded<Atomic<u64>>> =
        Shared.new(std.sync.CachePadded.new(Atomic.new(0u64)))

    let t1: ActivationToken = activator.activate_with { bag =>
        bag.add(Subscription.from_counter(disposed_count.share()))
        .Ok(())
    }?
    assert activator.is_active()
    assert activator.active_count() == 1

    let t2: ActivationToken = activator.activate()
    assert activator.active_count() == 2

    // Dropping the first token keeps the generation alive.
    ActivationToken.dispose(move t1)
    assert activator.is_active()
    assert disposed_count.with({ p => p.value.load(.Acquire) }) == 0

    // Dropping the last token disposes the generation's bag.
    ActivationToken.dispose(move t2)
    assert !activator.is_active()
    assert disposed_count.with({ p => p.value.load(.Acquire) }) == 1

    ViewModelActivator.close(move activator)
    Shared.release(move disposed_count)
}
```

## Pitfalls

- **Holding a lock while calling `bag.dispose()` or `token.dispose()`.** Disposal runs teardown synchronously after releasing the internal mutex; ensure callers do not hold a lock that teardown also needs.
- **Forgetting to close shared handles.** Every `.share()` call increments the reference count and requires a matching `.close()` or `.dispose()`.
- **Expecting `when_activated_scoped` to replay on later activations.** It applies only to the currently active generation; call `activate_with` at each activation boundary to register subscriptions for that generation.

Next: [Commands and events](./commands-events.md).