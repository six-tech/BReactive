---
title: Commands and events
description: User actions with Command and AsyncCommand (CommandState, ExecutionPolicy, CancelToken) and transient broadcasts with EventBus.
group: Scalar state
order: 60
---

Commands model **actions the user triggers** (save, refresh, submit) with observable enablement and execution state. Events model **moments that happen** (saved, toast shown, navigate) that are not stored for late subscribers.

## `CommandState`, `ExecutionPolicy`, and `CommandError`

Both `Command` and `AsyncCommand` share closed enums with zero coupled booleans:

```blood
@derive(Eq, Show)
pub enum CommandState {
    Idle
    Running
    Succeeded
    Failed(str)
    Cancelled
}

@derive(Copy, Eq, Show)
pub enum ExecutionPolicy {
    RejectConcurrent
    CancelPrevious
    Concurrent
}

@derive(Eq, Show)
pub enum CommandError {
    Disabled
    Cancelled
    Failed(str)
    Reactive(ReactiveError)
}
```

Note the difference from Rust `dXn.Reactive`: `ExecutionPolicy.RejectConcurrent` replaces `IgnoreWhileRunning`, `ExecutionPolicy.CancelPrevious` is built in using `std.tasks.CancelSource`, and `CommandError.Cancelled` is explicit.

## `Command` (synchronous)

A `Command` is a linear handle owning `can_execute: ReadSignal<bool>`, `state: ReadSignal<CommandState>`, `is_executing: ReadSignal<bool>`, and an atomic in-flight counter. Because Blood closures are second-class, you pass the action inline to `execute` rather than storing a closure inside `Command`:

| Method | Behavior |
|---|---|
| `Command.new()` | Always-enabled command (`can_execute` fixed to `true`). |
| `Command.with_can_execute(move can_execute)` | Follows an external `ReadSignal<bool>` (e.g., from a `Computed1`). |
| `Command.with_policy(move cmd, policy)` | Sets `ExecutionPolicy` (`Concurrent`, `RejectConcurrent`, or `CancelPrevious`). |
| `share()` / `close()` | Shares or releases a handle to the same command state. |
| `can_execute()`, `state()`, `is_executing()` | Returns `ReadSignal` handles for binding buttons or spinners. |
| `execution_policy()` | Returns the active `ExecutionPolicy`. |
| `execute(action) -> () fails { CommandError }` | Checks `can_execute`, transitions state to `Running`, runs `action: () -> Result<(), CommandError>`, and publishes `Succeeded`, `Failed(msg)`, or `Cancelled`. |

```blood
pub fn command_demo() -> () fails { CommandError } {
    let allowed: Signal<bool> = Signal.new<bool>(false)
    let save: Command = Command.with_can_execute(allowed.read_only())
        .with_policy(.RejectConcurrent)

    let state: ReadSignal<CommandState> = save.state()
    assert state.get() == .Idle

    // Disabled while allowed is false.
    let disabled_res: Result<(), CommandError> = try {
        save.execute { .Ok(()) }?
    }
    assert disabled_res == .Err(.Disabled)

    let _c = allowed.set(true)
    save.execute { .Ok(()) }?
    assert state.get() == .Succeeded

    ReadSignal.close(move state)
    Command.close(move save)
    Signal.close(move allowed)
}
```

## `AsyncCommand` (`std.tasks`)

`AsyncCommand` mirrors `Command` for asynchronous or cancellable work backed by `std.tasks.Tasks` and `std.tasks.CancelToken`:

- `AsyncCommand.execute(action)` takes `action: std.tasks.CancelToken -> Result<(), CommandError>` and requires `needs { std.tasks.Tasks } fails { CommandError }`.
- `AsyncCommand.cancel_active()` cancels the currently active `std.tasks.CancelSource`.
- With `ExecutionPolicy.CancelPrevious`, calling `execute` or `begin` automatically cancels the previous in-flight run before starting the new one.
- With `ExecutionPolicy.RejectConcurrent`, overlapping calls fail immediately with `CommandError.Disabled`.
- With `ExecutionPolicy.Concurrent` (default), multiple runs may execute simultaneously; only the latest generation publishes terminal state while `is_executing()` stays `true` until all finish.

For structured manual lifetimes (such as driving work on a custom executor or worker task), use the ticket API:

```blood
pub fn ticket_demo() -> () fails { CommandError } {
    let load: AsyncCommand = AsyncCommand.new().with_policy(.CancelPrevious)
    let state: ReadSignal<CommandState> = load.state()

    let t1: CommandExecutionTicket = load.begin()?
    let t2: CommandExecutionTicket = load.begin()?

    // Starting t2 cancelled t1 under CancelPrevious.
    assert t1.is_cancelled()
    assert !t2.is_cancelled()

    t1.finish(.Ok(()))
    t2.finish(.Ok(()))
    assert state.get() == .Succeeded

    ReadSignal.close(move state)
    AsyncCommand.close(move load)
}
```

`CommandExecutionTicket` is linear: call either `finish(res)` or `cancel()` on every path so `is_executing` resets deterministically.

## Events (`EventBus<T>`)

An `EventBus<T>` publishes transient notifications that are **not stored**. Subscribers only observe events emitted after they subscribe — that is the defining contrast with `Signal<T>`.

| Type / Method | Behavior |
|---|---|
| `EventBus.new()` / `.share()` / `.close()` | Linear handle backed by `DeliveryQueue<T>`. |
| `emit(move event)` | Broadcasts a `std.Clone` event in FIFO commit order (uses Trap 1 zero-clone direct move when 1 subscriber is active). |
| `emit_single(move event) -> bool fails { CollectionError }` | Moves a **non-`Clone`** event directly when `<= 1` subscriber is active; fails `.Contended` if `> 1`. |
| `stream() -> EventStream<T>` | Read-only subscribable handle (`share`, `close`, `subscribe`, `subscribe_raw`). |
| `subscribe() -> EventMailbox<T>` | Per-subscriber FIFO mailbox (`has_pending`, `pending_count`, `pop`, `drain_into`, `drain_with`, `unsubscribe`, `close`). |
| `subscriber_count()`, `pending_count()` | Active subscriber and pending item counts. |

```blood
@derive(Eq, Show)
pub enum Notice {
    Saved
    Error(str)
}

pub fn event_bus_demo() {
    let notices: EventBus<Notice> = EventBus.new<Notice>()
    notices.emit(.Saved) // nobody subscribed yet: dropped

    let rx: EventMailbox<Notice> = notices.subscribe()
    notices.emit(.Saved)
    notices.emit(.Error("disk full"))

    let errors: Vec<str> = []
    let _n: u64 = rx.drain_with { notice =>
        match notice {
            .Error(msg) => errors.push(msg)
            .Saved => {}
        }
    }
    assert errors == ["disk full"]

    EventMailbox.close(move rx)
    EventBus.close(move notices)
}
```

### Signal or EventBus?

| Question | `Signal<T>` | `EventBus<T>` |
|---|---|---|
| Does a late subscriber need the current value? | Yes (`values()`) | No |
| Is it state ("selected item is 42")? | Yes | No |
| Is it a moment ("document was saved")? | No | Yes |
| Should repeating the same value always notify? | Use `replace()` | Always notifies |

## Pitfalls

- **Assuming `RejectConcurrent` is the default.** Commands default to `Concurrent`; opt into `.with_policy(.RejectConcurrent)` or `.with_policy(.CancelPrevious)` explicitly.
- **Forgetting to drain or close an `EventMailbox`.** Open mailboxes retain emitted events in FIFO order until drained or closed.
- **Using `EventBus` for state.** Late-opening views silently miss earlier emissions; store state in a `Signal<T>` instead.

Next: [The collection model](./collections-model.md).