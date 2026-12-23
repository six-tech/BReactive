---
title: Get started
description: Add breactive to a Blood package and build a first ViewModel with signals, a command, an incremental collection pipeline and an activation scope.
group: Start
order: 10
---

`breactive` is the state layer of a Model-View-ViewModel application, ported from `dXn.Reactive` (`v1.1.1-1-gfa6b6f7`) to Blood `0.0.19` with no UI dependency. Reach for it when several parts of an application must react to the same state and you want reactions to be incremental, deterministically ordered, allocation-conscious, and cleaned up explicitly.

## Install

Declare `breactive` in your `package.blood` manifest pointing to a release tag on GitHub:

```blood
Package {
    name: "my_app"
    version: "0.1.0"
    caps: []
    deps: [
        Dep {
            name: "breactive"
            source: .Git { url: "https://github.com/six-tech/BReactive", tag: "v0.1.0" }
        }
    ]
    batches: [
        Batch { name: "my_app", include: ["src/*.blood"] }
    ]
}
```

Use the latest tag from the repository's Releases page. Pure library code keeps `caps: []` — no async runtime, UI framework, filesystem, or platform SDK is required.

| Requirement | Value |
|---|---|
| Blood toolchain | `0.0.19` |
| Package capabilities | `caps: []` (host effects confined to `tests/` under `test_caps`) |
| Safety guarantees | Zero `unsafe`, zero `thread_local!`, zero `Arc<dyn Fn>` |
| Timer & diagnostics | Built-in `shareable service Scheduler` and `shareable service Diagnostics` |

### Diagnostics without feature flags

Instead of a compile-time feature flag like Cargo's `diagnostics`, `breactive` provides a pluggable service that defaults to zero-cost no-op:

```blood
// Default everywhere: Diagnostics.Noop compiles away counter work.
// Opt in per scope during tests, profiling, or telemetry capture:
provide { Diagnostics.Live } {
    // Source edits, StartupConnection buffers, and KeyedChangeHub deliveries
    // record into Diagnostics.snapshot() for this dynamic scope.
    let snap: DiagnosticsSnapshot = Diagnostics.snapshot()
}
```

See [Performance](./performance.md) and [Testing](./testing.md) for using `Diagnostics.Live` and `ManualScheduler`.

## Key differences from Rust `dXn.Reactive`

If you know the upstream Rust crate, five Blood-native design choices shape every example:

1. **Explicit linear lifetimes (with `defer`).** Thread-safe handles (`AtomicSignal`, `Signal`, `Computed1..3`, `SourceList`, `SourceCache`, `EventBus`, `Subscription`, `DisposeBag`, `ViewModelActivator`, `DeliveryQueue`, `SyncDelivery`) are `linear struct` types. Duplicate handles with `.share()` and pair creation with `defer Type.close(move handle)` so the compiler verifies zero leaks on every exit path.
2. **Blood-native fast primitives.** For scalar values (`u8`..`u64`, `i8`..`i64`, `bool`, `f32`, `f64`), use lock-free `AtomicSignal<T>` / `AtomicComputed1..2` (5.3 ns R/W, 7.9 ns diamond read) across threads or zero-atomic non-linear `CellSignal<T>` / `CellComputed1..2` on a single UI thread. For monomorphized synchronous fan-out, use `EventSink<T>` with `SyncDelivery` / `SyncLinearDelivery` / `LocalDelivery`.
3. **Fluent streams + Dual API.** Call `source.stream()?` to dot-chain operators (`.filter_fn(...)`, `.sort_fn(...)`, `.page(...)`, `.as_observable_list()`) with a single `ObservableListView.close(move view)` via `ClosePipe`. Under the hood, every operator also exposes zero-allocation Layer A state machines (`apply_into` with inline `{ x => ... }` closures) and Layer B `ChangePipe`/`ValuePipe` functor wrappers.
4. **Typed effect errors, no unwinding.** Fallible operations declare `fails { ReactiveError }`, `fails { CommandError }`, or `fails { CollectionError }`. Direct signal reads and writes (`Signal.get`, `Signal.set`, `AtomicSignal.get`, `AtomicSignal.set`) return values directly without `PoisonError` wrappers.
5. **Deliberate non-goals.** `breactive` omits `rxrust` (`changes_rx`), open `dyn Any` downcasting (`of_type`/`AnyItem`), legacy `SortReason`, and `ConnectionStatus::{Errored, Completed}`.

## A first ViewModel

The to-do list below exercises every major part of `breactive`: a keyed collection (`SourceCache`), input state (`Signal`), derived enablement (`Computed1`), a `Command`, an incremental dynamic filter and sort (`CacheDynamicFilter` + `CacheKeyedSort`), and an activation scope (`ViewModelActivator`).

```blood
namespace breactive

// 1. Plain value model with a stable key.
@derive(Eq, Show)
pub struct Todo {
    pub id: u64
    pub title: str
    pub done: bool
}

// 2. Stateless functor mapping title -> non-empty flag for Computed1.
@derive(Copy)
pub struct NonEmptyTitle {}

impl ComputedMapper<str, bool> for NonEmptyTitle {
    fn map_value(_s: NonEmptyTitle, title: str) -> bool {
        title.len() > 0
    }
}

// 3. ViewModel holding linear handles to state, derived enablement, and activation.
pub linear struct TodoListViewModel {
    pub todos: SourceCache<u64, Todo>
    pub new_title: Signal<str>
    pub show_completed: Signal<bool>
    pub can_add: Computed1<str, bool, NonEmptyTitle>
    pub add: Command
    pub activator: ViewModelActivator
    priv next_id: u64
}

pub fn TodoListViewModel.new() -> TodoListViewModel {
    let todos: SourceCache<u64, Todo> = SourceCache.new<u64, Todo>()
    let new_title: Signal<str> = Signal.new<str>("")
    let show_completed: Signal<bool> = Signal.new<bool>(true)

    let can_add: Computed1<str, bool, NonEmptyTitle> =
        Computed1.new(new_title.read_only(), NonEmptyTitle {})
    let add: Command = Command.with_can_execute(can_add.read_signal())

    TodoListViewModel {
        todos: move todos,
        new_title: move new_title,
        show_completed: move show_completed,
        can_add: move can_add,
        add: move add,
        activator: ViewModelActivator.new(),
        next_id: 1,
    }
}

pub fn TodoListViewModel.add_current(mut vm: TodoListViewModel) -> () fails { CommandError } {
    let id: u64 = vm.next_id
    let title: str = vm.new_title.get()
    let todos_handle: SourceCache<u64, Todo> = vm.todos.share()
    let input_handle: Signal<str> = vm.new_title.share()

    vm.add.execute {
        todos_handle.add_or_update(Todo { id, title, done: false }) { item => item.id }
            catch {
                err => fail CommandError.Failed(err.message())
            }
        let _ignored: Option<SignalChange<str>> = input_handle.set("")
        .Ok(())
    }?

    SourceCache.close(move todos_handle)
    Signal.close(move input_handle)
    vm.next_id += 1
}

pub fn TodoListViewModel.toggle(vm: TodoListViewModel, id: u64) -> () fails { CollectionError } {
    match vm.todos.lookup(id)? {
        .Some(item) => {
            let updated: Todo = Todo { id: item.id, title: item.title, done: !item.done }
            let _batch: ChangeSet<CacheChange<u64, Todo>> =
                vm.todos.add_or_update(move updated) { t => t.id }?
        }
        .None => {}
    }
}

pub fn TodoListViewModel.close(move vm: TodoListViewModel) {
    let TodoListViewModel { todos, new_title, show_completed, can_add, add, activator, next_id: _n } = vm
    Command.close(move add)
    Computed1.close(move can_add)
    Signal.close(move show_completed)
    Signal.close(move new_title)
    SourceCache.close(move todos)
    ViewModelActivator.close(move activator)
}
```

Wiring an incremental filtered and sorted view takes a `CacheConnection`, a `CacheDynamicFilter`, and a `CacheKeyedSort`:

```blood
pub fn run_todo_demo() -> () fails { ReactiveError, CommandError, CollectionError } {
    let vm: TodoListViewModel = TodoListViewModel.new()
    let conn: CacheConnection<u64, Todo> = vm.todos.connect()?
    let filter: CacheDynamicFilter<u64, Todo, bool> = CacheDynamicFilter.new<u64, Todo, bool>()
    let sort: CacheKeyedSort<u64, Todo> = CacheKeyedSort.new<u64, Todo>()

    let _init_opt: Option<ChangeSet<CacheChange<u64, Todo>>> =
        filter.set_state(vm.show_completed.get()) { show, todo => show || !todo.done }

    // Subscribe while the view is active.
    let todo_changes: CacheChangesPipe<u64, Todo> = vm.todos.changes()
    let token: ActivationToken = vm.activator.activate_with { bag =>
        bag.add(Subscription.empty())
        .Ok(())
    }?

    assert !vm.can_add.get()?
    let _c1: Option<SignalChange<str>> = vm.new_title.set("Write docs")
    assert vm.can_add.get()?
    vm.add_current()?
    let _c2: Option<SignalChange<str>> = vm.new_title.set("Ship release")
    vm.add_current()?
    assert vm.new_title.get() == ""

    vm.toggle(1)? // "Write docs" is now done

    // Pull deltas through filter -> sort.
    for batch in conn.poll_changes()? {
        match filter.apply_source(move batch) { show, todo => show || !todo.done } {
            .Some(filtered) => {
                let _sorted = sort.apply_keyed(move filtered) { a, b => a.title.cmp(b.title) }
            }
            .None => {}
        }
    }

    // Flipping show_completed re-tests only membership transitions.
    let _c3: Option<SignalChange<bool>> = vm.show_completed.set(false)
    match filter.set_state(vm.show_completed.get()) { show, todo => show || !todo.done } {
        .Some(filtered) => {
            let _sorted = sort.apply_keyed(move filtered) { a, b => a.title.cmp(b.title) }
        }
        .None => {}
    }
    assert sort.len() == 1

    ActivationToken.dispose(move token)
    CacheChangesPipe.close(move todo_changes)
    CacheConnection.close(move conn)
    TodoListViewModel.close(move vm)
}
```

What this example demonstrates:

1. **Models are plain values.** `Todo` derives `Eq` and `Show`; no `Arc` wrapper or interior mutability is required.
2. **Sources own the truth.** `todos` is the only mutable collection; `filter` and `sort` maintain minimal derived state.
3. **`Computed1` is synchronous and epoch-checked.** `vm.can_add.get()` reflects `new_title` immediately after `set`.
4. **Commands separate enablement from invocation.** `Command.execute` checks `can_execute`, transitions `CommandState`, and runs your inline closure. Parameterized actions like `toggle(id)` are plain methods.
5. **Lifetimes are compiler-enforced.** Every linear handle is explicitly closed or disposed when the view goes away.

## Where code runs

State writes update synchronously on the calling task and enqueue notifications into per-subscriber FIFO `DeliveryQueue` mailboxes. Subscribers drain those mailboxes outside all source locks (see [Value streams and subscriptions](./streams.md) and [Concurrency](./concurrency.md)), so UI bindings control exactly when and on which task changes are applied (see [Application patterns](./application-patterns.md)).

Next: [How it works](./concepts.md) explains the architecture, then [Signals and computed values](./signals.md) starts the tour of the API.