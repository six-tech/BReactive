---
title: BReactive
description: Pure-Blood port of dXn.Reactive v1.1.1 — lock-free AtomicSignal, fluent ListStream/CacheStream pipelines, glitch-free computed values, commands, events, lifetimes, and DynamicData-style incremental collections with zero unsafe and caps [].
eyebrow: Reactive state for Blood
headline: Reactive state that sends changes, not snapshots.
lede: >-
  BReactive is a full, Blood-native port of dXn.Reactive v1.1.1 in namespace breactive. It pairs
  lock-free AtomicSignal, zero-atomic CellSignal, and monomorphized SyncDelivery with fluent
  ListStream/CacheStream incremental collections — zero unsafe, zero thread_local!, zero
  Arc<dyn Fn>, and pure caps: [].
install: |-
  blood pkg add github:six-tech/BReactive@v0.1.0
facts:
  - { label: Upstream parity, value: "dXn.Reactive v1.1.1" }
  - { label: Capabilities, value: "caps: [] (pure)" }
  - { label: Unsafe code, value: "0 unsafe blocks" }
  - { label: API style, value: "Fluent + Dual API" }
  - { label: Performance, value: "Faster than Rust (hot paths)" }
  - { label: Namespace, value: "breactive" }
heroTitle: main.blood
heroLang: blood
heroCode: |
  namespace demo

  @derive(Copy, Eq, Hash, Show)
  pub struct Person { id: u64, score: u64 }

  priv fn by_id(p: Person) -> u64 { p.id }
  priv fn is_passing(p: Person) -> bool { p.score >= 50 }
  priv fn highest_score(a: Person, b: Person) -> Ordering { b.score.cmp(a.score) }

  pub fn top_passing() -> Vec<Person> fails { breactive.CollectionError } {
      // 1. Create a keyed source cache (defer guarantees clean teardown).
      let people: breactive.SourceCache<u64, Person> = breactive.SourceCache.new()
      defer breactive.SourceCache.close(move people)

      // 2. Wire a fluent incremental pipeline: filter -> sort -> top 2 -> view.
      let top_two = people
          .stream()?
          .filter_fn(is_passing)
          .sort_keyed_fn(highest_score)
          .page(breactive.PageRequest.new(0, 2))
          .as_observable_cache()
      defer breactive.ObservableCacheView.close(move top_two)

      // 3. Batch edits send one minimal ChangeSet downstream.
      let _batch = people.add_or_update_range([
          Person { id: 1, score: 90 },
          Person { id: 2, score: 35 }, // filtered out downstream
          Person { id: 3, score: 98 },
          Person { id: 4, score: 75 },
      ], by_id)?

      // 4. Query the live materialized page (automatically syncs pending deltas).
      top_two.items()? // [Person(3, 98), Person(1, 90)]
  }
features:
  - title: Lock-free & fluent signals
    text: AtomicSignal (5.3 ns R/W), AtomicComputed (7.9 ns diamond), single-thread CellSignal (0.24 ns), and generic Signal/Computed with fluent .derive* and .combine2* chaining.
    link: ./docs/signals.md
  - title: Fluent change-set pipelines
    text: SourceList.stream() and SourceCache.stream() chain filter, transform, sort, page, and limit into materialized views with a single close().
    link: ./docs/collections-model.md
  - title: Monomorphized fan-out
    text: EventSink<T> + SyncDelivery / SyncLinearDelivery (15.8 ns / 21.6 ns), LocalDelivery, and packed-meta DeliveryQueue<T> with 0-clone 1-sub fast path.
    link: ./docs/streams.md
  - title: Commands and events
    text: Command and AsyncCommand with observable CommandState and ExecutionPolicy, plus non-replaying EventBus.
    link: ./docs/commands-events.md
  - title: Lifetimes you can see
    text: Linear handles with defer cleanup, Subscription, DisposeBag, and ref-counted ViewModelActivator catch leaks at compile time.
    link: ./docs/lifetimes.md
  - title: Deterministic testing & benchmarks
    text: "Virtual-clock ManualScheduler, @budget(max_heap_allocs: 0) proofs, and native -O3 benchmarks beating Rust dXn.Reactive on scalar and delivery hot paths."
    link: ./docs/performance.md
next:
  - { title: Get started, text: "Install breactive and build your first reactive pipeline.", link: ./docs/getting-started.md }
  - { title: Choosing an operator, text: "Decision tables mapping problems to incremental operators.", link: ./docs/choosing-operators.md }
  - { title: Recipes, text: "Searchable grids, master-detail, polling, and cancellable loads.", link: ./docs/recipes.md }
  - { title: Coming from DynamicData, text: "Map DynamicData and ReactiveUI concepts onto Blood.", link: ./docs/coming-from-dynamicdata.md }
---

## Lock-free signals and computed values

Use `AtomicSignal<T>` for lock-free thread-safe scalars (`u8`..`u64`, `i8`..`i64`, `bool`, `f32`, `f64`), `CellSignal<T>` for single-thread UI state (zero atomics, non-linear), or `Signal<T>` for arbitrary heap types. Chain `.derive*` and `.combine2*` directly on read handles, and pair linear handles with `defer` for leak-free cleanup.

```blood
priv fn multiply(a: u64, b: u64) -> u64 { a * b }

pub fn price_example() -> u64 fails { breactive.ReactiveError } {
    // Create lock-free signals with automatic scope cleanup.
    let price = breactive.AtomicSignal.new(1250u64)
    defer breactive.AtomicSignal.close(move price)

    let qty = breactive.AtomicSignal.new(4u64)
    defer breactive.AtomicSignal.close(move qty)

    // Derive a glitch-free computed total directly from read handles.
    let total = price.read_only().combine2_u64(qty.read_only(), multiply)
    defer breactive.AtomicComputed2.close_signals(move total)

    // Updating qty advances the shared epoch; total recomputes on demand.
    let _ch = qty.set(2u64)
    total.get()? // 2500
}
```

More in [Signals and computed values](./docs/signals.md).

## Commands that know when they can run

A command's enablement is a `ReadSignal<bool>`, and its state is a closed `CommandState` enum (`Idle`, `Running`, `Succeeded`, `Failed(str)`, `Cancelled`).

```blood
priv fn send_ok() -> Result<(), breactive.CommandError> { .Ok(()) }

pub fn command_example() -> () fails { breactive.CommandError } {
    let ready: breactive.Signal<bool> = breactive.Signal.new(false)
    defer breactive.Signal.close(move ready)

    // Bind command enablement to the ready signal.
    let send = breactive.Command.with_can_execute(ready.read_only())
    defer breactive.Command.close(move send)

    // Blocked while ready == false (returns CommandError.Disabled).
    let blocked = try { send.execute(send_ok)? }
    assert blocked is .Err(breactive.CommandError.Disabled)

    // Flipping ready to true enables execution.
    let _c = ready.set(true)
    send.execute(send_ok)?
}
```

More in [Commands and events](./docs/commands-events.md).

## Fluent collections that send changes

Open a fluent `ListStream` or `CacheStream` with `.stream()?`, chain incremental operators, materialize into a view with `.as_observable_list()` / `.as_observable_cache()`, and tear down the entire pipeline in a single `.close()` call.

```blood
priv fn is_passing(score: u64) -> bool { score >= 50 }
priv fn descending(a: u64, b: u64) -> Ordering { b.cmp(a) }

pub fn passing_scores() -> Vec<u64> fails { breactive.CollectionError } {
    // Seed an observable list.
    let scores: breactive.SourceList<u64> = breactive.SourceList.new([42u64, 7u64, 99u64])
    defer breactive.SourceList.close(move scores)

    // Chain filter -> sort -> live view; one close() tears down every stage.
    let passing = scores
        .stream()?
        .filter_fn(is_passing)
        .sort_fn(descending)
        .as_observable_list()
    defer breactive.ObservableListView.close(move passing)

    // Batch multiple mutations into a single atomic ChangeSet.
    scores.edit { mut list =>
        list.push(65u64)
        list.push(12u64) // filtered out downstream
        let _rm = list.remove(1)
    }?

    passing.items()? // [99, 65]
}
```

More in [The collection model](./docs/collections-model.md) and [Sorting, paging and virtualization](./docs/sorting-paging.md).

## Tests without sleeping

Time-based operators depend on `shareable service Scheduler`. Provide `ManualScheduler` in tests to drive timers deterministically with zero sleeps.

```blood
let clock: breactive.ManualClock = breactive.ManualClock.new()
let state = clock.share_state()

provide { breactive.ManualScheduler(move state) } {
    // Arm a 300ms debounce timer on a virtual clock.
    let deb = breactive.DebouncePipe.new(breactive.VecValuePipe.from_vec(["rust"]), 300_000_000)
    let _p1 = deb.poll()?

    // Advance virtual time deterministically — zero wall-clock waiting.
    let fired = clock.advance_ns(300_000_000)
    let emitted = deb.fire(fired[0]) // .Some("rust")

    deb.close()
}

breactive.ManualClock.close(move clock)
```

More in [Testing reactive code](./docs/testing.md).

## Zero-allocation steady-state operators and diagnostics

Layer A state machines expose `apply_into` over reusable scratch `Vec` buffers (`@budget(max_heap_allocs: 0)`), and `shareable service Diagnostics default Diagnostics.Noop` lets you opt into `Diagnostics.Live` counters with zero compile-time feature flags.

```blood
// Production uses Diagnostics.Noop by default (zero overhead).
// Scope live telemetry counters only where needed:
provide { breactive.Diagnostics.Live } {
    breactive.Diagnostics.record_change_batch(3, 0, 0, 0, 0)
    let snap = breactive.Diagnostics.snapshot()
}
```

More in [Performance](./docs/performance.md).
