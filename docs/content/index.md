---
title: BReactive
description: Pure-Blood port of dXn.Reactive v1.1.1 — signals, glitch-free computed values, commands, events, lifetimes, and DynamicData-style incremental collections with zero unsafe and caps [].
eyebrow: Reactive state for Blood
headline: Reactive state that sends changes, not snapshots.
lede: >-
  BReactive is a full port of dXn.Reactive v1.1.1 in namespace breactive. It combines linear
  thread-safe Signal, Computed, Command, EventBus, and ViewModelActivator handles with
  DynamicData-style incremental collections — zero unsafe, zero thread_local!, zero Arc<dyn Fn>,
  and pure caps: [].
install: |-
  blood pkg add github:six-tech/BReactive@v0.1.0
facts:
  - { label: Upstream parity, value: "dXn.Reactive v1.1.1" }
  - { label: Capabilities, value: "caps: [] (pure)" }
  - { label: Unsafe code, value: "0 unsafe blocks" }
  - { label: API style, value: "Dual API (Layer A + B)" }
  - { label: Concurrency, value: "linear handles + std.tasks" }
  - { label: Namespace, value: "breactive" }
heroTitle: main.blood
heroLang: blood
heroCode: |
  namespace demo

  @derive(Eq, Hash, Show)
  pub struct Person { id: u64, score: u64 }

  @derive(Copy)
  pub struct MinScore { min_score: u64 }

  impl breactive.Predicate<Person> for MinScore {
      fn matches(s: MinScore, item: Person) -> bool {
          item.score >= s.min_score
      }
  }

  pub fn example() -> u64 fails { breactive.CollectionError } {
      let people: breactive.SourceCache<u64, Person> = breactive.SourceCache.new()
      let _r = people.add_or_update(Person { id: 1, score: 90 }) { p => p.id }?
      let conn = people.connect()?
      let filt = breactive.CacheFilterPipe.new(move conn, MinScore { min_score: 50 })
      let view = breactive.ObservableCacheView.new(move filt)
      let keys_res = try { view.keys()? }
      let f_back = breactive.ObservableCacheView.into_pipe(move view)
      breactive.CacheFilterPipe.close(move f_back) { move c => breactive.CacheConnection.close(move c) }
      breactive.SourceCache.close(move people)
      match keys_res {
          .Ok(ks) => ks.len()
          .Err(e) => fail e
      }
  }
features:
  - title: Signals and computed values
    text: Equality-aware writes, versions, EpochWatch O(1) fast paths, and glitch-free Computed1..3 with explicit EvalStack cycle guards.
    link: ./docs/signals.md
  - title: Change sets, not snapshots
    text: SourceList and SourceCache publish atomic delta batches backed by Fenwick-tree KeyOrder and race-free StartupConnection.
    link: ./docs/collections-model.md
  - title: Dual API operators
    text: Affine Layer A state machines with reusable scratch buffers plus generic Layer B ChangePipe and ValuePipe functor wrappers.
    link: ./docs/choosing-operators.md
  - title: Commands and events
    text: Command and AsyncCommand with observable CommandState and ExecutionPolicy, plus non-replaying EventBus.
    link: ./docs/commands-events.md
  - title: Lifetimes you can see
    text: Linear Subscription, CompositeSubscription, DisposeBag, and ref-counted ViewModelActivator catch leaked handles at compile time.
    link: ./docs/lifetimes.md
  - title: Deterministic testing & benchmarks
    text: "Virtual-clock ManualScheduler, @budget(max_heap_allocs: 0) proofs, and native -O3 blood bench hot-path measurements."
    link: ./docs/testing.md
next:
  - { title: Get started, text: "Install breactive and build your first reactive pipeline.", link: ./docs/getting-started.md }
  - { title: Choosing an operator, text: "Decision tables mapping problems to incremental operators.", link: ./docs/choosing-operators.md }
  - { title: Recipes, text: "Searchable grids, master-detail, polling, and cancellable loads.", link: ./docs/recipes.md }
  - { title: Coming from DynamicData, text: "Map DynamicData and ReactiveUI concepts onto Blood.", link: ./docs/coming-from-dynamicdata.md }
---

## Signals and computed values

A `Signal<T>` holds an observable current value behind a `linear` handle. `Computed1`–`Computed3` derive values synchronously, suppress diamond glitches, and reject self-read cycles via an explicit `EvalStack` with zero `thread_local!`.

```blood
let price: breactive.Signal<u64> = breactive.Signal.new(1250u64)
let qty: breactive.Signal<u64> = breactive.Signal.new(4u64)
let total = breactive.Computed2.from_signals(
    price.read_only(),
    qty.read_only(),
    Multiply {},
)
let _ch = qty.set(2u64)
let value = total.get()? // 2500
```

More in [Signals and computed values](./docs/signals.md).

## Commands that know when they can run

A command's enablement is a `ReadSignal<bool>`, and its state is a closed `CommandState` enum (`Idle`, `Running`, `Succeeded`, `Failed(str)`, `Cancelled`).

```blood
let ready: breactive.Signal<bool> = breactive.Signal.new(false)
let send: breactive.Command = breactive.Command.with_can_execute(ready.read_only())
let disabled = send.execute(noop_ok) // .Err(CommandError.Disabled)
let _c = ready.set(true)
let done = send.execute(noop_ok)     // .Ok(())
```

More in [Commands and events](./docs/commands-events.md).

## Collections that send changes

Edit a `SourceList<T>` or `SourceCache<K, T>` once; downstream `ChangePipe` stages transform only the delta batch, keeping row identity and index order intact.

```blood
let scores: breactive.SourceList<u64> = breactive.SourceList.new([42u64, 7u64, 99u64])
let conn = scores.connect()?
let filt = breactive.ListFilterPipe.from_fn(move conn, ge_50)
let sorted = breactive.ListSortPipe.new(move filt, breactive.FnComparer.new(desc))
let view = breactive.ObservableListView.new(move sorted)

scores.edit { mut list =>
    list.push(65u64)
    list.push(12u64) // filtered out downstream
    let _rm = list.remove(1)
}?
let items = view.items()? // [99, 65]
```

More in [The collection model](./docs/collections-model.md) and [Sorting, paging and virtualization](./docs/sorting-paging.md).

## Tests without sleeping

Time-based operators depend on `shareable service Scheduler`. Provide `ManualScheduler` in tests to drive timers deterministically with zero sleeps.

```blood
let clock: breactive.ManualClock = breactive.ManualClock.new()
let state = clock.share_state()
provide { breactive.ManualScheduler(move state) } {
    let deb = breactive.DebouncePipe.new(breactive.VecValuePipe.from_vec(["rust"]), 300_000_000)
    let _p1 = deb.poll()?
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
provide { breactive.Diagnostics.Live } {
    breactive.Diagnostics.record_change_batch(3, 0, 0, 0, 0)
    let snap = breactive.Diagnostics.snapshot()
}
```

More in [Performance](./docs/performance.md).
