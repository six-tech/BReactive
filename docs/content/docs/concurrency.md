---
title: Concurrency and platforms
description: Ordering guarantees, Mutex.is_held_by_current_task re-entrancy checks, EvalStack, DeliveryQueue, Scheduler layers, std.tasks workers, and platform targets.
group: Guides
order: 200
---

BReactive is thread-safe with **zero `unsafe`**, **zero `thread_local!`**, and **zero `Arc<dyn Fn>`**. All shared state sits behind Blood `std.sync` primitives (`Shared<Mutex<T>>`, `CachePadded<Atomic<u64>>`, `Channel<T>`/`Sink<T>`), while `caps: []` keeps the library completely free of host I/O assumptions.

## Where code runs

| Producer / Operator | Execution site |
|---|---|
| `Signal.set` / `replace` / `update`, `EventBus.emit`, source edits | the publishing thread (enqueues into `DeliveryQueue` after state commit, outside the state lock) |
| `Signal.values()` / `Source*.connect()` | the caller thread registers the mailbox before snapshotting baseline state |
| `BatchTimed`, `BufferInitial`, `BatchIf` with timeout, `CacheExpirePipe`, `DebouncePipe`, `ThrottlePipe`, `SamplePipe` | driven by `shareable service Scheduler` (`ManualScheduler` inline on `advance_ns` or `TasksScheduler` with `std.sys.Clock`) |
| `run_bounded_async_jobs`, `run_bounded_fallible_jobs`, `run_bounded_many_jobs`, `async_dispose_many*` | bounded `fork` worker pool inside `std.tasks.scope` (`needs { std.tasks.Tasks }`) |
| `AsyncCommand.execute` | runs under the caller's `std.tasks.Tasks` layer with a `CancelToken` |

Because consumers **pull** batches from per-subscriber `DeliveryMailbox` / `ChangePipe` handles, slow consumers never block producers holding a source lock, and publishers never invoke arbitrary user callbacks while holding a `Mutex`.

## Ordering guarantees

- **Per queue, strict FIFO commit order.** `DeliveryQueue<T>` stages writes through a single `inbox: Channel<T>` and commits in global FIFO order while updating atomic `total_pending` before per-subscriber `sub_pending` to prevent consumer underflow.
- **Batches are atomic.** Each `ChangeSet<C>` carries the emitting source's monotonic `version` and is delivered whole.
- **Startup races are closed.** `StartupConnection<C>` (`src/connection.blood`) uses a closed phase machine (`Buffering` / `Live`) so live batches arriving during `connect()` snapshot setup are buffered and deduplicated by version with zero dropped or duplicated records. `Diagnostics.record_startup_buffered` tracks active buffered batches when `Diagnostics.Live` is provided.
- **Cross-source order is unspecified.** Concurrent writes to two independent sources or signals may be observed in either order.
- **Keyed watcher routing.** `KeyedChangeHub<K, T>` (`src/keyed_delivery.blood`) buckets watchers by key so `SourceCache.watch(key)` delivers only to watchers interested in touched keys.

## Signals and `Computed` under concurrency

- Signal writes lock the signal state, commit the new value, advance the `ReactiveEpoch`, and push the change outside the lock. Use `Signal.update` (or `try_update`) for atomic read-modify-write rather than `get()` followed by `set()`.
- `Signal.try_get()` and `Signal.try_read(...)` avoid blocking when another thread holds the lock.
- **`EvalStack` replaces `thread_local!`:** cycle detection passes an explicit `EvalStack` (`Vec<u64>`) through `Readable.read_versioned(s, mut stack)`, returning `ReactiveError.Cycle` on cycles with zero thread-local storage.
- **Trap 3 `EpochWatch` fast path:** `Computed1..3` check `EpochWatch.is_fresh()` (one atomic `Acquire` load) before acquiring locks or recomputing inputs.

## Sources under contention (`SourceLock`)

Every `SourceList`, `SourceCache`, and live group protects state with `SourceLock<S>` (`src/source_lock.blood`):

- **Same-thread re-entry** uses `Mutex.is_held_by_current_task` (zero `thread_local!`). Attempting to edit, read, connect, or watch a source from inside its own `edit` closure returns `CollectionError.NestedUpdate` immediately instead of deadlocking.
- **Cross-thread contention** waits on native targets via `with_lock` / `with_lock_blocking` so concurrent writers all succeed; `try_with_lock` returns `CollectionError.Contended` without blocking.
- **Lock order across sources:** when updating two sources from multiple threads, always touch them in one global order or finish one `edit` before opening the next.
- **Functor portability:** data/ZST functor structs (`Predicate`, `OwnedMapper`, `Comparer`, `KeySelector`) satisfy `Portable + Shareable` for cross-thread pipelines. Function-pointer wrappers (`FnPredicate`, `FnMapper`, `FnKeySelector`, `FnComparer`, `FnOwnedMapper`) are `@derive(Copy)` **single-thread only** (Blood `fn(...)` fields do not implement `Portable`, `Shareable`, or `Storable`).

## Failures and no `catch_unwind`

BReactive does **not** use Rust's `catch_unwind` or `Box<dyn Any>` panic boxing:

- Expected failures travel in typed enums (`ReactiveError`, `CommandError`, `CollectionError`) via `fails { ... }` and `Result<T, E>`.
- `CollectionError.Poisoned` is returned if a lock is poisoned by a runtime trap inside a holder; keep edit closures trap-free (avoid unchecked bounds indexing or division by zero inside `edit`).
- Note that `blood` native builds keep checked integer overflow and bounds checks enabled in both dev and release modes.

## Async worker pools (`std.tasks`)

`src/ops_transform_async.blood` and `src/ops_lifecycle.blood` run bounded concurrency using `std.tasks.scope`, named `fn` `fork` workers, `Channel<T>`, and `CancelToken` (never inline closures in `fork`, and never `std.tasks.Tasks.Deterministic` in native release code):

| Function / Type | Behavior |
|---|---|
| `run_bounded_async_jobs` / `run_bounded_fallible_jobs` / `run_bounded_many_jobs` | dynamic pool of `min(limit, jobs)` workers (`effective_concurrency(.Some(0)) -> 1`), superseding stale keys via `AsyncCancellation<I>` |
| `CacheAsyncTransformPipe` / `ListAsyncTransformPipe` | publish outputs in commit order through `OrderedEmitter<V>` |
| `async_dispose_many` / `async_dispose_many_fallible` | run `AsyncDisposeItem` / `FallibleAsyncDisposeItem` via `std.tasks.for_n_unordered` |

Because `AsyncTransformTask` values travel over `Channel<F>`, they must satisfy `Discard + Clone + Portable`.

## Schedulers

Instead of `Arc<dyn Scheduler>`, timed operators declare `needs { Scheduler }` against `shareable service Scheduler` (`src/scheduler.blood`):

```blood
pub shareable service Scheduler {
    fn now_ns() -> u64
    fn schedule_after(delay_ns: u64, task_id: u64) -> ScheduledHandle
    fn cancel(handle: ScheduledHandle) -> bool
}
```

| Layer | Purpose |
|---|---|
| `layer ManualScheduler(move state: Shared<Mutex<ManualClockState>>)` | pure (`caps: []`) virtual clock for deterministic tests; advance with `ManualClock.advance_ns(delta_ns)` |
| `layer TasksScheduler` | live monotonic clock (`needs { std.sys.Clock }`) backed by `TasksClock` |
| custom `layer MyScheduler: Scheduler` | integrate timers into a game/UI frame loop; pass `Shared<Mutex<State>>` as constructor param (layer params must be `Shareable + Portable`, not `mut` borrows) |

Each timed operator tracks generations and cancellation cleanly via `OperatorTimer` (`arm`, `store`, `fire`, `disarm`, `close`).

## Platform support

CI verifies BReactive on:

- `ubuntu-24.04` (`blood check`, `blood lint`, `blood test --all-reaching`, `blood test --release --all-reaching`)
- `macos-15` (`blood check`, `blood lint`, `blood test --all-reaching`, `blood test --release --all-reaching`)

Pinned toolchain: Blood `0.0.19` (`BLOOD_VERSION: "0.0.19"`).

- **Pure library (`caps: []`):** compiles without OS clock, filesystem, env, stdio, or scheduler capabilities; tests opt into `test_caps: [.Fs, .Env, .Stdio, .Clock, .Scheduler]`.
- **WASM / constrained hosts:** BReactive's pure core (`Signal`, `Computed`, `SourceList`, `SourceCache`, Layer A/B synchronous operators, and `ManualScheduler` or custom frame `Scheduler`) avoids OS clock and thread spawning; provide `TasksScheduler` and `std.tasks.PoolTasks` only on hosts with those capabilities.

Next: [Performance](./performance.md).
