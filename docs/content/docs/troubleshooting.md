---
title: Troubleshooting
description: Symptoms, causes and fixes for linear handles, missing initial values, re-entrancy, Blood compiler errors, services, and concurrency in BReactive.
group: Guides
order: 220
---

Find the symptom, check the cause, apply the fix. Most issues trace back to three Blood + BReactive invariants: `linear` handles must be closed explicitly, pipelines are pull-based with synchronous commit delivery, and `Mutex` / `EvalStack` checks report re-entrancy and cycles as typed errors instead of deadlocking.

## Nothing is delivered or handles fail to compile

| Symptom | Cause | Fix |
|---|---|---|
| `linear_not_consumed` on a `Signal`, `SourceCache`, `CacheConnection`, `Subscription`, or pipe | BReactive handles are `linear struct`s | Close explicitly with `.close()`, `.dispose()`, `.into_upstream()`, or `.into_pipe()`; duplicate owners with `.share()` |
| Early `?` fails to compile near a linear handle | Exiting via `?` skips cleanup of live linear locals | Collect into a `Result` / `try { ... }`, close linear handles in both paths, then re-propagate |
| Work registered with `ViewModelActivator` never runs or stops immediately | `ActivationToken` was dropped or never committed | Hold the `ActivationToken` returned by `activate()` / `PendingActivation.commit()`, and call `.dispose()` on teardown |
| Late consumer misses an event | Used `EventBus<T>`, which does not replay | Use `Signal<T>` for current state, or subscribe before calling `emit` |
| `ObservableListView` / `ObservableCacheView` looks empty | `.sync()` was never called | Call `view.sync()?` after upstream writes |

## Missing initial values

| Symptom | Cause | Fix |
|---|---|---|
| No initial value from a `Signal` | Subscribed to `changes()` | Use `values()` for baseline + updates |
| Empty source `connect()` emits nothing | An empty source sends no snapshot batch | Wrap with `StartWithEmpty` / `start_with_empty` |
| `CacheCountPipe` / `ListCountPipe` stays silent on an empty source | Count emits only when the count changes | Seed initial state with `0`, or use `CacheIsEmptyPipe` / `ListIsEmptyPipe` (which emit an initial `bool`) |
| `ComputedFromStream` keeps its initial value | Never called `push_latest(...)` or `poll()` | Feed polled pipe values into `ComputedFromStream.push_latest` |
| `SkipInitial` dropped the first real edit | Source was empty when connected | Use `changes()` directly when the source starts empty |
| Dynamic filter shows nothing | `CacheDynamicFilter.set_state` was never called | Initialize state from `signal.get()` before draining source batches |

## Views that do not update

| Symptom | Cause | Fix |
|---|---|---|
| Filter, sort, or group ignores an in-place change | Nothing emitted a `Refresh` | Use `refresh_key` / `refresh_all` or `CacheAutoRefresh` / `ListAutoRefresh` |
| `auto_refresh` fires for every item at startup | Driven by `Signal.values()` | Use `Signal.changes()` as the trigger |
| `CacheTransform` skips refreshes | Constructed with `new()` (`transform_on_refresh = false`) | Construct with `CacheTransform.with_refresh(true)` |
| Rows lose identity/selection on every poll | Reloaded via `load` (`Clear` + re-add) | Use `edit_diff` / `edit_diff_with` |
| Paging shows an empty page after filtering | `PageRequest` stayed past the narrowed result (zero-based, unclamped) | Call `pager.set_request(PageRequest.new(0, size))` when filters change |
| `BatchIf` with timeout ignores `Signal.set(true)` after auto-resume | Signal still holds `true`, so `set` suppresses it | Call `Signal.replace(true)` to re-arm |

## Errors returned

| Error | Cause | Fix |
|---|---|---|
| `CollectionError.NestedUpdate` | Same-thread re-entry into a source (`Mutex.is_held_by_current_task`) from inside its own `edit` closure or selector | Use `ListUpdater` / `CacheUpdater` read methods inside `edit`, or move the access outside |
| `CollectionError.Contended` | `try_with_lock` called while another task holds the source lock | Retry later or use `with_lock_blocking` |
| `CollectionError.Poisoned` | A runtime trap (bounds check, integer overflow, div by zero) fired while holding the lock | Keep edit closures trap-free (Blood has no `catch_unwind`); recreate the source |
| `CollectionError.MissingKey` / `.IndexOutOfRange` / `.Disposed` | Invalid key, out-of-range index, or closed handle | Check `contains_key` / `len()` and handle lifetime |
| `ReactiveError.Cycle` | `Computed` dependency cycle detected by explicit `EvalStack` | Break the cycle in the `Computed1..3` graph |
| `CommandError.Disabled` | `can_execute` is `false` or `ExecutionPolicy.RejectConcurrent` rejected an overlapping run | Check `cmd.can_execute().get()` |
| `CommandError.Cancelled` | Superseded under `ExecutionPolicy.CancelPrevious` or cancelled via `cancel_active()` | Treat as normal cancellation |

## Blood `0.0.19` compiler and lint diagnostics

| Diagnostic | Cause | Fix |
|---|---|---|
| `ambiguous dot call .has_pending` | `ChangePipe`, `ValuePipe`, and other traits share `has_pending` | Qualify `ChangePipe.has_pending(p)` or call the concrete type's `has_pending` |
| `[check] unsupported construct: generic_trait` | Direct trait dispatch on a generic adapter struct | Call the inherent `<Pipe>.poll(mut p)?` / `<Pipe>.has_pending(p)` method |
| `no impl of Portable` / `Shareable` / `Storable` on `Fn*` | Blood `fn(...)` struct fields cannot cross threads | Use data/ZST functor structs implementing `Predicate`, `OwnedMapper`, `Comparer`, or `KeySelector` |
| `second_class_closure` / `unsupported:closure` | Storing a closure in a local/field or calling a closure inline inside `fork { ... }` | Pass closures inline to calls, or hoist `fork` bodies into named `fn`s |
| `view_escapes` on generic `apply` / `poll` | Returning a borrow derived from `mut st` or a functor closure | Call `clone_detached` (`src/source_lock.blood`) or use zero-closure `apply_with_*` helpers |
| `syntax_error` on `/* */`, `let mut`, or `as` | Disallowed syntax in Blood | Use `//` / `///`, `let x: u64 = 0`, and `.to_u64()` / `.to_f64()` |
| `assertless_test` lint warning | Cross-file test helper lacks an assertion prefix | Prefix helper names with `assert_`, `expect_`, `check_`, or `verify_` |
| `large_copy_struct` lint warning | `@derive(Copy)` struct exceeds 64 bytes | Drop `Copy` on large snapshots (like `ChangeSummary` / `DiagnosticsSnapshot`) |
| `blood test --release` refuses a test | Uses `Tasks.Deterministic`, `SimClock`, or `fiber_yield()` | Switch to `std.tasks.PoolTasks` (`.Scheduler` is in `test_caps`) |

## Services, threads, and non-goals

- **Timed operator never fires in tests:** verify you called `clock.advance_ns(...)` and forwarded every returned `task_id` to `.fire(task_id)`.
- **No `Diagnostics` counts recorded:** `Diagnostics` defaults to `Diagnostics.Noop`; wrap the scope in `provide { Diagnostics.Live } { ... }`.
- **`of_type` / `AnyItem` / `changes_rx` / `SortReason` / `ConnectionStatus` not found:** intentional non-goals — model closed variants with a Blood `enum`, use `ChangePipe` / `ValuePipe`, match `ListChangeReason` / `CacheChangeReason`, and use `StreamStatus` (`Pending`, `Loaded`).

Next: [Coming from DynamicData and ReactiveUI](./coming-from-dynamicdata.md).
