---
title: Application patterns
description: Layer services, ViewModels and views, feed signals into collection pipelines, and apply change sets on a UI thread in BReactive.
group: Guides
order: 170
---

The previous pages described the building blocks. This page shows how they fit together in Blood: how to layer linear state handles, how to bridge scalar signals and collection pipelines, and how to marshal incremental change sets to a UI loop.

## Layering

```mermaid
flowchart TB
    subgraph Services["Services / model"]
        SC[("SourceCache / SourceList<br/>(private, linear)")]
    end
    subgraph VM["ViewModel"]
        SIG["Signal / ReadSignal<br/>(input state)"]
        DER["Layer A state machines<br/>or Layer B ChangePipe chain"]
        CMD["Command / AsyncCommand"]
        ACT["ViewModelActivator"]
    end
    subgraph View
        BIND["UI frame drain<br/>(mailbox / Observable*View)"]
    end
    SC -- "connect()" --> DER
    SIG -- "values() / read_only()" --> DER
    DER -- "ChangeSet batches" --> BIND
    SIG -- "values()" --> BIND
    BIND -- "set() / execute()" --> SIG
    BIND --> CMD
    CMD -- "edit" --> SC
```

- **Services own sources.** Keep `SourceCache` and `SourceList` private inside the model; expose `connect()` connections or read-only [observable wrappers](./materialization.md#observable-wrappers) (`ObservableCache`, `ObservableList`).
- **ViewModels own inputs and derivations.** `Signal` handles hold user-controlled state (search, sort column, page, selection). Layer A state machines or Layer B `ChangePipe` chains derive the view. `Command` and `AsyncCommand` coordinate actions.
- **Views bind and forward input.** Views activate via `ViewModelActivator`, poll pending mailboxes or `ObservableListView.sync()` once per frame, and push user input back through `Signal.set` or `Command.execute`.

## Bridging scalars and collections

Scalar graphs (`Signal`, `Computed1..3`, `EventBus`) fail with `ReactiveError`, commands fail with `CommandError`, and collection pipelines fail with `CollectionError` (`src/error.blood`). Conversion helpers live in `src/collections_error.blood`:

- `collection_error_from_reactive(err)` converts `ReactiveError` -> `CollectionError`.
- `reactive_error_from_collection(err)` converts `CollectionError` -> `ReactiveError`.
- `CollectionError.message()`, `.is_poisoned()`, `.is_nested()`, `.is_contended()`, and `.is_retryable()` classify collection errors cleanly.

Because `SignalValueStream<T>` implements `ValuePipe<T>`, pass `signal.values()` directly into dynamic collection pipes such as `CacheFilterWithStatePipe` or `ListFilterWithStatePipe`, or read `signal.get()` and update Layer A state machines (`ListPage.set_request`, `CachePage.set_request`, `ListDynamicFilter.set_state`).

```blood
namespace breactive_docs_example

priv fn example_page_signal() fails { CollectionError } {
    let rows = SourceList.new([10u64, 20, 30, 40, 50, 60])
    let page = Signal.new(PageRequest.new(0, 2))
    let conn = rows.connect()?
    let pager = page_list(move conn, page.get())
    let first_page = pager.poll()?
    assert !first_page.is_empty()

    // Drive a new page request from the signal without rebuilding the pipe.
    let _chg = page.set(PageRequest.new(1, 2))
    let maybe_resp = pager.set_request(page.get())
    assert maybe_resp.is_some()

    let conn_back = pager.into_upstream()
    conn_back.close()
    page.close()
    rows.close()
}
```

### Mirroring a collection aggregate into a `Command`

Because Blood closures are second-class and cannot be stored in struct fields, `Command` and `AsyncCommand` (`src/command.blood`) store only their lifecycle state (`CommandState`, `ExecutionPolicy`, `can_execute: ReadSignal<bool>`, `is_executing: ReadSignal<bool>`), and receive the action closure at each `.execute(...)` call.

To gate a command on a collection aggregate ("checkout is enabled when the cart is non-empty"), feed the output of `CacheIsEmptyPipe` into `ComputedFromStream<bool>` and hand `has_items.read_signal()` to `Command.with_can_execute`:

```blood
namespace breactive_docs_example

priv fn example_cart_command() fails { CollectionError } {
    let lines = SourceCache.new<u64, u64>()
    let conn = lines.connect()?
    let non_empty = CacheIsEmptyPipe.new(move conn, false) // want_empty = false -> is_not_empty
    let has_items = ComputedFromStream.new<bool>(false)
    let checkout = Command.with_can_execute(has_items.read_signal())

    assert !checkout.can_execute().get()

    let _b = lines.add_or_update_key(7, 1)?
    for flag in non_empty.poll()? {
        has_items.push_latest(flag)
    }
    assert checkout.can_execute().get()

    let ran = try {
        checkout.execute() { .Ok(()) }
        true
    } catch {
        CommandError.Disabled => false
        CommandError.Cancelled => false
        CommandError.Failed { .. } => false
        CommandError.Reactive { .. } => false
    }
    assert ran

    checkout.close()
    has_items.close()
    non_empty.into_pipe().close()
    lines.close()
}
```

## Binding to a UI loop

BReactive is UI-neutral and has zero host-toolkit dependencies (`caps: []`). A UI binding has three jobs:

1. **Own linear handles cleanly** for the view's lifetime — inside a struct with an explicit `close(move self)` method, a `DisposeBag`, or a `ViewModelActivator` activation (`begin_pending` / `commit` / `abort` or `activate_with`).
2. **Marshal onto the UI thread.** Writers enqueue into lock-free/staging `DeliveryQueue<T>` mailboxes (`SourceList.connect()`, `SourceCache.connect()`, `Signal.values()`). The UI frame loop drains pending batches once per frame with a fast O(1) atomic `has_pending()` check (Trap 3) before touching any queue lock.
3. **Apply changes incrementally.** Match each `ListChange` or `CacheChange` variant and apply updates in order (`apply_list_changes` and `apply_cache_clone_changes` illustrate exact application order).

```blood
namespace breactive_docs_example

priv fn drain_ui_frame(
    mut conn: ListConnection<str>,
    mut widget_rows: Vec<str>,
) fails { CollectionError } {
    if !ChangePipe.has_pending(conn) {
        return // O(1) atomic fast path (Trap 3)
    }
    let batches = ChangePipe.poll_changes(mut conn)?
    for batch in move batches {
        for change in move batch.changes {
            match move change {
                .Add { index, item } => {
                    let _ = try { widget_rows.insert(index, item) }
                }
                .AddRange { index, items } => {
                    let offset: u64 = index
                    for item in move items {
                        let _ = try { widget_rows.insert(offset, item) }
                        offset += 1
                    }
                }
                .Remove { index, .. } => {
                    let _ = try { widget_rows.remove(index) }
                }
                .Clear { .. } => widget_rows.clear()
                _ => {} // Handle Replace, Move, RemoveRange, Refresh in full bindings
            }
        }
    }
}
```

Guidance for real bindings:

- Put `CachePage` / `CacheVirtualize` (or `page_keyed` / `virtualize_keyed`) upstream of UI rows so the widget tree sees only the visible window.
- Put `BatchTimed`, `BufferInitial`, or `BatchIf` before draining so rapid bursts collapse into one frame update.
- Use keyed pipelines (`sort_keyed_*`, `page_keyed`, `virtualize_keyed`) wherever rows carry selection, focus, or expansion state.
- Use `ObservableListView` / `ObservableCacheView` when the view needs random access alongside incremental sync.

## Lifetime checklist

- Every `linear` handle (`Signal`, `ReadSignal`, `Computed*`, `SourceList`, `SourceCache`, `ListConnection`, `CacheConnection`, `EventBus`, `Subscription`, `DisposeBag`, `ViewModelActivator`, `ActivationToken`, `Command`, `AsyncCommand`) is explicitly shared with `.share()` and released with `.close()` / `.dispose()`.
- Capture only the specific handles needed by callbacks or `fork` workers (never create ownership cycles).
- Keep per-item finalization inside `CacheDisposePipe` / `ListDisposePipe` / `CacheAsyncDisposePipe`.
- Share expensive derived pipelines via `ListRefCountHub` / `CacheRefCountHub` rather than opening duplicate operator chains.

Next: [Recipes](./recipes.md).
