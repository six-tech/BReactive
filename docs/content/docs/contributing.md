---
title: Contributing and releases
description: Repository layout, Blood language rules, verification and benchmark commands, CI workflows, and tag-gated releases for BReactive.
group: Project
order: 240
---

This page is for contributors working on BReactive itself (`github.com/six-tech/BReactive`), ported from `dXn.Reactive` (`v1.1.1-1-gfa6b6f7`) to Blood `0.0.19`.

## Repository layout

| Path | Contents |
|---|---|
| `package.blood` | manifest: `name: "breactive"`, `version: "0.1.0"`, `caps: []`, `test_caps: [.Fs, .Env, .Stdio, .Clock, .Scheduler]` |
| `AGENTS.md` | repository architecture, Blood language rules, and verification standard |
| `src/` | pure library (`caps: []`): foundation (`error`, `functor`, `diagnostics`, `scheduler`, `delivery`), scalar (`subscription`, `disposal`, `activation`, `signal`, `computed`, `effect`, `command`, `event_bus`, `value_stream`), collections core (`change`, `collections_error`, `hash`, `key_order`, `source_lock`, `connection`, `keyed_delivery`, `ordered_emitter`, `diff`, `source_list`, `source_cache`, `observable`, `pipe`), and operator suites (`numeric`, `ops_*.blood`) |
| `tests/` | unit, fuzzer, concurrency, integration, doc-example, and `@budget(max_heap_allocs: 0)` tests |
| `benches/reactive_benches.blood` | 10 `std.perf.Bencher` benchmarks |
| `docs/` | Astro documentation site deployed to GitHub Pages (`https://six-tech.github.io/BReactive/`) |
| `.github/workflows/ci.yml` | `blood check`, `blood lint`, dev + release `blood test --all-reaching` on `ubuntu-24.04` and `macos-15` |
| `.github/workflows/docs.yml` | `pnpm build` + `pnpm check:links` on PRs; Pages deploy on `main` |
| `.github/workflows/release.yml` | tag-gated `vX.Y.Z` verification, `git archive`, `SHA256SUMS.txt`, and GitHub Release |

## Coding rules

- **Zero unsafe and zero legacy hacks:** zero `unsafe`, zero `thread_local!`, zero `Arc<dyn Fn>`, zero `Rc`/`RefCell`, zero `std.hot.box_*`, zero `str.clear()` in pure functions, zero `rxrust`, zero `dyn Any` `of_type`, zero `SortReason` / `ConnectionStatus::{Errored, Completed}`, zero `catch_unwind`, and zero placeholder comments or incomplete implementations.
- **Keep the library pure:** `caps: []` in `package.blood`; host capabilities stay in `test_caps`.
- **Explicit visibility and idiomatic Blood:**
  - `pub` on exported items/fields and `priv` on internal helpers/fields (never leave new items bare).
  - `let i: u64 = 0; i += 1` (never `let mut`).
  - `@derive(Copy, Eq)` on plain value structs/enums `<= 64B` (never `copy struct`).
  - `//` and `///` comments only (`/* */` is a syntax error).
  - `.to_u64()`, `.to_i64()`, `.to_f64()` (no `as` casts).
  - `.Some(x)`, `.None`, `.Ok(x)`, `.Err(e)` leading-dot variants; trailing `needs { ... } fails { ... }` after `-> ReturnType`.
  - Standalone `pub fn Type.method(...)` definitions (no inherent `impl Type {}` blocks).
  - Never call user callbacks or acquire nested source locks while holding a `Mutex` (use `Mutex.is_held_by_current_task`).
  - Prefix cross-file test assertion helpers with `assert_`, `expect_`, `check_`, or `verify_`.
- **Zero-allocation steady state:** maintain reusable scratch `Vec` buffers and `apply_into` on Layer A state machines, and keep `tests/perf_budget_tests.blood` passing under `@budget(max_heap_allocs: 0)`.

## Verification commands

Use an isolated `--db` per parallel worker during iteration, then run the full finish gate against the default store:

```text
// Inner loop (isolated store)
blood --db .blood/worker-dev test -k 'scalar' tests/scalar_tests.blood

// Finish gate (default store)
blood check
blood lint --json
blood test --all-reaching
blood test --release --all-reaching

// Benchmarks
blood bench -k bench_ --samples 5 benches/reactive_benches.blood
```

Documentation site build and link verification (use `;` instead of `&&` in Windows PowerShell 5.1):

```text
pnpm --dir docs install --frozen-lockfile
pnpm --dir docs build
pnpm --dir docs check:links
```

Requirements for green CI and PR merges:

- `blood check` exits `0`.
- `blood lint --json` reports `0` findings (`0` warnings, `0` advice).
- Both dev and release `blood test --all-reaching` report `0` failed, `0` skipped, `0` refused.
- Never weaken assertions, widen tolerances, fake warmup, or skip failing tests.
- Never use `Tasks.Deterministic`, `SimClock`, or `fiber_yield()` in tests (native `--release` refuses VM-fiber tests); use `ManualScheduler` for virtual clocks and `PoolTasks` for multi-threaded tests.

## CI workflows

- **CI (`.github/workflows/ci.yml`):** triggers on pushes to `main` and all pull requests across `ubuntu-24.04` and `macos-15` with `BLOOD_VERSION: "0.0.19"`. Caches `~/.blood`, installs Blood `0.0.19` (plus Clang 16+ on Linux), and runs `blood check`, `blood lint`, `blood test --all-reaching`, and `blood test --release --all-reaching`.
- **Docs (`.github/workflows/docs.yml`):** runs when `docs/**` or `.github/workflows/docs.yml` changes; uses Node 24 and pnpm 10, runs `pnpm install --frozen-lockfile`, `pnpm build`, and `pnpm check:links`, and deploys to GitHub Pages on `main`.
- **Release (`.github/workflows/release.yml`):** triggers on `v*.*.*` tags (or manual `workflow_dispatch`), verifies `package.blood` `version` matches the tag, runs the full `ubuntu-24.04` gate (`check`, `lint`, dev + release `test --all-reaching`), builds `breactive-<version>.tar.gz` + `SHA256SUMS.txt` via `git archive`, and publishes the GitHub Release.

## Documentation conventions

- Every guide under `docs/content/docs/*.md` uses YAML frontmatter (`title`, `description`, `group`, `order`) with **no `# H1`** in the Markdown body.
- Use relative `./<guide>.md` links between guides so `pnpm --dir docs check:links` verifies every link.
- Write all code examples in fenced `blood` blocks matching real `src/*.blood` signatures (keep `tests/doc_examples_tests.blood` aligned with doc updates).

## Installing a tagged release

```sh
blood pkg add github:six-tech/BReactive@v0.1.0
```

Or declare the dependency in `package.blood`:

```blood
Dep {
    name: "breactive"
    source: .Git { url: "https://github.com/six-tech/BReactive", tag: "v0.1.0" }
}
```

Back to [Get started](./getting-started.md).
