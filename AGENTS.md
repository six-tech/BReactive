# BReactive -- Agent Rules & Architecture

BReactive is a full port of `dXn.Reactive` (`v1.1.1-1-gfa6b6f7`) to Blood `0.0.19` with zero `unsafe`, zero `thread_local!`, zero `Arc<dyn Fn>`, and `caps: []`.

## Mandatory Blood Skill Rule

**ALWAYS load and follow the Blood skill before writing, editing, or debugging ANY `.blood` or `package.blood` file:**
- Read the installed `blood` skill (`blood/SKILL.md` and `references/{language,errors,traps}.md`) and `bloodport` skill (`bloodport/SKILL.md` and `references/rust-to-blood-patterns.md`).
- Use the native `blood` CLI (on Windows ensure `$env:LOCALAPPDATA\Programs\Blood\bin` is on `PATH`):
  - `blood guide <topic>` (`std`, `language`, `ownership`, `effects`, `packages`, `traps`, `concurrency`, `perf`)
  - `blood map --sig src/` / `blood show --docs <sym>`
  - Inner loop: `blood --db .blood/worker-<name> test -k '<pat>' <file>` (always pass an isolated `--db .blood/worker-<name>` per parallel worker; use the default `.blood/store` only for final verification after removing `.blood/worker-*`).
  - Finish gate: `blood check`, `blood lint --json` (0 findings), and `blood test --release --all-reaching` (0 failed, 0 skipped, 0 refused).

## Blood Language Rules (Never Violate)

- **Visibility:** Always write explicit `pub` on exported items/fields and `priv` on internal items/fields. Never leave new definitions bare.
- **Idiomatic Blood:**
  - `let i: u64 = 0; i += 1` (never `let mut`).
  - `@derive(Copy, Eq)` on plain value structs/enums (never `copy struct`).
  - `f(mut x)` / `f(move x)` explicit at call sites (dot-call `mut` is automatic).
  - Trailing `needs { ... } fails { ... }` AFTER `-> ReturnType`.
  - `.Some(x)`, `.None`, `.Ok(x)`, `.Err(e)` (never `Option.Some { value: x }`).
  - `//` and `///` comments ONLY (`/* */` is a syntax error).
  - No `as` casts -- use `.to_f64()`, `.to_u64()`, `.to_i64()`, `.to_u32()`, etc.
  - Zero `unsafe`, zero `thread_local!`, zero `Rc`/`RefCell`, zero `std.hot.box_*`, zero `str.clear()` in pure functions.
  - Standalone `pub fn Type.method(...)` definitions (no inherent `impl Type {}` blocks).
  - No trait associated types, no unrefined `type` aliases, no blanket `impl<T> Trait for T`.
  - Second-class closures only (pass inline as call args; never store capturing closures in locals/fields).
  - Omit trailing `;` unless separating two statements on one line.
  - Use `std.mem.take` / `std.mem.replace` / `Vec.replace` / `Vec.take` instead of moving out of index places.
  - Keep pure library code `caps: []` in `package.blood`; confine host effects (`std.sys.Fs`, `std.sys.Stdio`) to `tests/` under `test_caps: [.Fs, .Env, .Stdio]`.
  - Prefix cross-file test assertion helpers with `assert_`, `expect_`, `check_`, or `verify_` to avoid `assertless_test` lint findings.
  - Never invoke user callbacks or acquire nested source locks while holding a `Mutex` (`Mutex` traps on same-thread re-entry; use `Mutex.is_held_by_current_task`).

## Architecture & Module Map (`namespace breactive`)

- `src/error.blood` -- `ReactiveError`, `CommandError`, `CollectionError` (`@derive(Eq, Show)`)
- `src/functor.blood` -- `Predicate`, `StatePredicate`, `Mapper`, `FallibleMapper`, `KeySelector`, `Comparer`, `Readable`, `ChangePipe`, `ValuePipe`, `NumericAcc`, `Numeric`, and stateless `Fn*` wrappers
- `src/diagnostics.blood` -- `ChangeStatistics`, `ChangeSummary`, `DiagnosticsSnapshot`, `shareable service Diagnostics default Diagnostics.Noop`, `layer Diagnostics.Live`
- `src/scheduler.blood` -- `ScheduledHandle`, `shareable service Scheduler`, `layer ManualScheduler`, `layer TasksScheduler`, `OperatorTimer`
- `src/delivery.blood` -- `DeliveryQueue<T>` (per-subscriber FIFO `VecDeque<T>`, 1-sub zero-clone direct-move fast path, atomic `has_pending()`)
- Wave 1-2 modules (added by later waves): scalar (`Signal`, `Computed`, `Effect`, `Command`, `AsyncCommand`, `EventBus`, `Subscription`, `ValueStream`), collections core (`ChangeSet`, `KeyOrder`, `SourceList`, `SourceCache`, `StartupConnection`, `edit_diff`), and incremental operator suites.

## Verification Standard

- Upstream reference: `dXn.Reactive` (`v1.1.1-1-gfa6b6f7`)
- Zero `unsafe`, zero `thread_local!`, zero `rxrust`/`dyn Any` `of_type`, zero unused legacy stubs, zero `TODO`/`FIXME`/`stub`.
- `blood check`, `blood lint --json` (0 findings), dev + release `blood test --all-reaching` (0 failed, 0 skipped, 0 refused), `blood bench`, and Astro `docs/` build + link check must all pass.
- Never weaken assertions, widen tolerances, or skip failing tests.

## Releases (BloodyRelease)

`BloodyRelease` is in effect for releases, configured by `bloody-release.toml` (single package `breactive` with `vX.Y.Z` tags; existing `.github/workflows/release.yml` publishes GitHub Releases, so `git_release_enable = false`).

- **Use Conventional Commits** (`feat:`, `fix:`, `perf:`, `feat!:`). **Do not manually bump `package.blood` versions, edit `CHANGELOG.md` release headers, or push `v*.*.*` tags by hand** — let `bloody-release` drive them.
- **Install CLI:** download `bloody-release-{linux-x86_64,macos-arm64,windows-x86_64.exe}` from https://github.com/six-tech/BloodyRelease/releases/latest (or build from `../BloodyRelease` via `blood build --opt 3 pkg/bloody_cli -o target/bloody-release`).
- **Standard commands (run from repo root):**
  - Preview next bump & tags: `bloody-release update --manifest-path package.blood --dry-run -o json`
  - Apply version bump & `CHANGELOG.md`: `bloody-release update --manifest-path package.blood`
  - Open/update Release PR: `bloody-release release-pr --manifest-path package.blood --git-token "$GIT_TOKEN"`
  - Preview/create release tag (`verify_check`, `verify_lint`, `verify_test` enabled): `bloody-release release --manifest-path package.blood --dry-run` (drop `--dry-run` and pass `--git-token "$GIT_TOKEN"` to tag & push)
  - Explicit version override: `bloody-release set-version <version> --manifest-path package.blood`
  - Note: a tag pushed with default `GITHUB_TOKEN` will not trigger downstream `.github/workflows/release.yml`; use a PAT or GitHub App token when automating CI tag pushes.
