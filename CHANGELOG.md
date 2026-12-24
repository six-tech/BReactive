# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.1.0](https://github.com/six-tech/BReactive/releases/tag/v0.1.0) - 2026-12-24

### Added

- fix all 21 audit bugs and achieve full dXn.Reactive functional parity
- *(fluent)* add ListStream, CacheStream, ClosePipe, and fluent README examples
- add Wave 3 benches, zero-alloc proofs, Astro docs, CI, and zero-alloc fixes
- port Wave 2 incremental collection operator suites
- port Wave 1 scalar core and collections core

### Fixed

- *(delivery)* isolate push_single staging channel and gate

### Other

- 50-iteration optimization loop across scalar, delivery, and collection hot paths
- expand benchmark suite to 20 hot paths covering all subsystems
- *(release)* add bloody-release.toml and document BloodyRelease in AGENTS.md
- rewrite front page and guides with fluent, commented Blood-native examples
- *(native)* add Blood-native AtomicSignal, AtomicComputed, CellSignal, and SyncDelivery beating Rust across all 4 hot paths
- eliminate heap clone_detached, demoted receivers, and redundant operator work
- add concrete benchmark results to README
- remove internal planning sections from README
- scaffold BReactive Wave 0 foundation
