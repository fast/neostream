# Repository guidelines

See [CONTRIBUTING.md](CONTRIBUTING.md) for the source map, toolchain setup and benchmark workload. Use `cargo x --help` and `cargo x <command> --help` for the supported workspace commands.

## Rust

- Keep the library minimal (depending only on `futures-core` with default features disabled) and compatible with the Rust version declared in the root [Cargo.toml](Cargo.toml). Keep executors and developer tools in private workspace packages.
- Import through the crate root and re-export public items next to their private module declarations. Use `use Trait as _` for traits imported only for method calls.
- Document observable polling, ordering, error and cancellation behavior. Explain which pinned fields must stay in place and why each unsafe operation preserves that invariant.
- Arrange for a pending operation to notify the latest caller. Wake tasks and drop replaced wakers outside locks.
- Exercise public behavior in [tests-integration](tests-integration/tests). Use deterministic coordination for wakeups and cancellation. Reserve unit tests for internal invariants that public tests cannot reach.

## Verification

Run `cargo x check`, `cargo x test` and `cargo x lint` before handing off changes. Run `cargo x miri` for changes to pinning, wakeups or storage. Use fixed workloads and compare the same inputs in release mode for performance changes.

## Pull requests

Use [conventional titles](.github/semantic.yml) and keep the summary focused on user-visible behavior. Update the [changelog](CHANGELOG.md) under `Unreleased` for significant API, compatibility or behavior changes. Omit internal refactors, CI and tooling changes.
