# Contributing to neostream

## Source map

Start with the [runnable examples](examples/README.md) to see how callers handle errors, slice batches and control concurrent reads.

| Area                                          | What to look for                                                |
| --------------------------------------------- | --------------------------------------------------------------- |
| [Core](neostream/src/lib.rs)                  | The stream contract, pinned forwarding and type erasure         |
| [Sources](neostream/src/sources.rs)           | Streams from values, iterators, futures and polling functions   |
| [Combinators](neostream/src/combinators.rs)   | Transformations, fallible pipelines and consumers               |
| [Compatibility](neostream/src/compat.rs)      | Optional adapters for streams from the futures ecosystem        |
| [Concurrency](neostream/src/buffer.rs)        | Admission, child wakeups and delivery of buffered results       |
| [Integration tests](tests-integration/tests)  | Ordering, backpressure, borrowing and cancellation              |

## Setup

Install Rust with [rustup](https://rustup.rs/). Building, testing and benchmarking work on Rust 1.85.0 or later. Nightly provides the formatter, Clippy, rustdoc checks and Miri.

```shell
rustup toolchain install nightly --profile minimal --component rustfmt,clippy,miri
cargo install --locked taplo-cli@0.10.0 typos-cli@1.44.0 hawkeye@7.2.0
```

## Workspace commands

Run the [workspace tasks](xtask/src/main.rs) from the repository root or a member directory.

```shell
cargo x build --locked
cargo x check
cargo x test
cargo x lint
cargo x miri
```

Use `cargo x lint --fix` to apply formatting, lint and license header fixes. Run `cargo x lint` again to verify the result. The [repository guidelines](AGENTS.md) cover code review and testing conventions.

## Benchmarks

The [benchmark](benchmarks/benches/main.rs) compares `filter_map` followed by `collect` with a `while let` loop calling `next` on the same ordered stream. Each round processes 64 jobs with a concurrency limit of eight. One job in four yields once. The timed loop includes stream construction, polling, collection, validation and output destruction. The runtime is reused across rounds. This workload measures stream scheduling without file I/O.

```shell
cargo x bench -- --test
cargo x bench -- --repeat 7 --raw
```

The first command checks the outputs once. The second alternates execution order and reports the median and range in milliseconds for a fixed number of rounds. Keep the round count and toolchain identical when comparing revisions.
