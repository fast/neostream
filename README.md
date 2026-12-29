# neostream

A pull-based asynchronous stream library for Rust 1.85 and later. It uses the standard library, runs on the caller's executor, and has no crate dependencies.

```rust
use neostream::{StreamExt, TryStreamExt, from_iter};

async fn expand(input: &[Result<u32, &'static str>]) -> Result<Vec<u32>, &'static str> {
    from_iter(input.iter().copied())
        .try_filter_map(|n| Ok((n > 0).then_some(n)))
        .try_flat_map(|n| from_iter(0..n).map(Ok))
        .try_collect()
        .await
}
```

## Choosing an operation

Use `once(value)` for a single item and `from_iter(items)` for a sequence. Both yield each item unchanged. If `job` is a future, `once(job)` and `from_iter([job])` yield the future itself. Use `from_future(job)` to poll it on demand and yield its output.

- Use `map`, `filter_map`, `and_then`, or `try_filter_map` for synchronous work. Use `then` for sequential asynchronous work.
- Use `flat_map` or `try_flat_map` to drain each inner stream before reading the next input. A transformation can pass an error through and still yield later items. `try_collect` stops at the first observed error and drops the stream it owns.
- Use `poll_fn` when a caller needs precise control over which upstream items to request, for example to stop at a row limit in the middle of a batch.

## Bounded concurrency

```rust
use neostream::{StreamExt, TryStreamExt, from_iter};

async fn read_ordered<T, E>(
    jobs: impl IntoIterator<Item = impl Future<Output = Result<T, E>>>,
) -> Result<Vec<T>, E> {
    from_iter(jobs).buffered(8).try_collect().await
}
```

`buffered` delivers in input order. `buffer_unordered` delivers in the order completions are observed. Each pull admits work into vacant slots and polls all newly admitted and previously notified futures once before yielding an output. A child that wakes itself waits until the next poll. Completed outputs continue to occupy slots until delivered. Only the next pull refills a vacated slot.

`buffer_by_ordered` and `buffer_by_unordered` take pairs of a future and its weight. Admission stops when either limit is reached. The last item may push the total over the weight threshold, so a single oversize item can run. Its weight stays charged until delivery. Use `FutureSet` when the caller decides which jobs to insert as other jobs finish.

All progress is driven by polling. If processing one output must wait for a sibling to run, keep polling the stream or run the work in independent tasks. Dropping the stream drops the futures and any undelivered outputs. The cancellation behavior of separately spawned work belongs to its executor.

## Implementing a source

Implement `Stream::poll_next` with a pinned mutable receiver and a task context. A pending poll must arrange to wake the latest caller when progress becomes possible. Stop at the first `None`, or use `fuse` to make subsequent pulls return `None` too. Pin a non-`Unpin` source with `std::pin::pin!` to call `next`, or call `boxed` to erase its concrete type as a sendable `BoxedStream`. The core trait permits borrowed and thread-local streams.

## Examples

Run these scenarios from the workspace root. Each example explains what to look for in its output.

```shell
# How do I keep reading after a malformed sample?
cargo run -p examples --example latency_samples

# How do I skip two rows and take three across batches?
cargo run -p examples --example row_limit

# How do I read files concurrently and print counts in path order?
cargo run -p examples --example ordered_reads -- README.md Cargo.toml

# How do I limit prefetch by block count and size?
cargo run -p examples --example prefetch
```

## License

Licensed under the [Apache License, Version 2.0](https://www.apache.org/licenses/LICENSE-2.0).
