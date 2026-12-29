# neostream

neostream is a pull-based asynchronous stream library for Rust 1.85 and later. It runs on the caller's executor and has no dependencies by default.

Read up to four pages concurrently, keep the requested order and stop at the first error delivered to the collector.

```rust
use std::io;
use neostream::{StreamExt as _, TryStreamExt as _, from_iter};

async fn read_pages<F>(ids: &[u64], read: impl FnMut(u64) -> F) -> io::Result<Vec<String>>
where
    F: Future<Output = io::Result<String>>,
{
    from_iter(ids.iter().copied())
        .map(read)
        .buffer_ordered(4)
        .try_collect()
        .await
}
```

Each step handles one part of the type. `map(read)` produces futures. `buffer_ordered(4)` polls them and yields results. `try_collect()` collects the successful pages or returns the first error it sees.

## Naming and composition

Choose an operation by the outermost type of the current item. `map` leaves the callback's return value intact. `filter_map` handles one `Option`, `flat_map` drains one `Stream`, and `buffer_ordered` or `buffer_unordered` drives a `Future`. This keeps the choice of concurrency independent of the transformation.

The tables use `Stream<T>` for `Stream<Item = T>` and `Future<T>` for `Future<Output = T>`.

### Choose a source

- `once(value)` yields one item. `from_iter(items)` yields one item per iterator step. Both preserve the item type, so `once(job)` and `from_iter([job])` yield the future itself when `job` is a future.
- `from_future(job)` polls one future on demand and yields its output once.
- `poll_fn(f)` lets a closure decide when to poll upstream, yield an item or stop.

### Transform items with StreamExt

| Operation    | Callback on `T`  | What happens to the return value                          |
| ------------ | ---------------- | --------------------------------------------------------- |
| `map`        | `T -> U`         | Yields `U` unchanged, even if it is a future or a result. |
| `filter`     | `&T -> bool`     | Keeps the original item when the predicate is true.       |
| `filter_map` | `T -> Option<U>` | Yields the value inside `Some` and skips `None`.          |
| `flat_map`   | `T -> Stream<U>` | Drains the inner stream before reading the next input.    |

There is no separate `_async` family. If `read(id)` returns a future, `ids.map(read)` yields futures. Append `.flat_map(from_future)` to finish each read before requesting the next ID, or `.buffer_ordered(4)` to overlap four reads. Both yield the same item type.

### Handle results with TryStreamExt

`TryStreamExt` applies to any stream of `Result<T, E>`. The suffixes `_ok` and `_err` select a branch to transform. The `try_` prefix handles a layer of `Result` as part of an operation.

| Operation        | Callback                    | Output item    |
| ---------------- | --------------------------- | -------------- |
| `map_ok`         | `T -> U`                    | `Result<U, E>` |
| `map_err`        | `E -> D`                    | `Result<T, D>` |
| `try_map`        | `T -> Result<U, E>`         | `Result<U, E>` |
| `try_filter_map` | `T -> Result<Option<U>, E>` | `Result<U, E>` |
| `try_flat_map`   | `T -> Stream<Result<U, E>>` | `Result<U, E>` |

If `decode` returns `Result<U, E>`, `map_ok(decode)` yields `Result<Result<U, E>, E>`. Use `try_map(decode)` to put source errors and decoding errors in the same layer. For a stream of plain values, `map(decode)` already yields `Result<U, E>`.

These transformations keep errors in the stream. `try_filter_map` skips only `Ok(None)`. `try_flat_map` forwards outer errors and continues an inner stream after an inner error. The consumer decides when to stop.

```rust
use neostream::{StreamExt as _, TryStreamExt as _, from_iter};

async fn parse_samples() {
    let samples = from_iter([Ok("12"), Err("missing"), Ok("bad"), Ok("7")])
        .try_map(|s| s.parse::<u32>().map_err(|_| "invalid"));
    let all = samples.collect::<Vec<_>>().await;
    assert_eq!(all, [Ok(12), Err("missing"), Err("invalid"), Ok(7)]);
}
```

### Bound concurrency

`buffer_` drives futures in the calling task. `ordered` and `unordered` describe delivery order. The suffix `_with_budget` adds a weight threshold to the item limit.

| Input item           | Input order                        | Observed completion order            |
| -------------------- | ---------------------------------- | ------------------------------------ |
| `Future<T>`          | `buffer_ordered(n)`                | `buffer_unordered(n)`                |
| `(Future<T>, usize)` | `buffer_ordered_with_budget(n, w)` | `buffer_unordered_with_budget(n, w)` |

The first argument `n` limits occupied slots. The second argument `w` limits when the buffer can admit more work. Both must be positive. A completed output keeps its slot and weight until delivery. Each pull fills available slots, then polls new and notified futures before delivering one output. A future that wakes itself waits until the next poll.

The buffer checks its current weight **before** admitting the next item. With `buffer_ordered_with_budget(3, 8)`, weights 6 and 4 can start together. Their combined weight of 10 blocks the next item until an output is delivered. This lets even a single oversized job make progress.

Use `FutureSet` when the caller decides which jobs to add as work completes. `new` creates an empty set and `push` queues work. `len` counts running jobs and undelivered outputs. When `is_empty()` is true, the set yields `None` and can accept more work.

### When both the source and the future can fail

`try_buffer_ordered(n)` consumes `Result<Future<Result<T, E>>, E>` and yields `Result<T, E>`. Outputs of admitted futures, including their errors, follow input order. A source error bypasses the queue as soon as the buffer observes it. A full buffer waits for a free slot before polling the source again.

For example, with two slots, a read error on the second input can arrive before the first write starts. If every error must keep its input position, move the source error into the future with `jobs.map(|job| async move { (job?).await }).buffer_ordered(n)`. That choice can delay the read error until earlier writes finish.

### Consume a stream

- `next().await` borrows the stream for one `Option<T>`. On a result stream, `try_next().await` returns `Result<Option<T>, E>`. You can pull again after an error.
- `collect().await` keeps every item, including errors. `try_collect().await` stops at the first observed error and drops its partial collection and the stream it owns.
- `take(n)` requests at most `n` items. `chunks(n)` retains a partial batch across `Pending` and yields it at the end. `fuse()` makes all pulls after the first `None` return `None`.

Dropping a buffered stream drops its futures and undelivered outputs. If processing one output depends on a sibling making progress, keep polling the stream or spawn independent tasks. The executor controls cancellation of separately spawned work.

## Working with futures streams

Set `features = ["futures"]` on the `neostream` dependency to adapt streams at a library boundary. This adds only `futures-core` 0.3 with its default features disabled.

For example, a database query returns a `futures_core::Stream` and an HTTP response body expects the same trait. Use `from_futures_stream(rows).take(10).into_futures_stream()` to apply neostream's row limit between the two. Import `neostream::from_futures_stream` and `neostream::StreamExt` for this pipeline.

Both adapters forward polls and size hints without allocating, buffering or spawning tasks. They preserve the item type, including any `Result` or `Future`, and require neither `Send` nor `Unpin`. The returned stream exposes only the target `Stream` contract. Additional traits such as `FusedStream` and `Sink` do not pass through the adapter.

## Implementing a source

Implement `Stream::poll_next` with a pinned mutable receiver and a task context. Before returning `Pending`, arrange to wake the latest caller when progress becomes possible. `size_hint` bounds the number of remaining items, including buffered outputs. Consumers stop at the first `None` unless the source explicitly supports resumption.

A stream can borrow data or stay on a single thread. If a stream is not `Unpin`, use `std::pin::pin!` before calling `next` or `try_next`. Use `boxed()` to erase a sendable stream's concrete type as `BoxedStream<'a, T>` while retaining its borrows.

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
