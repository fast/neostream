# Changelog

## Unreleased

## v0.2.0

### Breaking changes

- Re-export `futures_core::Stream` as `neostream::Stream` instead of defining a separate trait. Streams from the `futures` ecosystem now work directly with `StreamExt` and `TryStreamExt`, and `BoxedStream` is type-identical to `futures_core::stream::BoxStream`. Remove any duplicate `impl neostream::Stream` on types that already implement `futures_core::Stream`.
- Add `futures-core` 0.3 (with default features disabled) as the library's sole dependency.

## v0.1.0

### Notable changes

- `FutureSet` now processes pushes and wakes in FIFO order and returns on the first completion. This saves work when the consumer stops early. Some queued futures may still be waiting for their first poll. Use `buffer_ordered(n)` or `buffer_unordered(n)` to start all admitted jobs before the first output.

## v0.0.1 (2026-12-29)

### New features

- Create streams with `once(value)`, `from_iter(items)` or `from_future(job)`. Only `from_future` polls its input future.
- Transform successful items with `try_map`, `try_filter_map` and `try_flat_map`. Use `try_collect` to stop at the first observed error.
- Drive futures with `buffer_ordered` or `buffer_unordered`. Their `_with_budget` variants limit admission by weight. Use `try_buffer_ordered` to surface source errors immediately or `FutureSet` to add work dynamically.
