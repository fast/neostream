# Changelog

## Unreleased

### Changed

- `FutureSet` polls pushes and wakes in FIFO order and returns the first completion without polling the remaining jobs. Use `buffer_unordered` to start a full window before receiving the first output.

## v0.0.1 (2026-12-29)

### New features

- Create streams with `once(value)`, `from_iter(items)` or `from_future(job)`. Only `from_future` polls its input future.
- Transform successful items with `try_map`, `try_filter_map` and `try_flat_map`. Use `try_collect` to stop at the first observed error.
- Drive futures with `buffer_ordered` or `buffer_unordered`. Their `_with_budget` variants limit admission by weight. Use `try_buffer_ordered` to surface source errors immediately or `FutureSet` to add work dynamically.
