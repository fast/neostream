# Changelog

## Unreleased

### New features

- Create streams with `once(value)`, `from_iter(items)` or `from_future(job)`. Only `from_future` polls its input future.
- Compose asynchronous streams with synchronous transformations, sequential async operations and fallible expansion. Use `boxed` to return a `BoxedStream` across type-erased boundaries.
- Drive bounded concurrent work in input or completion order, with optional weight limits, or add work dynamically with `FutureSet`.
