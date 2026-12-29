# Changelog

## Unreleased

### New features

- Compose asynchronous streams with synchronous transformations, sequential async operations and fallible expansion. Use `boxed` to return a `BoxedStream` across type-erased boundaries.
- Drive bounded concurrent work in input or completion order, with optional weight limits, or add work dynamically with `FutureSet`.
- Produce values on demand with `stream` and `try_stream` using async closures.
