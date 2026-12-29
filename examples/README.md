# neostream Examples

Run any example from the workspace root using its file name without the `.rs` extension.

```shell
cargo run -p examples --example <name>
```

## Scenarios

- **How do I skip unrelated metrics and keep reading after a bad sample?** Expand each page into lines, filter by metric name and handle each parse error with `next`. See [`latency_samples.rs`](src/latency_samples.rs).
- **How do I apply OFFSET and LIMIT to rows when the input arrives in batches?** Use `poll_fn` to count rows across batches and stop polling the input as soon as the limit is met. See [`row_limit.rs`](src/row_limit.rs).
- **How do I read files concurrently and print line counts in argument order?** Use `buffer_ordered(4)` to overlap reads and deliver results in input order. See [`ordered_reads.rs`](src/ordered_reads.rs).
- **How do I limit prefetch by both the number and size of blocks?** Give each read a weight and watch when `buffer_ordered_with_budget` admits the next block. See [`prefetch.rs`](src/prefetch.rs).

The file reader defaults to `README.md` and `Cargo.toml`. To try your own paths, pass them after `--`.

```shell
cargo run -p examples --example ordered_reads -- Cargo.toml README.md
```
