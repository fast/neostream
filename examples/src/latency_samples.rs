// Copyright 2026 FastLabs Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! How do I skip unrelated metrics and keep reading after a bad sample?
//!
//! Each page contains several metrics. Skip other names, report malformed
//! latencies and missing pages, and keep the good readings that follow.
//! Calling `next` lets the consumer handle each error and ask for another item.

use neostream::StreamExt as _;
use neostream::TryStreamExt as _;
use neostream::from_iter;

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let pages = [
        Ok("requests=12\nlatency_ms=18\nlatency_ms=bad\nlatency_ms=23"),
        Err("page unavailable"),
        Ok("latency_ms=7"),
    ];

    let mut latencies = from_iter(pages)
        .try_flat_map(|page| from_iter(page.lines()).map(Ok))
        .try_filter_map(|line| {
            let (name, value) = line.split_once('=').ok_or("malformed sample")?;
            Ok((name == "latency_ms").then_some(value))
        })
        .and_then(|value| value.parse::<u64>().map_err(|_| "invalid latency"));

    while let Some(sample) = latencies.next().await {
        match sample {
            Ok(ms) => println!("{ms} ms"),
            Err(error) => println!("skipped: {error}"),
        }
    }
}
