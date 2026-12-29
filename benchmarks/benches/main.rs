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

use std::hint::black_box;
use std::num::NonZeroUsize;
use std::time::Duration;
use std::time::Instant;

use clap::Parser;
use neostream::Stream;
use neostream::StreamExt as _;
use neostream::iter;
use neostream::stream;
use tokio::runtime::Builder;
use tokio::task;

const BLOCKS: usize = 64;

#[derive(Parser)]
struct Options {
    // Cargo appends --bench for custom harnesses.
    #[arg(long, hide = true)]
    bench: bool,

    /// Exercise both pipelines once without measuring time.
    #[arg(long)]
    test: bool,

    /// Number of complete streams per sample.
    #[arg(long, default_value = "100000")]
    rounds: NonZeroUsize,

    /// Number of samples per pipeline.
    #[arg(long, default_value = "5")]
    repeat: NonZeroUsize,

    /// Print individual samples in execution order.
    #[arg(long)]
    raw: bool,
}

fn reads() -> impl Stream<Item = usize> + Unpin {
    iter(0..black_box(BLOCKS))
        .map(|id| async move {
            if id % 4 == 1 {
                task::yield_now().await;
            }
            id
        })
        .buffered(8)
}

fn project(id: usize) -> Option<usize> {
    (id % 3 != 0).then_some(id * 2)
}

async fn combinators() -> Vec<usize> {
    reads().filter_map(project).collect().await
}

async fn generator() -> Vec<usize> {
    stream(async |out| {
        let mut input = reads();
        while let Some(id) = input.next().await {
            if let Some(value) = project(id) {
                out.send(value).await;
            }
        }
    })
    .collect()
    .await
}

fn main() {
    let options = Options::parse();
    let runtime = Builder::new_current_thread().build().unwrap();
    let expected: Vec<_> = (0..BLOCKS).filter_map(project).collect();
    let pipelines: [(&str, &dyn Fn() -> Vec<usize>); 2] = [
        ("combinators", &|| runtime.block_on(combinators())),
        ("generator", &|| runtime.block_on(generator())),
    ];
    for (_, run) in pipelines {
        assert_eq!(run(), expected);
    }
    if options.test {
        return;
    }

    let mut samples = [Vec::new(), Vec::new()];
    for pass in 0..options.repeat.get() {
        for step in 0..pipelines.len() {
            let index = (pass + step) % pipelines.len();
            let start = Instant::now();
            let run = pipelines[index].1;
            for _ in 0..options.rounds.get() {
                assert_eq!(black_box(run()), expected);
            }
            samples[index].push(start.elapsed());
        }
    }
    println!("ordered reads, {} streams per sample", options.rounds);
    for ((name, _), mut times) in pipelines.into_iter().zip(samples) {
        let ms = |t: &Duration| t.as_millis();
        if options.raw {
            println!("{name}: {:?} ms", times.iter().map(ms).collect::<Vec<_>>());
        }
        times.sort_unstable();
        let median = (times[(times.len() - 1) / 2] + times[times.len() / 2]) / 2;
        println!(
            "{name}: {} ms ({}..{} ms)",
            ms(&median),
            ms(&times[0]),
            ms(times.last().unwrap())
        );
    }
}
