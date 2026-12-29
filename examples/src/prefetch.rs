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

//! How do I limit prefetch by both the number and size of blocks?
//!
//! Simulate block reads with an 8 MiB threshold and three slots. A and B
//! start together because A alone is below the threshold. Their combined
//! 10 MiB keeps C waiting until A is delivered. Then B, C and D occupy all
//! three slots, so E waits for B even though the total is only 6 MiB.

use neostream::StreamExt as _;
use neostream::from_iter;
use tokio::task;

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let blocks = [("A", 6), ("B", 4), ("C", 1), ("D", 1), ("E", 1)];
    let requests = from_iter(blocks).map(|(id, mib)| {
        let read = async move {
            println!("start {id} ({mib} MiB)");
            task::yield_now().await;
            id
        };
        (read, mib)
    });

    let mut reads = requests.buffer_ordered_with_budget(3, 8);
    while let Some(id) = reads.next().await {
        println!("deliver {id}");
    }
}
