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

//! How do I apply OFFSET and LIMIT to rows when the input arrives in batches?
//!
//! A stream item is a whole batch, so `take(3)` would request three batches.
//! Skip two rows, then yield three rows as `[12]` and `[13, 14]`. Once the
//! limit is met, the stream never requests the failing third batch.

use std::pin::pin;
use std::task::Poll;
use std::task::ready;

use neostream::Stream as _;
use neostream::TryStreamExt as _;
use neostream::from_iter;
use neostream::poll_fn;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), &'static str> {
    let mut batches = pin!(from_iter([
        Ok(&[10, 11, 12][..]),
        Ok(&[13, 14, 15][..]),
        Err("third batch unavailable"),
    ]));

    let mut offset = 2;
    let mut remaining = 3;
    let mut rows = poll_fn(|cx| {
        while remaining > 0 {
            let item = ready!(batches.as_mut().poll_next(cx));
            let Some(Ok(batch)) = item else {
                return Poll::Ready(item);
            };
            let start = offset.min(batch.len());
            offset -= start;
            let count = remaining.min(batch.len() - start);
            if count > 0 {
                remaining -= count;
                return Poll::Ready(Some(Ok(&batch[start..start + count])));
            }
        }
        Poll::Ready(None)
    });

    while let Some(batch) = rows.try_next().await? {
        println!("{batch:?}");
    }
    Ok(())
}
