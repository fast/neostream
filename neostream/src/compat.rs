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

use std::pin::Pin;
use std::task::Context;
use std::task::Poll;

use crate::Adapt;
use crate::Stream;

/// Adapts a [`futures_core::Stream`] for use with neostream.
///
/// Each poll and size hint is forwarded to the original stream.
/// Available with the `futures` feature. Use
/// [`into_futures_stream`](crate::StreamExt::into_futures_stream) to pass a stream back to the
/// futures ecosystem.
///
/// ```
/// use neostream::StreamExt as _;
/// use neostream::from_futures_stream;
///
/// fn limit_rows<S>(rows: S, limit: usize) -> impl futures_core::Stream<Item = S::Item>
/// where
///     S: futures_core::Stream,
/// {
///     from_futures_stream(rows).take(limit).into_futures_stream()
/// }
/// ```
pub fn from_futures_stream<S: futures_core::Stream>(stream: S) -> impl Stream<Item = S::Item> {
    Adapt(stream, ())
}

impl<S: futures_core::Stream> Stream for Adapt<S, ()> {
    type Item = S::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.project().0.poll_next(cx)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.0.size_hint()
    }
}

impl<S: Stream> futures_core::Stream for Adapt<S, ()> {
    type Item = S::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.project().0.poll_next(cx)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.0.size_hint()
    }
}
