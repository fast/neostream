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

use std::cell::Cell;
use std::pin::Pin;
use std::task::Context;
use std::task::Poll;
use std::task::ready;

use crate::Stream;

/// Yields `item` exactly once.
///
/// If `item` is a future, the stream yields the future itself. Use
/// [`from_future`] to wait for its output.
pub fn once<T>(item: T) -> impl Stream<Item = T> + Unpin {
    from_iter(std::iter::once(item))
}

/// Pulls one item per poll from an [`IntoIterator`].
///
/// Items are yielded unchanged, including futures. Use
/// [`buffer_ordered`](crate::StreamExt::buffer_ordered) to poll them concurrently.
pub fn from_iter<I: Iterator>(
    items: impl IntoIterator<IntoIter = I>,
) -> impl Stream<Item = I::Item> + Unpin {
    FromIter(items.into_iter())
}

struct FromIter<I>(I);

impl<I> Unpin for FromIter<I> {}

impl<I: Iterator> Stream for FromIter<I> {
    type Item = I::Item;

    fn poll_next(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Poll::Ready(self.0.next())
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.0.size_hint()
    }
}

/// Polls `future` on demand and yields its output exactly once.
///
/// Dropping the stream before completion drops the pending future.
pub fn from_future<F: Future>(future: F) -> impl Stream<Item = F::Output> {
    FromFuture(Some(Cell::new(future)))
}

// A suspended future can hold mutable borrows into itself. Inspecting an
// enclosing stream (e.g. size_hint) must not freeze that state through a
// shared reference. See rust-lang/rust#137750.
struct FromFuture<F>(Option<Cell<F>>);

// SAFETY: shared access only observes the Option discriminant. The private
// cell is accessed exclusively through a pinned mutable borrow in poll_next.
unsafe impl<F: Sync> Sync for FromFuture<F> {}

impl<F: Future> Stream for FromFuture<F> {
    type Item = F::Output;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        // SAFETY: the future is structurally pinned. No operation exposes the
        // cell or moves the future. Pin::set drops it in place on completion.
        let future = unsafe {
            let Some(cell) = &mut self.as_mut().get_unchecked_mut().0 else {
                return Poll::Ready(None);
            };
            Pin::new_unchecked(cell.get_mut())
        };
        let output = ready!(future.poll(cx));
        self.set(Self(None));
        Poll::Ready(Some(output))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let remaining = usize::from(self.0.is_some());
        (remaining, Some(remaining))
    }
}

/// Builds a stream from a closure implementing [`Stream::poll_next`].
pub fn poll_fn<T>(
    poll: impl FnMut(&mut Context<'_>) -> Poll<Option<T>>,
) -> impl Stream<Item = T> + Unpin {
    PollFn(poll)
}

struct PollFn<F>(F);

impl<F> Unpin for PollFn<F> {}

impl<T, F: FnMut(&mut Context<'_>) -> Poll<Option<T>>> Stream for PollFn<F> {
    type Item = T;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<T>> {
        (self.0)(cx)
    }
}
