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

/// Pulls one item from the iterator per poll, without collecting it.
pub fn iter<I: IntoIterator>(items: I) -> Iter<I::IntoIter> {
    Iter(items.into_iter())
}

/// A stream over an iterator, created by [`iter`].
#[must_use = "the iterator advances only when the stream is polled"]
pub struct Iter<I>(I);

impl<I> Unpin for Iter<I> {}

impl<I: Iterator> Stream for Iter<I> {
    type Item = I::Item;

    fn poll_next(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Poll::Ready(self.0.next())
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.0.size_hint()
    }
}

/// Awaits one future and yields its output exactly once.
pub fn once<F: Future>(future: F) -> impl Stream<Item = F::Output> {
    Once(Some(Cell::new(future)))
}

// A suspended future can hold mutable borrows into itself. Inspecting an
// enclosing stream (e.g. size_hint) must not freeze that state through a
// shared reference. See rust-lang/rust#137750.
struct Once<F>(Option<Cell<F>>);

// SAFETY: shared access only observes the Option discriminant. The private
// cell is accessed exclusively through a pinned mutable borrow in poll_next.
unsafe impl<F: Sync> Sync for Once<F> {}

impl<F: Future> Stream for Once<F> {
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
