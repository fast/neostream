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

#![doc = include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/", env!("CARGO_PKG_README")))]
#![deny(missing_docs)]

use std::ops::DerefMut;
use std::pin::Pin;
use std::task::Context;
use std::task::Poll;

mod buffer;
pub use self::buffer::FutureSet;

mod combinators;
pub use self::combinators::StreamExt;
pub use self::combinators::TryStreamExt;

#[cfg(feature = "futures")]
mod compat;
#[cfg(feature = "futures")]
pub use self::compat::from_futures_stream;

mod sources;
pub use self::sources::from_future;
pub use self::sources::from_iter;
pub use self::sources::once;
pub use self::sources::poll_fn;

/// An asynchronous sequence driven by its consumer.
///
/// A stream may borrow data, run on a single thread, or require pinning.
/// No executor or background task is implied.
#[must_use = "a stream must be polled to produce items"]
pub trait Stream {
    /// The value delivered on a successful pull.
    type Item;

    /// Returns one item, the end of the sequence (`Ready(None)`), or `Pending`.
    ///
    /// Before returning `Pending`, arrange to wake the latest caller when
    /// progress becomes possible. Consumers must stop at the first `None`
    /// unless the implementation explicitly supports resumption.
    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>>;

    /// Bounds the number of items still to be delivered, including buffered items.
    /// An absent upper bound means it is unknown or exceeds `usize::MAX`.
    fn size_hint(&self) -> (usize, Option<usize>) {
        (0, None)
    }
}

impl<P> Stream for Pin<P>
where
    P: DerefMut + Unpin,
    P::Target: Stream,
{
    type Item = <P::Target as Stream>::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.get_mut().as_mut().poll_next(cx)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.as_ref().get_ref().size_hint()
    }
}

impl<S: Stream + Unpin + ?Sized> Stream for &mut S {
    type Item = S::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Pin::new(&mut **self.get_mut()).poll_next(cx)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (**self).size_hint()
    }
}

/// A type-erased stream that can move between threads.
pub type BoxedStream<'a, T> = Pin<Box<dyn Stream<Item = T> + Send + 'a>>;

// Only the first field is structurally pinned. An adapter can freely replace
// its bookkeeping without requiring callbacks or buffered values to be Unpin.
struct Adapt<S, A>(S, A);

impl<S: Unpin, A> Unpin for Adapt<S, A> {}

impl<S, A> Adapt<S, A> {
    fn project(self: Pin<&mut Self>) -> (Pin<&mut S>, &mut A) {
        // SAFETY: the fields are disjoint. The private wrapper never moves the
        // first field once pinned, and drops it in place even on cancellation.
        unsafe {
            let Self(source, state) = self.get_unchecked_mut();
            (Pin::new_unchecked(source), state)
        }
    }
}
