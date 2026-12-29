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

use std::future;
use std::pin::Pin;
use std::pin::pin;
use std::task::Context;
use std::task::Poll;
use std::task::ready;

use crate::Adapt;
use crate::BoxedStream;
use crate::Stream;
use crate::buffer::buffer;
use crate::from_future;

/// Operations on any [`Stream`].
pub trait StreamExt: Stream + Sized {
    /// Borrows the stream until one item or the end is available.
    ///
    /// For a stream that is not `Unpin`, use [`std::pin::pin!`] first.
    fn next(&mut self) -> impl Future<Output = Option<Self::Item>> + '_
    where
        Self: Unpin,
    {
        future::poll_fn(|cx| Pin::new(&mut *self).poll_next(cx))
    }

    /// Erases the stream type, retaining its borrows and `Send` guarantee.
    fn boxed<'a>(self) -> BoxedStream<'a, Self::Item>
    where
        Self: Send + 'a,
    {
        Box::pin(self)
    }

    /// Transforms each item synchronously.
    fn map<U>(self, mut f: impl FnMut(Self::Item) -> U) -> impl Stream<Item = U> {
        Adapt(self, Transform::<_, false>(move |item| Some(f(item))))
    }

    /// Keeps items for which the synchronous predicate returns true.
    fn filter(self, mut keep: impl FnMut(&Self::Item) -> bool) -> impl Stream<Item = Self::Item> {
        self.filter_map(move |item| keep(&item).then_some(item))
    }

    /// Transforms each item synchronously, skipping `None`.
    fn filter_map<U>(self, f: impl FnMut(Self::Item) -> Option<U>) -> impl Stream<Item = U> {
        Adapt(self, Transform::<_, true>(f))
    }

    /// Awaits one operation at a time, in input order.
    fn then<F: Future>(self, mut f: impl FnMut(Self::Item) -> F) -> impl Stream<Item = F::Output> {
        self.flat_map(move |item| from_future(f(item)))
    }

    /// Drains each inner stream before pulling another outer item.
    fn flat_map<S: Stream>(
        self,
        mut f: impl FnMut(Self::Item) -> S,
    ) -> impl Stream<Item = S::Item> {
        FlatMap::new(self, move |item| Ok(f(item)))
    }

    /// Stops after at most `count` items, without polling the source for another.
    fn take(self, count: usize) -> impl Stream<Item = Self::Item> {
        Adapt(self, Take(count))
    }

    /// Returns `None` on every pull after the first end of input.
    fn fuse(self) -> impl Stream<Item = Self::Item> {
        Adapt(Some(self), Fuse)
    }

    /// Collects consecutive items into batches, retaining a partial batch across
    /// `Pending` and yielding it at the end of the input.
    ///
    /// # Panics
    ///
    /// Panics if `size` is zero.
    fn chunks(self, size: usize) -> impl Stream<Item = Vec<Self::Item>> {
        assert!(size > 0, "chunk size must be positive");
        Adapt(
            self.fuse(),
            Chunks {
                size,
                items: Vec::new(),
            },
        )
    }

    /// Runs up to `limit` futures and delivers their outputs in input order.
    ///
    /// Each pull fills available slots, then polls all new and notified futures
    /// before delivering an item. A ready output occupies its slot until taken.
    /// The next pull refills that slot. All work runs in the consumer's task.
    ///
    /// # Panics
    ///
    /// Panics if `limit` is zero.
    fn buffered(self, limit: usize) -> impl Stream<Item = <Self::Item as Future>::Output>
    where
        Self::Item: Future,
    {
        buffer(self, limit, usize::MAX, true, |future| Ok((future, 0)))
    }

    /// Like [`buffered`](Self::buffered), delivering outputs in the order
    /// their completions are observed. The limit must be positive.
    fn buffer_unordered(self, limit: usize) -> impl Stream<Item = <Self::Item as Future>::Output>
    where
        Self::Item: Future,
    {
        buffer(self, limit, usize::MAX, false, |future| Ok((future, 0)))
    }

    /// Buffers `(future, weight)` pairs in input order. Admits work while the
    /// current weight is below `max_weight` and fewer than `limit` slots are in
    /// use. The last item may cross the weight threshold. Completed results
    /// retain both their slot and weight until delivered.
    ///
    /// # Panics
    ///
    /// Panics on a zero limit or if the sum of buffered weights overflows.
    fn buffer_by_ordered<F: Future>(
        self,
        max_weight: usize,
        limit: usize,
    ) -> impl Stream<Item = F::Output>
    where
        Self: Stream<Item = (F, usize)>,
    {
        buffer(self, limit, max_weight, true, Ok)
    }

    /// Like [`buffer_by_ordered`](Self::buffer_by_ordered), delivering
    /// completions as observed. Both limits must be positive.
    fn buffer_by_unordered<F: Future>(
        self,
        max_weight: usize,
        limit: usize,
    ) -> impl Stream<Item = F::Output>
    where
        Self: Stream<Item = (F, usize)>,
    {
        buffer(self, limit, max_weight, false, Ok)
    }

    /// Consumes all items into a collection.
    fn collect<C: Default + Extend<Self::Item>>(self) -> impl Future<Output = C> {
        async move {
            let mut stream = pin!(self);
            let mut output = C::default();
            while let Some(item) = future::poll_fn(|cx| stream.as_mut().poll_next(cx)).await {
                output.extend([item]);
            }
            output
        }
    }
}

impl<S: Stream> StreamExt for S {}

/// Operations on streams of `Result`. Transformations pass errors through as
/// items. Only consumers such as [`try_collect`](Self::try_collect) stop at one.
pub trait TryStreamExt<T, E>: Stream<Item = Result<T, E>> + Sized {
    /// Pulls one item, distinguishing an error from the end of the stream.
    fn try_next(&mut self) -> impl Future<Output = Result<Option<T>, E>> + '_
    where
        Self: Unpin,
    {
        future::poll_fn(|cx| Pin::new(&mut *self).poll_next(cx).map(Option::transpose))
    }

    /// Maps successes without calling the closure on errors.
    fn map_ok<U>(self, mut f: impl FnMut(T) -> U) -> impl Stream<Item = Result<U, E>> {
        self.map(move |item| item.map(&mut f))
    }

    /// Changes the error type without touching successes.
    fn map_err<D>(self, mut f: impl FnMut(E) -> D) -> impl Stream<Item = Result<T, D>> {
        self.map(move |item| item.map_err(&mut f))
    }

    /// Applies a synchronous fallible operation to each success.
    fn and_then<U>(self, mut f: impl FnMut(T) -> Result<U, E>) -> impl Stream<Item = Result<U, E>> {
        self.map(move |item| item.and_then(&mut f))
    }

    /// Transforms successes, skipping only `Ok(None)`.
    fn try_filter_map<U>(
        self,
        mut f: impl FnMut(T) -> Result<Option<U>, E>,
    ) -> impl Stream<Item = Result<U, E>> {
        self.filter_map(move |item| item.and_then(&mut f).transpose())
    }

    /// Expands each success into a fallible stream. An inner error does not
    /// discard the rest of that stream. Outer errors bypass the closure.
    ///
    /// ```
    /// use neostream::StreamExt;
    /// use neostream::TryStreamExt;
    /// use neostream::from_iter;
    ///
    /// # async fn example() {
    /// let values = from_iter([Ok(2), Err("bad batch"), Ok(1)])
    ///     .try_flat_map(|n| from_iter(0..n).map(Ok))
    ///     .collect::<Vec<_>>()
    ///     .await;
    /// assert_eq!(values, [Ok(0), Ok(1), Err("bad batch"), Ok(0)]);
    /// # }
    /// ```
    fn try_flat_map<U, S>(self, mut f: impl FnMut(T) -> S) -> impl Stream<Item = Result<U, E>>
    where
        S: Stream<Item = Result<U, E>>,
    {
        FlatMap::new(self, move |item: Result<T, E>| {
            item.map(&mut f).map_err(Err)
        })
    }

    /// Buffers successful futures with a positive limit. Source errors are
    /// yielded immediately, even ahead of earlier pending futures. Future
    /// outputs, including their errors, follow input order.
    fn try_buffered<U>(self, limit: usize) -> impl Stream<Item = Result<U, E>>
    where
        T: Future<Output = Result<U, E>>,
    {
        buffer(self, limit, usize::MAX, true, |item| {
            item.map(|f| (f, 0)).map_err(Err)
        })
    }

    /// Collects successes until the first error, dropping the owned stream
    /// and any partial collection before returning that error.
    fn try_collect<C: Default + Extend<T>>(self) -> impl Future<Output = Result<C, E>> {
        Adapt(Some(self), TryCollect::<C>(None))
    }
}

impl<S, T, E> TryStreamExt<T, E> for S where S: Stream<Item = Result<T, E>> {}

struct TryCollect<C>(Option<C>);

impl<S, T, E, C> Future for Adapt<Option<S>, TryCollect<C>>
where
    S: Stream<Item = Result<T, E>>,
    C: Default + Extend<T>,
{
    type Output = Result<C, E>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let (mut source, TryCollect(output)) = self.project();
        let mut input = source.as_mut().as_pin_mut().expect("collection completed");
        let values = output.get_or_insert_with(C::default);
        let result = loop {
            match ready!(input.as_mut().poll_next(cx)) {
                Some(Ok(value)) => values.extend([value]),
                Some(Err(error)) => break Err(error),
                None => break Ok(()),
            }
        };
        source.set(None);
        let output = output.take().unwrap();
        Poll::Ready(result.map(|()| output))
    }
}

struct Transform<F, const FILTER: bool>(F);

impl<S: Stream, F, U, const FILTER: bool> Stream for Adapt<S, Transform<F, FILTER>>
where
    F: FnMut(S::Item) -> Option<U>,
{
    type Item = U;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<U>> {
        let (mut source, Transform(f)) = self.project();
        while let Some(item) = ready!(source.as_mut().poll_next(cx)) {
            if let Some(output) = f(item) {
                return Poll::Ready(Some(output));
            }
        }
        Poll::Ready(None)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let (lower, upper) = self.0.size_hint();
        (if FILTER { 0 } else { lower }, upper)
    }
}

struct Take(usize);

impl<S: Stream> Stream for Adapt<S, Take> {
    type Item = S::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let (source, Take(left)) = self.project();
        if *left == 0 {
            return Poll::Ready(None);
        }
        let item = ready!(source.poll_next(cx));
        *left = if item.is_some() { *left - 1 } else { 0 };
        Poll::Ready(item)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let (lower, upper) = self.0.size_hint();
        let Take(left) = self.1;
        (lower.min(left), Some(upper.unwrap_or(left).min(left)))
    }
}

struct Fuse;

impl<S: Stream> Stream for Adapt<Option<S>, Fuse> {
    type Item = S::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let (mut source, _) = self.project();
        let Some(input) = source.as_mut().as_pin_mut() else {
            return Poll::Ready(None);
        };
        let item = ready!(input.poll_next(cx));
        if item.is_none() {
            source.set(None);
        }
        Poll::Ready(item)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.0.as_ref().map_or((0, Some(0)), Stream::size_hint)
    }
}

struct Chunks<T> {
    size: usize,
    items: Vec<T>,
}

impl<S: Stream> Stream for Adapt<S, Chunks<S::Item>> {
    type Item = Vec<S::Item>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let (mut source, batch) = self.project();
        while batch.items.len() < batch.size {
            match ready!(source.as_mut().poll_next(cx)) {
                Some(item) => batch.items.push(item),
                None => break,
            }
        }
        if batch.items.is_empty() {
            Poll::Ready(None)
        } else {
            Poll::Ready(Some(std::mem::take(&mut batch.items)))
        }
    }
}

struct FlatMap<S, F, Inner> {
    source: S,
    expand: F,
    inner: Option<Inner>,
}

impl<S: Unpin, F, Inner: Unpin> Unpin for FlatMap<S, F, Inner> {}

impl<S: Stream, F, Inner: Stream> FlatMap<S, F, Inner>
where
    F: FnMut(S::Item) -> Result<Inner, Inner::Item>,
{
    fn new(source: S, expand: F) -> Self {
        Self {
            source,
            expand,
            inner: None,
        }
    }
}

impl<S: Stream, F, Inner: Stream> Stream for FlatMap<S, F, Inner>
where
    F: FnMut(S::Item) -> Result<Inner, Inner::Item>,
{
    type Item = Inner::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        // SAFETY: source and inner are structurally pinned, with no moving
        // accessors or custom drop. Pin::set drops each inner stream in place.
        let (mut source, expand, mut slot) = unsafe {
            let this = self.get_unchecked_mut();
            (
                Pin::new_unchecked(&mut this.source),
                &mut this.expand,
                Pin::new_unchecked(&mut this.inner),
            )
        };
        loop {
            if let Some(inner) = slot.as_mut().as_pin_mut() {
                if let Some(item) = ready!(inner.poll_next(cx)) {
                    return Poll::Ready(Some(item));
                }
                slot.set(None);
            }
            let Some(item) = ready!(source.as_mut().poll_next(cx)) else {
                return Poll::Ready(None);
            };
            match expand(item) {
                Ok(inner) => slot.set(Some(inner)),
                Err(item) => return Poll::Ready(Some(item)),
            }
        }
    }
}
