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

    /// Adapts this stream for a consumer of [`futures_core::Stream`].
    ///
    /// Each poll and size hint is forwarded to the original stream.
    /// Available with the `futures` feature. See
    /// [`from_futures_stream`](crate::from_futures_stream) for the reverse direction.
    #[cfg(feature = "futures")]
    fn into_futures_stream(self) -> impl futures_core::Stream<Item = Self::Item> {
        Adapt(self, ())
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

    /// Drains each inner stream before pulling another outer item.
    ///
    /// Use `flat_map(|x| from_future(f(x)))` to [await one future](crate::from_future) at a time.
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

    /// Polls up to `max_items` futures concurrently and yields their outputs in input order.
    ///
    /// Each pull fills available slots, then polls all new and notified futures
    /// before delivering an item. A ready output occupies its slot until taken.
    /// The next pull refills that slot. All work runs in the consumer's task.
    ///
    /// # Panics
    ///
    /// Panics if `max_items` is zero.
    fn buffer_ordered(self, max_items: usize) -> impl Stream<Item = <Self::Item as Future>::Output>
    where
        Self::Item: Future,
    {
        buffer(self, max_items, usize::MAX, true, |future| Ok((future, 0)))
    }

    /// Like [`buffer_ordered`](Self::buffer_ordered), but yields outputs in the
    /// order their completions are observed.
    ///
    /// # Panics
    ///
    /// Panics if `max_items` is zero.
    fn buffer_unordered(
        self,
        max_items: usize,
    ) -> impl Stream<Item = <Self::Item as Future>::Output>
    where
        Self::Item: Future,
    {
        buffer(self, max_items, usize::MAX, false, |future| Ok((future, 0)))
    }

    /// Buffers `(future, weight)` pairs and yields outputs in input order.
    ///
    /// Admits work while fewer than `max_items` slots are occupied and the
    /// current weight is below `weight_threshold`. The last item may cross the
    /// threshold. Completed outputs retain their slot and weight until delivered.
    ///
    /// # Panics
    ///
    /// Panics if either limit is zero or the sum of buffered weights overflows.
    fn buffer_ordered_with_budget<F: Future>(
        self,
        max_items: usize,
        weight_threshold: usize,
    ) -> impl Stream<Item = F::Output>
    where
        Self: Stream<Item = (F, usize)>,
    {
        buffer(self, max_items, weight_threshold, true, Ok)
    }

    /// Like [`buffer_ordered_with_budget`](Self::buffer_ordered_with_budget),
    /// but yields outputs in the order their completions are observed.
    ///
    /// # Panics
    ///
    /// Panics if either limit is zero or the sum of buffered weights overflows.
    fn buffer_unordered_with_budget<F: Future>(
        self,
        max_items: usize,
        weight_threshold: usize,
    ) -> impl Stream<Item = F::Output>
    where
        Self: Stream<Item = (F, usize)>,
    {
        buffer(self, max_items, weight_threshold, false, Ok)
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
    ///
    /// Source and callback errors pass through in the same `Result` layer.
    /// Use [`map_ok`](Self::map_ok) to keep a callback's result nested.
    fn try_map<U>(self, mut f: impl FnMut(T) -> Result<U, E>) -> impl Stream<Item = Result<U, E>> {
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
    /// use neostream::StreamExt as _;
    /// use neostream::TryStreamExt as _;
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

    /// Buffers up to `max_items` futures from successful input items.
    ///
    /// Outputs of admitted futures, including errors, follow input order. An
    /// error from the source bypasses the queue as soon as it is observed,
    /// even ahead of a ready output. A full buffer stops polling the source.
    /// Pulling again after an error resumes the stream.
    ///
    /// # Panics
    ///
    /// Panics if `max_items` is zero.
    fn try_buffer_ordered<U>(self, max_items: usize) -> impl Stream<Item = Result<U, E>>
    where
        T: Future<Output = Result<U, E>>,
    {
        buffer(self, max_items, usize::MAX, true, |item| {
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
