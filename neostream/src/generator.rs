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

use std::convert::Infallible;
use std::future::poll_fn;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::Mutex;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;

use crate::Adapt;
use crate::Stream;
use crate::StreamExt;
use crate::once;

/// Runs an async producer on demand, suspending at each [`Sender::send`].
pub fn stream<T>(produce: impl AsyncFnOnce(&mut Sender<T>)) -> impl Stream<Item = T> {
    try_stream(async move |out| {
        produce(out).await;
        Ok::<_, Infallible>(())
    })
    .map(|Ok(item)| item)
}

/// Runs an async producer that may return one final error.
///
/// The producer is driven by the consumer, so dropping the stream cancels
/// the producer and releases any locals held across a send or await.
///
/// ```
/// use neostream::StreamExt;
/// use neostream::try_stream;
///
/// # async fn example() {
/// let batches = try_stream(async |out| {
///     for text in ["4", "bad", "8"] {
///         out.send(text.parse::<u32>().map_err(|_| "invalid")?).await;
///     }
///     Ok(())
/// });
/// assert_eq!(batches.collect::<Vec<_>>().await, [Ok(4), Err("invalid")]);
/// # }
/// ```
pub fn try_stream<T, E>(
    produce: impl AsyncFnOnce(&mut Sender<T>) -> Result<(), E>,
) -> impl Stream<Item = Result<T, E>> {
    let slot = Arc::new(Mutex::new(None));
    let mut sender = Sender { slot: slot.clone() };
    let producer = once(async move { produce(&mut sender).await });
    Adapt(producer, Generator { slot, error: None })
}

/// The yield endpoint of one [`stream`] or [`try_stream`] producer.
pub struct Sender<T> {
    slot: Slot<T>,
}

type Slot<T> = Arc<Mutex<Option<(T, Waker)>>>;

impl<T> Sender<T> {
    /// Yields an item and suspends until the consumer requests more.
    ///
    /// Drive the future as part of the producer. Dropping it after it deposits
    /// an item does not retract that item.
    pub fn send(&mut self, item: T) -> impl Future<Output = ()> + '_ {
        let mut item = Some(item);
        poll_fn(move |cx| {
            if item.is_none() && self.slot.lock().unwrap().is_none() {
                return Poll::Ready(());
            }
            // Waker callbacks may run arbitrary code. Clone and drop outside the lock.
            let mut waker = cx.waker().clone();
            let mut slot = self.slot.lock().unwrap();
            if let Some((_, waiter)) = &mut *slot {
                std::mem::swap(waiter, &mut waker);
            } else if let Some(value) = item.take() {
                *slot = Some((value, waker));
            } else {
                return Poll::Ready(());
            }
            Poll::Pending
        })
    }
}

struct Generator<T, E> {
    slot: Slot<T>,
    error: Option<E>,
}

impl<T, E, S> Stream for Adapt<S, Generator<T, E>>
where
    S: Stream<Item = Result<(), E>>,
{
    type Item = Result<T, E>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let (producer, state) = self.project();
        let outcome = producer.poll_next(cx);
        let sent = state.slot.lock().unwrap().take();
        if let Some((value, waiter)) = sent {
            // A cancelled send can leave an item and a terminal error in the same poll.
            if let Poll::Ready(Some(Err(error))) = outcome {
                state.error = Some(error);
            }
            // A nested scheduler may poll the send with its own waker.
            if !waiter.will_wake(cx.waker()) {
                waiter.wake();
            }
            return Poll::Ready(Some(Ok(value)));
        }
        match outcome {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Some(result)) => Poll::Ready(result.err().map(Err)),
            Poll::Ready(None) => Poll::Ready(state.error.take().map(Err)),
        }
    }
}
