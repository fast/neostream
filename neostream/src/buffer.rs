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

use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::Weak;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU8;
use std::sync::atomic::Ordering;
use std::task::Context;
use std::task::Poll;
use std::task::Wake;
use std::task::Waker;

use crate::Adapt;
use crate::Stream;
use crate::StreamExt;

/// A refillable set of futures driven by the calling task.
///
/// A pull can yield a result before other futures have started. The number
/// of futures polled per pull is unspecified. Keep pulling to drive the
/// remaining futures. Use [`buffer_ordered`](StreamExt::buffer_ordered) or
/// [`buffer_unordered`](StreamExt::buffer_unordered) to start all admitted
/// futures before receiving the first output.
///
/// The current scheduler processes pushes and wakes in FIFO order and stops
/// at the first completion. Repeated wakes before a future's next poll share
/// one place in the queue. Outputs can arrive out of order.
///
/// An empty set returns `None` and can be used again after [`push`](Self::push).
/// Dropping the set drops all remaining futures.
#[must_use = "the set needs to be polled to drive its futures"]
pub struct FutureSet<F: Future> {
    tasks: Tasks<F, ()>,
}

impl<F: Future> Default for FutureSet<F> {
    fn default() -> Self {
        Self::new()
    }
}

impl<F: Future> FutureSet<F> {
    /// Creates an empty set.
    pub fn new() -> Self {
        Self {
            tasks: Tasks::new(),
        }
    }

    /// Queues a future without polling or spawning it.
    pub fn push(&mut self, future: F) {
        self.tasks.insert(future, ());
    }

    /// Counts queued and running futures.
    pub fn len(&self) -> usize {
        self.tasks.len()
    }

    /// Returns whether the set contains no futures.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl<F: Future> Stream for FutureSet<F> {
    type Item = F::Output;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<F::Output>> {
        let tasks = &mut self.get_mut().tasks;
        tasks.begin_poll();
        if let Some((index, output)) = tasks.next_ready() {
            tasks.free.push(index);
            return Poll::Ready(Some(output));
        }
        tasks.end_or_pending(cx)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.len(), Some(self.len()))
    }
}

// Only buffers need per-slot storage for outputs awaiting delivery.
struct Tasks<F, T> {
    slots: Vec<Slot<F, T>>,
    free: Vec<usize>,
    ready: VecDeque<Event>,
    inbox: Arc<Inbox>,
}

enum Event {
    Push(usize),
    Wake(Arc<Signal>),
}

struct Slot<F, T> {
    future: Pin<Box<Option<F>>>,
    signal: Arc<Signal>,
    state: T,
}

impl<F: Future, T> Slot<F, T> {
    fn poll(&mut self, notified: Option<Arc<Signal>>) -> Poll<F::Output> {
        let Some(future) = self.future.as_mut().as_pin_mut() else {
            return Poll::Pending;
        };
        let signal = if let Some(signal) = notified {
            if !Arc::ptr_eq(&self.signal, &signal) {
                return Poll::Pending;
            }
            // Acquire coalesced notifications only when we reach this child.
            // Any wake after the swap belongs to the next pull.
            signal.scheduled.swap(false, Ordering::AcqRel);
            signal
        } else {
            self.signal.clone()
        };
        let waker = Waker::from(signal);
        let result = future.poll(&mut Context::from_waker(&waker));
        if result.is_ready() {
            self.signal.scheduled.store(true, Ordering::Release);
            self.future.set(None);
        }
        result
    }
}

impl<F: Future, T> Tasks<F, T> {
    fn new() -> Self {
        Self {
            slots: Vec::new(),
            free: Vec::new(),
            ready: VecDeque::new(),
            inbox: Arc::default(),
        }
    }

    fn len(&self) -> usize {
        self.slots.len() - self.free.len()
    }

    fn insert(&mut self, future: F, state: T) -> usize {
        let index = match self.free.pop() {
            Some(index) => {
                let slot = &mut self.slots[index];
                slot.future.set(Some(future));
                slot.state = state;
                // A child may have left a waker in a timer or I/O driver.
                // Never reactivate that waker for the next occupant.
                if let Some(signal) = Arc::get_mut(&mut slot.signal) {
                    *signal.scheduled.get_mut() = false;
                } else {
                    slot.signal = Signal::new(index, &self.inbox);
                }
                index
            }
            None => {
                let index = self.slots.len();
                self.slots.push(Slot {
                    future: Box::pin(Some(future)),
                    signal: Signal::new(index, &self.inbox),
                    state,
                });
                index
            }
        };
        // Append earlier wakes before the push. A concurrent wake that misses
        // this snapshot will be appended after it on the next push or poll.
        if self.inbox.state.load(Ordering::Acquire) == NOTIFIED {
            self.inbox.drain_into(&mut self.ready);
        }
        self.ready.push_back(Event::Push(index));
        index
    }

    fn begin_poll(&mut self) {
        // Take one snapshot so a child that wakes itself cannot monopolize a pull.
        if self.inbox.state.load(Ordering::Acquire) != IDLE {
            self.inbox.drain_into(&mut self.ready);
        }
    }

    #[inline]
    fn next_ready(&mut self) -> Option<(usize, F::Output)> {
        while let Some(event) = self.ready.pop_front() {
            let (index, wake) = match event {
                Event::Push(index) => (index, None),
                Event::Wake(signal) => (signal.index, Some(signal)),
            };
            if let Poll::Ready(output) = self.slots[index].poll(wake) {
                return Some((index, output));
            }
        }
        None
    }

    fn end_or_pending(&self, cx: &mut Context<'_>) -> Poll<Option<F::Output>> {
        if self.len() == 0 {
            return Poll::Ready(None);
        }
        self.inbox.register(cx.waker().clone());
        Poll::Pending
    }
}

// The inbox holds either a waiting parent or queued wakes. A push must leave
// the parent registered, while a new poll retires it. Neither locks when idle.
const IDLE: u8 = 0;
const WAITING: u8 = 1;
const NOTIFIED: u8 = 2;

#[derive(Default)]
struct Inbox {
    state: AtomicU8,
    queue: Mutex<Queue>,
}

impl Inbox {
    fn drain_into(&self, ready: &mut VecDeque<Event>) {
        let previous = {
            let mut queue = self.queue.lock().unwrap();
            if ready.is_empty() {
                std::mem::swap(ready, &mut queue.ready);
            } else {
                ready.append(&mut queue.ready);
            }
            self.state.store(IDLE, Ordering::Relaxed);
            queue.parent.take()
        };
        drop(previous);
    }

    fn register(&self, waker: Waker) {
        let mut queue = self.queue.lock().unwrap();
        if queue.ready.is_empty() {
            queue.parent = Some(waker);
            self.state.store(WAITING, Ordering::Relaxed);
        } else {
            drop(queue);
            waker.wake();
        }
    }
}

#[derive(Default)]
struct Queue {
    ready: VecDeque<Event>,
    parent: Option<Waker>,
}

struct Signal {
    index: usize,
    inbox: Weak<Inbox>,
    scheduled: AtomicBool,
}

impl Signal {
    fn new(index: usize, inbox: &Arc<Inbox>) -> Arc<Self> {
        Arc::new(Self {
            index,
            inbox: Arc::downgrade(inbox),
            scheduled: AtomicBool::new(false),
        })
    }
}

impl Wake for Signal {
    fn wake(self: Arc<Self>) {
        if self.scheduled.swap(true, Ordering::AcqRel) {
            return;
        }
        let Some(inbox) = self.inbox.upgrade() else {
            return;
        };
        let parent = {
            let mut queue = inbox.queue.lock().unwrap();
            queue.ready.push_back(Event::Wake(self));
            inbox.state.store(NOTIFIED, Ordering::Release);
            queue.parent.take()
        };
        if let Some(parent) = parent {
            parent.wake();
        }
    }
}

pub(crate) fn buffer<S, F, M>(
    source: S,
    max_items: usize,
    weight_threshold: usize,
    ordered: bool,
    admit: M,
) -> impl Stream<Item = F::Output>
where
    S: Stream,
    F: Future,
    M: FnMut(S::Item) -> Result<(F, usize), F::Output>,
{
    assert!(max_items > 0, "max_items must be positive");
    assert!(weight_threshold > 0, "weight_threshold must be positive");
    Adapt(
        source.fuse(),
        Window {
            tasks: Tasks::new(),
            delivery: VecDeque::new(),
            ordered,
            weight: 0,
            max_items,
            weight_threshold,
            admit,
        },
    )
}

struct Window<F: Future, M> {
    tasks: Tasks<F, Buffered<F::Output>>,
    delivery: VecDeque<usize>,
    ordered: bool,
    weight: usize,
    max_items: usize,
    weight_threshold: usize,
    admit: M,
}

struct Buffered<T> {
    output: Option<T>,
    weight: usize,
}

impl<S, F, M> Stream for Adapt<S, Window<F, M>>
where
    S: Stream,
    F: Future,
    M: FnMut(S::Item) -> Result<(F, usize), F::Output>,
{
    type Item = F::Output;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let (mut source, window) = self.project();
        let tasks = &mut window.tasks;
        while tasks.len() < window.max_items && window.weight < window.weight_threshold {
            let item = match source.as_mut().poll_next(cx) {
                Poll::Ready(Some(item)) => item,
                Poll::Pending if tasks.len() == 0 => return Poll::Pending,
                Poll::Ready(None) | Poll::Pending => break,
            };
            let (future, weight) = match (window.admit)(item) {
                Ok(job) => job,
                Err(output) => return Poll::Ready(Some(output)),
            };
            window.weight = window
                .weight
                .checked_add(weight)
                .expect("buffer weight overflow");
            let index = tasks.insert(
                future,
                Buffered {
                    output: None,
                    weight,
                },
            );
            if window.ordered {
                window.delivery.push_back(index);
            }
        }

        // Drive the whole window even when its first child is immediately ready.
        tasks.begin_poll();
        while let Some(event) = tasks.ready.pop_front() {
            let (index, wake) = match event {
                Event::Push(index) => (index, None),
                Event::Wake(signal) => (signal.index, Some(signal)),
            };
            let slot = &mut tasks.slots[index];
            if let Poll::Ready(output) = slot.poll(wake) {
                slot.state.output = Some(output);
                if !window.ordered {
                    window.delivery.push_back(index);
                }
            }
        }

        if let Some(&index) = window.delivery.front() {
            let slot = &mut tasks.slots[index].state;
            if let Some(output) = slot.output.take() {
                window.delivery.pop_front();
                tasks.free.push(index);
                window.weight -= slot.weight;
                return Poll::Ready(Some(output));
            }
        }
        tasks.end_or_pending(cx)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let (lower, upper) = self.0.size_hint();
        let count = self.1.tasks.len();
        (
            lower.saturating_add(count),
            upper.and_then(|n| n.checked_add(count)),
        )
    }
}
