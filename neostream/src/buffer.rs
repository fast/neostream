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
/// A pull polls every newly inserted or notified future once before yielding
/// one completion. Completed outputs wait in FIFO order of observation.
/// An empty set returns `None` and can be used again after [`push`](Self::push).
/// Dropping the set drops its futures and unconsumed outputs.
#[must_use = "the set needs to be polled to drive its futures"]
pub struct FutureSet<F: Future> {
    slots: Vec<Slot<F>>,
    free: Vec<usize>,
    incoming: Vec<usize>,
    delivery: VecDeque<usize>,
    inbox: Arc<Inbox>,
    notified: Vec<Arc<Signal>>,
    ordered: bool,
    weight: usize,
}

// Only the separately allocated futures are pinned.
impl<F: Future> Unpin for FutureSet<F> {}

impl<F: Future> Default for FutureSet<F> {
    fn default() -> Self {
        Self::new()
    }
}

impl<F: Future> FutureSet<F> {
    /// Creates an empty set.
    pub fn new() -> Self {
        Self {
            slots: Vec::new(),
            free: Vec::new(),
            incoming: Vec::new(),
            delivery: VecDeque::new(),
            inbox: Arc::default(),
            notified: Vec::new(),
            ordered: false,
            weight: 0,
        }
    }

    /// Adds a future for the next pull without spawning it.
    pub fn push(&mut self, future: F) {
        self.insert(future, 0);
    }

    /// Counts both running futures and completed outputs awaiting delivery.
    pub fn len(&self) -> usize {
        self.slots.len() - self.free.len()
    }

    /// Returns whether there is no work or output left.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn insert(&mut self, future: F, weight: usize) {
        self.weight = self
            .weight
            .checked_add(weight)
            .expect("buffer weight overflow");
        let index = match self.free.pop() {
            Some(index) => {
                let slot = &mut self.slots[index];
                slot.future.set(Some(future));
                slot.weight = weight;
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
                    output: None,
                    signal: Signal::new(index, &self.inbox),
                    weight,
                });
                index
            }
        };
        self.incoming.push(index);
        if self.ordered {
            self.delivery.push_back(index);
        }
    }

    fn poll_one(&mut self, index: usize, notified: bool) {
        let slot = &mut self.slots[index];
        let Some(future) = slot.future.as_mut().as_pin_mut() else {
            return;
        };
        if notified {
            // Acquire coalesced notifications before the poll. A concurrent
            // wake after the swap belongs to the next turn.
            slot.signal.scheduled.swap(false, Ordering::AcqRel);
        }
        let waker = Waker::from(slot.signal.clone());
        if let Poll::Ready(output) = future.poll(&mut Context::from_waker(&waker)) {
            slot.signal.scheduled.store(true, Ordering::Release);
            slot.future.set(None);
            slot.output = Some(output);
            if !self.ordered {
                self.delivery.push_back(index);
            }
        }
    }

    fn poll_output(&mut self, cx: &mut Context<'_>) -> Poll<Option<F::Output>> {
        if self.is_empty() {
            return Poll::Ready(None);
        }

        // Take one snapshot. Children that wake themselves cannot monopolize a pull.
        self.inbox.drain_into(&mut self.notified);
        for pos in 0..self.notified.len() {
            let signal = &self.notified[pos];
            if Arc::ptr_eq(&self.slots[signal.index].signal, signal) {
                self.poll_one(signal.index, true);
            }
        }
        self.notified.clear();
        for pos in 0..self.incoming.len() {
            self.poll_one(self.incoming[pos], false);
        }
        self.incoming.clear();

        if let Some(&index) = self.delivery.front() {
            let slot = &mut self.slots[index];
            if let Some(output) = slot.output.take() {
                self.delivery.pop_front();
                self.free.push(index);
                self.weight -= slot.weight;
                return Poll::Ready(Some(output));
            }
        }
        self.inbox.register(cx.waker().clone());
        Poll::Pending
    }
}

impl<F: Future> Stream for FutureSet<F> {
    type Item = F::Output;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<F::Output>> {
        self.get_mut().poll_output(cx)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.len(), Some(self.len()))
    }
}

struct Slot<F: Future> {
    future: Pin<Box<Option<F>>>,
    output: Option<F::Output>,
    signal: Arc<Signal>,
    weight: usize,
}

#[derive(Default)]
struct Inbox {
    // No lock is needed for a stream of immediately ready futures. This flag
    // is a hint only: registration always checks for racing wakes under lock.
    active: AtomicBool,
    queue: Mutex<Queue>,
}

impl Inbox {
    fn drain_into(&self, notified: &mut Vec<Arc<Signal>>) {
        if !self.active.load(Ordering::Acquire) {
            return;
        }
        let previous = {
            let mut queue = self.queue.lock().unwrap();
            std::mem::swap(notified, &mut queue.ready);
            self.active.store(false, Ordering::Relaxed);
            queue.parent.take()
        };
        drop(previous);
    }

    fn register(&self, waker: Waker) {
        let mut queue = self.queue.lock().unwrap();
        if queue.ready.is_empty() {
            queue.parent = Some(waker);
            self.active.store(true, Ordering::Relaxed);
        } else {
            drop(queue);
            waker.wake();
        }
    }
}

#[derive(Default)]
struct Queue {
    ready: Vec<Arc<Signal>>,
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
            queue.ready.push(self);
            inbox.active.store(true, Ordering::Release);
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
    let mut tasks = FutureSet::new();
    tasks.ordered = ordered;
    Adapt(
        source.fuse(),
        Window {
            tasks,
            max_items,
            weight_threshold,
            admit,
        },
    )
}

struct Window<F: Future, M> {
    tasks: FutureSet<F>,
    max_items: usize,
    weight_threshold: usize,
    admit: M,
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
        while tasks.len() < window.max_items && tasks.weight < window.weight_threshold {
            match source.as_mut().poll_next(cx) {
                Poll::Ready(Some(item)) => match (window.admit)(item) {
                    Ok((future, weight)) => tasks.insert(future, weight),
                    Err(output) => return Poll::Ready(Some(output)),
                },
                Poll::Pending if tasks.is_empty() => return Poll::Pending,
                Poll::Ready(None) | Poll::Pending => break,
            }
        }
        tasks.poll_output(cx)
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
