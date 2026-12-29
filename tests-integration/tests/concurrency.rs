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
use std::cell::RefCell;
use std::future::poll_fn;
use std::future::ready;
use std::pin::Pin;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::task::Context;
use std::task::Poll;
use std::task::Wake;
use std::task::Waker;

use neostream::FutureSet;
use neostream::Stream;
use neostream::StreamExt as _;
use neostream::TryStreamExt as _;
use neostream::from_iter;

fn pull<S: Stream + Unpin>(stream: &mut S) -> Poll<Option<S::Item>> {
    Pin::new(stream).poll_next(&mut Context::from_waker(Waker::noop()))
}

#[test]
fn every_slot_starts_before_first_delivery_and_ready_outputs_stay_bounded() {
    fn check(mut output: impl Stream<Item = usize> + Unpin, started: &Cell<usize>) {
        for delivered in 1..=100 {
            assert_eq!(pull(&mut output), Poll::Ready(Some(delivered - 1)));
            assert_eq!(started.get(), (delivered + 3).min(100));
            let left = 100 - delivered;
            assert_eq!(output.size_hint(), (left, Some(left)));
        }
        assert_eq!(pull(&mut output), Poll::Ready(None));
    }

    let started = &Cell::new(0);
    let jobs = || {
        from_iter((0..100).map(|id| async move {
            started.set(started.get() + 1);
            id
        }))
    };
    check(jobs().buffer_ordered(4), started);
    started.set(0);
    check(jobs().buffer_unordered(4), started);
}

#[test]
fn first_ready_item_does_not_delay_starting_pending_work() {
    let started = Cell::new(0);
    let jobs = || {
        from_iter([true, false]).map(|done| {
            let started = &started;
            poll_fn(move |_| {
                started.set(started.get() + 1);
                if done {
                    Poll::Ready(Ok::<_, ()>(1))
                } else {
                    Poll::Pending
                }
            })
        })
    };
    let mut results = jobs().map(Ok).try_buffer_ordered(2);
    assert_eq!(pull(&mut results), Poll::Ready(Some(Ok(1))));
    assert_eq!(started.get(), 2);
}

#[test]
fn ordered_output_keeps_its_weight_while_the_head_is_pending() {
    let head = Cell::new(None);
    let admitted = Cell::new(0);
    let mut output = from_iter([2, 2, 10, 1])
        .map(|weight| {
            let id = admitted.replace(admitted.get() + 1);
            let head = &head;
            let mut waiting = id == 0;
            (
                poll_fn(move |cx| {
                    if std::mem::take(&mut waiting) {
                        head.set(Some(cx.waker().clone()));
                        Poll::Pending
                    } else {
                        Poll::Ready(id)
                    }
                }),
                weight,
            )
        })
        .buffer_ordered_with_budget(4, 3);
    assert_eq!(pull(&mut output), Poll::Pending);
    assert_eq!(pull(&mut output), Poll::Pending);
    assert_eq!(admitted.get(), 2);
    head.take().unwrap().wake();
    assert_eq!(pull(&mut output), Poll::Ready(Some(0)));
    assert_eq!(admitted.get(), 2);
    assert_eq!(pull(&mut output), Poll::Ready(Some(1)));
    assert_eq!(admitted.get(), 3);
    assert_eq!(pull(&mut output), Poll::Ready(Some(2)));
    assert_eq!(admitted.get(), 3);
    assert_eq!(pull(&mut output), Poll::Ready(Some(3)));
    assert_eq!(pull(&mut output), Poll::Ready(None));
}

#[derive(Default)]
struct Counter(AtomicUsize);

impl Wake for Counter {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

#[test]
fn a_set_polls_pushes_and_wakes_in_fifo_order_until_one_job_completes() {
    let polls = &RefCell::new(Vec::new());
    let job = |id, mut yields| {
        poll_fn(move |cx| {
            polls.borrow_mut().push(id);
            if yields > 0 {
                yields -= 1;
                cx.waker().wake_by_ref();
                Poll::Pending
            } else {
                Poll::Ready(id)
            }
        })
    };
    let mut set = FutureSet::new();
    set.push(job(0, 2));
    set.push(job(1, 1));
    set.push(job(2, 1));
    set.push(job(3, 0));
    set.push(job(4, 0));

    assert_eq!(pull(&mut set), Poll::Ready(Some(3)));
    assert_eq!(polls.take(), [0, 1, 2, 3]);
    assert_eq!(set.len(), 4);

    // Job 4 precedes the first three wakes. Job 5 precedes job 0's second wake.
    set.push(job(5, 0));
    assert_eq!(pull(&mut set), Poll::Ready(Some(4)));
    assert_eq!(polls.take(), [4]);

    assert_eq!(pull(&mut set), Poll::Ready(Some(1)));
    assert_eq!(polls.take(), [0, 1]);

    for id in [2, 5, 0] {
        assert_eq!(pull(&mut set), Poll::Ready(Some(id)));
        assert_eq!(polls.take(), [id]);
    }
    assert_eq!(pull(&mut set), Poll::Ready(None));
}

#[test]
fn a_refilled_set_ignores_retired_wakers_and_wakes_the_current_consumer() {
    let polls = &Cell::new(0);
    let waiter = &RefCell::new(None);
    let job = |id, mut waiting| {
        poll_fn(move |cx| {
            polls.set(polls.get() + 1);
            if std::mem::take(&mut waiting) {
                *waiter.borrow_mut() = Some(cx.waker().clone());
                Poll::Pending
            } else {
                Poll::Ready(id)
            }
        })
    };
    let mut set = FutureSet::new();
    set.push(job(7, true));
    assert_eq!(pull(&mut set), Poll::Pending);
    let retired = waiter.take().unwrap();
    retired.wake_by_ref();
    assert_eq!(pull(&mut set), Poll::Ready(Some(7)));
    assert_eq!(pull(&mut set), Poll::Ready(None));

    set.push(job(8, true));
    assert_eq!(pull(&mut set), Poll::Pending);
    let parent = Arc::new(Counter::default());
    let waker = Waker::from(parent.clone());
    let mut cx = Context::from_waker(&waker);
    retired.wake();
    assert_eq!(Pin::new(&mut set).poll_next(&mut cx), Poll::Pending);
    assert_eq!(polls.get(), 3);
    let current = waiter.take().unwrap();
    // Pushing while the consumer is waiting must leave its waker registered.
    set.push(job(9, false));
    std::thread::spawn(move || {
        current.wake_by_ref();
        current.wake();
    })
    .join()
    .unwrap();
    assert_eq!(parent.0.load(Ordering::Relaxed), 1);
    assert_eq!(Pin::new(&mut set).poll_next(&mut cx), Poll::Ready(Some(9)));
    assert_eq!(Pin::new(&mut set).poll_next(&mut cx), Poll::Ready(Some(8)));
    assert!(set.is_empty());
}

#[test]
fn an_unordered_window_drains_siblings_without_spinning_on_self_wakes() {
    let polls = Cell::new(0);
    let mut output = from_iter([false, true])
        .map(|immediate| {
            let polls = &polls;
            (
                poll_fn(move |cx| {
                    if immediate {
                        Poll::Ready(1)
                    } else {
                        polls.set(polls.get() + 1);
                        cx.waker().wake_by_ref();
                        Poll::Pending
                    }
                }),
                0,
            )
        })
        .buffer_unordered_with_budget(2, 1);
    let parent = Arc::new(Counter::default());
    let waker = Waker::from(parent.clone());
    let mut cx = Context::from_waker(&waker);
    assert_eq!(
        Pin::new(&mut output).poll_next(&mut cx),
        Poll::Ready(Some(1))
    );
    assert_eq!(polls.get(), 1);
    let before = parent.0.load(Ordering::Relaxed);
    assert_eq!(Pin::new(&mut output).poll_next(&mut cx), Poll::Pending);
    assert_eq!(polls.get(), 2);
    assert!(parent.0.load(Ordering::Relaxed) > before);
}

#[test]
fn source_errors_bypass_ordered_work_and_collect_cancels_it() {
    let marker = Arc::new(());
    let pending = {
        let owned = marker.clone();
        async move {
            std::future::pending::<()>().await;
            Ok(owned)
        }
    };
    let mut events = [
        Poll::Ready(Some(Ok(pending))),
        Poll::Pending,
        Poll::Ready(Some(Err("input"))),
    ]
    .into_iter();
    let input = neostream::poll_fn(|cx| {
        let event = events.next().unwrap();
        if event.is_pending() {
            cx.waker().wake_by_ref();
        }
        event
    });
    let mut collect = pin!(input.try_buffer_ordered(2).try_collect::<Vec<_>>());
    let mut cx = Context::from_waker(Waker::noop());
    assert_eq!(collect.as_mut().poll(&mut cx), Poll::Pending);
    assert_eq!(collect.as_mut().poll(&mut cx), Poll::Ready(Err("input")));
    assert_eq!(Arc::strong_count(&marker), 1);

    let mut output =
        from_iter([Ok(ready(Ok(1))), Err("input"), Ok(ready(Err("child")))]).try_buffer_ordered(2);
    assert_eq!(pull(&mut output), Poll::Ready(Some(Err("input"))));
    assert_eq!(pull(&mut output), Poll::Ready(Some(Ok(1))));
    assert_eq!(pull(&mut output), Poll::Ready(Some(Err("child"))));
    assert_eq!(pull(&mut output), Poll::Ready(None));
}

#[test]
fn borrowed_reads_can_run_on_a_worker() {
    async fn read(data: &[u8], offsets: &[usize]) -> Result<Vec<u8>, &'static str> {
        let reads = offsets.iter().map(|&offset| {
            let read = async move { data.get(offset).copied().ok_or("invalid offset") };
            (read, 1)
        });
        from_iter(reads)
            .buffer_ordered_with_budget(3, 2)
            .try_collect()
            .await
    }

    let data = vec![10, 20, 30];
    let offsets = vec![2, 1, 0, 2];
    let request = read(&data, &offsets);
    std::thread::scope(|scope| {
        let reply =
            scope.spawn(move || pin!(request).poll(&mut Context::from_waker(Waker::noop())));
        assert_eq!(reply.join().unwrap(), Poll::Ready(Ok(vec![30, 20, 10, 30])));
    });
}
