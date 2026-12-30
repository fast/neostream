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
use std::pin::pin;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;

use neostream::Stream as _;
use neostream::StreamExt as _;
use neostream::TryStreamExt as _;
use neostream::from_future;
use neostream::from_iter;
use neostream::once;
use neostream::poll_fn;

fn finish<F: Future>(future: F) -> F::Output {
    let Poll::Ready(output) = pin!(future).poll(&mut Context::from_waker(Waker::noop())) else {
        panic!("unexpected suspension");
    };
    output
}

#[test]
fn futures_core_stream_interoperates_without_adapters() {
    struct Source(Option<u8>);

    impl futures_core::Stream for Source {
        type Item = u8;

        fn poll_next(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<u8>> {
            Poll::Ready(self.0.take())
        }
    }

    fn check_streams(
        stream: impl futures_core::Stream<Item = u8>,
        boxed: Pin<Box<dyn futures_core::Stream<Item = u8> + Send>>,
    ) {
        assert_eq!(stream.size_hint(), (1, Some(1)));
        assert_eq!(boxed.size_hint(), (1, Some(1)));
    }

    let output = Source(Some(7)).map(Ok::<_, ()>).try_collect::<Vec<_>>();
    assert_eq!(finish(output), Ok(vec![7]));
    check_streams(once(1), once(2).boxed());
}

#[test]
fn pulling_future_items_leaves_them_unpolled() {
    let started = Cell::new(0);
    let job = || async {
        started.set(started.get() + 1);
        started.get()
    };
    let mut single = once(job());
    let mut batch = from_iter([job()]);
    let first = finish(single.next()).unwrap();
    let second = finish(batch.next()).unwrap();
    let mut output = pin!(from_future(first));

    assert_eq!(started.get(), 0);
    assert_eq!(finish(output.next()), Some(1));
    assert_eq!(finish(output.next()), None);
    assert_eq!(finish(second), 2);
}

#[test]
fn inner_stream_survives_a_cancelled_pull_and_both_kinds_of_error() {
    let expanded = Cell::new(0);
    let mut output = pin!(
        from_iter([Ok(0), Ok(1), Err("outer"), Ok(2)])
            .try_filter_map(|n| Ok((n != 0).then_some(n)))
            .try_flat_map(|n| {
                expanded.set(expanded.get() + 1);
                from_iter([Ok(n), Err("inner"), Ok(n * 10)])
                    .map(|item| async move {
                        let mut pause = item.is_err();
                        std::future::poll_fn(|cx| {
                            if std::mem::take(&mut pause) {
                                cx.waker().wake_by_ref();
                                Poll::Pending
                            } else {
                                Poll::Ready(item)
                            }
                        })
                        .await
                    })
                    .flat_map(from_future)
            })
            .take(5)
    );
    assert_eq!(finish(output.try_next()), Ok(Some(1)));
    assert!(
        pin!(output.next())
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    // Inspect the stream while the inner future holds a borrow across its await.
    assert_eq!(output.size_hint().1, Some(4));
    assert_eq!(expanded.get(), 1);
    assert_eq!(
        finish(output.collect::<Vec<_>>()),
        [Err("inner"), Ok(10), Err("outer"), Ok(2)]
    );
    assert_eq!(expanded.get(), 2);
}

#[test]
fn chunks_preserve_partial_input_and_stop_after_the_tail() {
    let mut events = [
        Poll::Ready(Some(1)),
        Poll::Pending,
        Poll::Ready(Some(2)),
        Poll::Ready(Some(3)),
        Poll::Ready(None),
    ]
    .into_iter();
    let mut chunks = poll_fn(|cx| {
        let next = events.next().expect("source polled after end");
        if next.is_pending() {
            cx.waker().wake_by_ref();
        }
        next
    })
    .chunks(2);
    assert!(
        pin!(chunks.next())
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    assert_eq!(finish(chunks.collect::<Vec<_>>()), [vec![1, 2], vec![3]]);
}

#[test]
fn borrowed_pipeline_stops_at_the_first_failure() {
    let calls = Cell::new(0);
    let data = [1, 2, 3];
    let mut input = pin!(from_iter(&data).flat_map(|value| from_future(async move { Ok(value) })));
    let output = (&mut input).try_map(|&value| {
        calls.set(calls.get() + 1);
        if value == 2 { Err("two") } else { Ok(value) }
    });
    assert_eq!(finish(output.try_collect::<Vec<_>>()), Err("two"));
    assert_eq!(calls.get(), 2);
    assert_eq!(finish(input.try_next()), Ok(Some(&3)));
}

#[test]
fn boxed_stream_keeps_borrowed_items_and_pins_a_non_unpin_source() {
    fn rows<'a>(input: &'a [u8]) -> neostream::BoxedStream<'a, &'a u8> {
        from_future(async move { input })
            .flat_map(from_iter)
            .filter(|&&n| n != 0)
            .boxed()
    }
    let data = vec![0, 2, 3];
    let mut input = rows(&data);
    let mut cx = Context::from_waker(Waker::noop());
    assert_eq!(input.as_mut().poll_next(&mut cx), Poll::Ready(Some(&2)));
    assert_eq!(finish(input.collect::<Vec<&u8>>()), [&3]);
}
