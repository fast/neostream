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
use std::pin::pin;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;

use neostream::Stream;
use neostream::StreamExt;
use neostream::TryStreamExt;
use neostream::iter;
use neostream::once;
use neostream::poll_fn;
use neostream::stream;
use neostream::try_stream;

fn finish<F: Future>(future: F) -> F::Output {
    let Poll::Ready(output) = pin!(future).poll(&mut Context::from_waker(Waker::noop())) else {
        panic!("unexpected suspension");
    };
    output
}

#[test]
fn inner_stream_survives_a_cancelled_pull_and_both_kinds_of_error() {
    let expanded = Cell::new(0);
    let mut output = pin!(
        iter([Ok(0), Ok(1), Err("outer"), Ok(2)])
            .try_filter_map(|n| Ok((n != 0).then_some(n)))
            .try_flat_map(|n| {
                expanded.set(expanded.get() + 1);
                stream(async move |out| {
                    out.send(Ok(n)).await;
                    let mut pause = true;
                    std::future::poll_fn(|cx| {
                        if std::mem::take(&mut pause) {
                            cx.waker().wake_by_ref();
                            Poll::Pending
                        } else {
                            Poll::Ready(())
                        }
                    })
                    .await;
                    out.send(Err("inner")).await;
                    out.send(Ok(n * 10)).await;
                })
            })
            .take(5)
    );
    assert_eq!(finish(output.try_next()), Ok(Some(1)));
    assert!(
        pin!(output.next())
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    // Inspect the stream while the producer holds a borrow across its await.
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
    let mut input = pin!(iter(&data).then(|value| async move { Ok(value) }));
    let output = (&mut input).and_then(|&value| {
        calls.set(calls.get() + 1);
        if value == 2 { Err("two") } else { Ok(value) }
    });
    assert_eq!(finish(output.try_collect::<Vec<_>>()), Err("two"));
    assert_eq!(calls.get(), 2);
    assert_eq!(finish(input.try_next()), Ok(Some(&3)));
}

#[test]
fn nested_producers_suspend_at_each_yield_then_emit_one_final_error() {
    let progress = Cell::new(0);
    let input = stream(async |out| {
        out.send(1).await;
        progress.set(1);
        out.send(2).await;
    });
    let mut output = pin!(try_stream(async |out| {
        let mut input = pin!(input);
        while let Some(n) = input.next().await {
            out.send(n.to_string()).await;
        }
        Err("done")
    }));
    assert_eq!(finish(output.try_next()), Ok(Some("1".to_string())));
    assert_eq!(progress.get(), 0);
    assert_eq!(finish(output.try_next()), Ok(Some("2".to_string())));
    assert_eq!(progress.get(), 1);
    assert_eq!(finish(output.try_next()), Err("done"));
    assert_eq!(finish(output.try_next()), Ok(None));
}

#[test]
fn send_can_be_driven_by_a_nested_scheduler() {
    let mut output = pin!(stream(async |out| {
        let mut sends = iter([out.send("value")]).buffered(1);
        sends.next().await.unwrap();
    }));
    assert_eq!(finish(output.next()), Some("value"));
    assert_eq!(finish(output.next()), None);
}

#[test]
fn cancelling_a_send_preserves_the_item_before_a_terminal_error() {
    let output = try_stream(async |out| {
        {
            let mut send = pin!(out.send(7));
            std::future::poll_fn(|cx| {
                assert!(send.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
        }
        Err("cancelled")
    });
    assert_eq!(
        finish(output.collect::<Vec<_>>()),
        [Ok(7), Err("cancelled")]
    );
}

#[test]
fn boxed_stream_keeps_borrowed_items_and_pins_a_non_unpin_source() {
    fn rows<'a>(input: &'a [u8]) -> neostream::BoxedStream<'a, &'a u8> {
        once(async move { input })
            .flat_map(iter)
            .filter(|&&n| n != 0)
            .boxed()
    }
    let data = vec![0, 2, 3];
    let mut input = rows(&data);
    let mut cx = Context::from_waker(Waker::noop());
    assert_eq!(input.as_mut().poll_next(&mut cx), Poll::Ready(Some(&2)));
    assert_eq!(finish(input.collect::<Vec<&u8>>()), [&3]);
}
