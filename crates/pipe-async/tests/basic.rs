//! Deterministic and threaded behavior: immediate-poll paths, close
//! semantics, cross-thread ordering, and the oracle differential.

#![forbid(unsafe_code)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use pipe_async::AsyncChannel;
use std::future::Future;
use std::pin::pin;
use std::task::{Context, Poll, Waker};

/// Drive a future to completion on this thread with a no-op waker and
/// a yield loop: a deterministic single-thread executor probe.
fn busy_block_on<F: Future>(fut: F) -> F::Output {
    let mut fut = pin!(fut);
    let waker = &Waker::noop();
    let mut cx = Context::from_waker(waker);
    loop {
        match fut.as_mut().poll(&mut cx) {
            Poll::Ready(v) => return v,
            Poll::Pending => std::thread::yield_now(),
        }
    }
}

/// Under capacity, send and recv resolve immediately (no parking).
#[test]
fn send_recv_under_capacity_resolve_immediately() {
    let channel = AsyncChannel::<u64, 4>::new();
    let send = pin!(channel.send(7));
    let waker = &Waker::noop();
    let mut cx = Context::from_waker(waker);
    // one poll: the value is stored on the first attempt
    assert!(matches!(send.poll(&mut cx), Poll::Ready(Ok(()))));
    assert_eq!(channel.len(), 1);
    let recv = pin!(channel.recv());
    assert!(matches!(recv.poll(&mut cx), Poll::Ready(Some(7))));
    assert!(channel.is_empty());
}

/// Close: send fails with the value back; recv drains then None.
#[test]
fn close_semantics() {
    let channel = AsyncChannel::<u64, 4>::new();
    busy_block_on(async {
        channel.send(1).await.expect("accepted");
        channel.send(2).await.expect("accepted");
    });
    channel.close();
    assert!(channel.is_closed());
    // the ring drains first: recv yields the buffered values, then None
    busy_block_on(async {
        assert_eq!(channel.recv().await, Some(1));
        assert_eq!(channel.recv().await, Some(2));
        assert_eq!(channel.recv().await, None, "closed and drained");
    });
    // send after close: Err hands the value back
    let err = busy_block_on(channel.send(9));
    assert_eq!(err, Err(9), "closed channel refuses the value");
}

/// Cross-thread: one producer, one consumer, 100k values through a
/// CAP-4 channel, in order (the real parking path runs here).
#[test]
fn cross_thread_send_recv_in_order() {
    let channel = std::sync::Arc::new(AsyncChannel::<u64, 4>::new());
    let producer = std::sync::Arc::clone(&channel);
    let consumer = std::sync::Arc::clone(&channel);
    std::thread::scope(|s| {
        s.spawn(move || {
            busy_block_on(async {
                for v in 0..100_000u64 {
                    producer.send(v).await.expect("never closed");
                }
            });
        });
        s.spawn(move || {
            busy_block_on(async {
                for v in 0..100_000u64 {
                    let got = consumer.recv().await.expect("never closed");
                    assert_eq!(got, v, "FIFO order at {v}");
                }
            });
        });
    });
    assert!(channel.is_empty());
}

/// Spec-form oracle: a plain Vec bounded FIFO. The async channel under
/// a single-threaded interleave must match it value for value.
#[test]
fn matches_fifo_oracle() {
    let channel = AsyncChannel::<u64, 4>::new();
    let mut oracle = Vec::new();
    // interleave: offer until the ring rejects (channel full: the send
    // future parks - drive the consumer to make room), then pop one.
    // Under a single thread the parked send spins via yield; keep the
    // sequence deterministic by popping between offers.
    // push/pop balanced: the backlog stays at 1, so a single-threaded
    // busy executor makes progress (an unbalanced sequence would park
    // the producer forever on one thread - that shape belongs to the
    // cross-thread and loom tests)
    busy_block_on(async {
        for v in 0..12u64 {
            channel.send(v).await.expect("room (balanced)");
            oracle.push(v);
            let popped = channel.recv().await.expect("never closed");
            assert_eq!(Some(popped), oracle.first().copied(), "FIFO vs oracle");
            oracle.remove(0);
        }
    });
    // the post-loop drain: push a burst, then drain in order (still
    // within CAP, so no parking on this thread)
    busy_block_on(async {
        for v in 20..24u64 {
            channel.send(v).await.expect("within CAP");
        }
        for v in 20..24u64 {
            assert_eq!(channel.recv().await, Some(v), "drain order");
        }
        // `recv` resolves None only after close: the documented
        // precondition (a test that hangs here forgot to close)
        channel.close();
        assert_eq!(channel.recv().await, None);
    });
}
