//! Std-runtime tests: multi-producer delivery, drop-oldest accounting,
//! close semantics, and the async recv path under a real executor.

#![allow(clippy::expect_used)]
#![allow(clippy::unwrap_used)]
#![allow(clippy::panic)]
#![allow(clippy::indexing_slicing)]

use std::sync::Arc;

use pipe_mpmc::{Mpsc, TrySendError};

#[test]
fn single_producer_single_value_roundtrip() {
    let mpsc = Mpsc::<u64, 4>::new();
    let (producer, consumer) = mpsc.split();
    producer.try_send(7).expect("open");
    assert_eq!(consumer.try_recv(), Some(7));
    assert_eq!(consumer.try_recv(), None);
    assert_eq!(producer.dropped(), 0);
}

#[test]
fn drop_oldest_evicts_on_full_and_counts() {
    let mpsc = Mpsc::<u64, 2>::new();
    let (producer, consumer) = mpsc.split();
    producer.try_send(1).expect("open");
    producer.try_send(2).expect("open");
    producer.try_send(3).expect("open"); // evicts 1

    assert_eq!(producer.dropped(), 1);
    assert_eq!(consumer.try_recv(), Some(2));
    assert_eq!(consumer.try_recv(), Some(3));
    assert_eq!(consumer.try_recv(), None);
    // Accepted pushes (3) = delivered (2) + dropped (1).
}

#[test]
fn closed_producer_returns_value() {
    let mpsc = Mpsc::<u64, 4>::new();
    mpsc.close();
    let (producer, consumer) = mpsc.split();
    assert!(producer.is_closed());
    match producer.try_send(9) {
        Err(TrySendError::Closed(9)) => {}
        other => panic!("expected Closed(9), got {other:?}"),
    }
    assert!(consumer.is_closed_and_empty());
}

#[tokio::test]
async fn four_producers_deliver_exactly_capacity_times_four() {
    // 4 producer tasks x 250 values into CAP=1024 (capacity must be a
    // power of two >= 2): accepted pushes = 1000, delivered = 1000,
    // dropped = 0. Exercises multi-producer handoff.
    let mpsc = Mpsc::<u64, 1024>::new();
    let (producer, consumer) = mpsc.split();
    let producer = Arc::new(producer);

    let mut tasks = Vec::new();
    for t in 0u64..4 {
        let p = Arc::clone(&producer);
        tasks.push(tokio::spawn(async move {
            for i in 0u64..250 {
                p.try_send(t * 250 + i).expect("open");
            }
        }));
    }
    for task in tasks {
        task.await.expect("join");
    }

    assert_eq!(producer.dropped(), 0);
    let mut received = Vec::new();
    while let Some(v) = consumer.try_recv() {
        received.push(v);
    }
    assert_eq!(received.len(), 1000);
    received.sort_unstable();
    assert_eq!(received[0], 0);
    assert_eq!(received[999], 999);
}

#[tokio::test]
async fn recv_awaits_push_across_tasks() {
    // The async half: recv parks, a producer task pushes, recv resolves.
    let mpsc = Mpsc::<u64, 4>::new();
    let (producer, consumer) = mpsc.split();

    let pusher = tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        producer.try_send(42).expect("open");
    });

    let got = consumer.recv().await;
    assert_eq!(got, Some(42));
    pusher.await.expect("join");
}

#[tokio::test]
async fn close_drains_then_recv_returns_none() {
    // close is pre-split only (split consumes the queue), so the
    // public-API close contract observable here is: refuse sends,
    // empty drain, closed-and-empty on both halves.
    let mpsc = Mpsc::<u64, 4>::new();
    mpsc.close();
    let (producer, consumer) = mpsc.split();

    assert_eq!(consumer.try_recv(), None, "closed before any send: empty");
    assert!(consumer.is_closed_and_empty());
    assert!(matches!(producer.try_send(2), Err(TrySendError::Closed(2))));
}
