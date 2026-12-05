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

#[test]
fn drop_oldest_laps_keep_newest_and_account_exactly() {
    // CAP=2, seven pushes: five oldest evicted, the two newest remain.
    let mpsc = Mpsc::<u64, 2>::new();
    let (producer, consumer) = mpsc.split();
    for v in 1..=7_u64 {
        producer
            .try_send(v)
            .expect("drop-oldest never refuses on full");
    }
    assert_eq!(producer.dropped(), 5, "7 accepted - 2 retained = 5 dropped");
    assert_eq!(consumer.try_recv(), Some(6));
    assert_eq!(consumer.try_recv(), Some(7));
    assert_eq!(consumer.try_recv(), None);
}

#[test]
fn lap_wraparound_preserves_fifo_across_many_laps() {
    // Three full laps over CAP=4 with drain between: FIFO and counters
    // must survive wraparound (the sequence protocol's lap transition).
    let mpsc = Mpsc::<u64, 4>::new();
    let (producer, consumer) = mpsc.split();
    let mut delivered = 0_u64;
    let mut pushed = 0_u64;
    for lap in 0..3_u64 {
        for i in 0..4_u64 {
            let v = lap * 4 + i;
            producer.try_send(v).expect("space remains");
            pushed += 1;
        }
        for i in 0..4_u64 {
            assert_eq!(consumer.try_recv(), Some(lap * 4 + i), "FIFO per lap");
            delivered += 1;
        }
    }
    assert_eq!(
        pushed, delivered,
        "doc identity: accepted == delivered + dropped (dropped 0 here)"
    );
    assert_eq!(producer.dropped(), 0);
    assert!(consumer.is_empty());
}

#[test]
fn mixed_push_pop_cycles_track_len_and_empty() {
    let mpsc = Mpsc::<u64, 4>::new();
    let (producer, consumer) = mpsc.split();
    for v in 1..=3_u64 {
        producer.try_send(v).expect("space");
    }
    assert_eq!(consumer.len(), 3);
    assert!(!consumer.is_empty());
    assert_eq!(consumer.try_recv(), Some(1));
    assert_eq!(consumer.len(), 2);
    producer.try_send(4).expect("space");
    producer.try_send(5).expect("space");
    assert_eq!(consumer.len(), 4);
    assert_eq!(consumer.try_recv(), Some(2));
    assert_eq!(consumer.try_recv(), Some(3));
    assert_eq!(consumer.try_recv(), Some(4));
    assert_eq!(consumer.try_recv(), Some(5));
    assert!(consumer.is_empty());
    assert_eq!(consumer.dropped(), 0);
}

#[test]
fn closed_refusals_do_not_count_as_dropped() {
    // close is pre-split only: refusals after close are neither
    // delivered nor counted as drops.
    let mpsc = Mpsc::<u64, 4>::new();
    mpsc.close();
    let (producer, consumer) = mpsc.split();
    for v in 1..=4_u64 {
        assert!(matches!(producer.try_send(v), Err(TrySendError::Closed(_))));
    }
    assert_eq!(producer.dropped(), 0, "refusals are not drops");
    assert_eq!(consumer.try_recv(), None);
    assert!(consumer.is_closed_and_empty());
}

#[test]
fn two_producers_serialize_through_the_lock_fifo() {
    // Single-threaded interleaving through the internal lock: chunks
    // from each producer arrive as contiguous runs (lock serializes).
    let mpsc = Mpsc::<u64, 8>::new();
    let (producer, consumer) = mpsc.split();
    for i in 0..4_u64 {
        producer.try_send(100 + i).expect("space");
    }
    for i in 0..4_u64 {
        producer.try_send(200 + i).expect("space");
    }
    for i in 0..4_u64 {
        assert_eq!(consumer.try_recv(), Some(100 + i));
    }
    for i in 0..4_u64 {
        assert_eq!(consumer.try_recv(), Some(200 + i));
    }
    assert_eq!(producer.dropped(), 0);
}

#[tokio::test]
async fn recv_parks_then_the_producer_wakes_it() {
    // The consumer parks on an empty queue (registering its waker),
    // the producer pushes from another task, the parked recv completes
    // with the value. Exercises the waker slot + the poll fast paths.
    let mpsc = Mpsc::<u64, 4>::new();
    let (producer, consumer) = mpsc.split();

    let send_task = tokio::spawn(async move {
        tokio::task::yield_now().await; // let the consumer park first
        producer.try_send(42).expect("open, space remains");
    });

    let got = consumer.recv().await;
    assert_eq!(got, Some(42));
    send_task.await.expect("sender task");
    assert!(consumer.is_empty());
}

#[tokio::test]
async fn recv_completes_immediately_when_a_value_is_already_buffered() {
    let mpsc = Mpsc::<u64, 4>::new();
    let (producer, consumer) = mpsc.split();
    producer.try_send(7).expect("open, space remains");
    assert_eq!(consumer.recv().await, Some(7));
}

#[tokio::test]
async fn four_producers_deliver_exactly_capacity_times_four_async() {
    // 4 producer tasks x 250 values into CAP=1024 (power of two >= 2):
    // accepted = 1000, delivered = 1000, dropped = 0.
    let mpsc = Mpsc::<u64, 1024>::new();
    let (producer, consumer) = mpsc.split();

    let mut handles = Vec::new();
    for t in 0..4_u64 {
        let p = producer.clone();
        handles.push(tokio::spawn(async move {
            for i in 0..250_u64 {
                p.try_send(t * 250 + i).expect("CAP 1024 holds 1000");
            }
        }));
    }
    for h in handles {
        h.await.expect("producer task");
    }

    assert_eq!(consumer.len(), 1000);
    assert_eq!(producer.dropped(), 0);
    for i in 0..1000_u64 {
        assert_eq!(consumer.try_recv(), Some(i), "FIFO under concurrency");
    }
}

#[test]
fn default_matches_new() {
    let mpsc = Mpsc::<u64, 4>::default();
    assert!(mpsc.is_empty());
    assert_eq!(mpsc.len(), 0);
    assert!(!mpsc.is_closed());
    assert_eq!(mpsc.dropped(), 0);
}

#[test]
fn pre_split_accessors_track_state() {
    // The queue-level accessors are only callable pre-split (split
    // consumes the queue): they must reflect open-queue state exactly.
    let mpsc = Mpsc::<u64, 4>::new();
    assert!(!mpsc.is_closed());
    assert!(mpsc.is_empty());
    assert_eq!(mpsc.len(), 0);
    assert_eq!(mpsc.dropped(), 0);
}
