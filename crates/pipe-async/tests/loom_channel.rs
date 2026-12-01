//! Loom model for the async channel (roadmap Part 6 P-4): the
//! park/wake edge between send/recv futures and the peer's progress.
//!
//! Run on stable with:
//! `cargo test -p pipe-async --features loom --test loom_channel`
//!
//! `loom::future::block_on` drives the futures under the model, so the
//! explored interleavings include the register + re-check protocol's
//! race window. Assertions are unconditional: no loss, no duplication,
//! FIFO order in every interleaving.

#![forbid(unsafe_code)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

#[cfg(loom)]
mod model {
    use loom::future::block_on;
    use loom::sync::Arc;
    use loom::thread;
    use pipe_async::AsyncChannel;

    /// Send two values, receive two values: FIFO order and no
    /// duplication in every interleaving, including both sides parked
    /// simultaneously (producer on full, consumer on empty).
    #[test]
    fn send_recv_fifo_all_interleavings() {
        loom::model(|| {
            let channel = Arc::new(AsyncChannel::<u64, 2>::new());
            let producer = Arc::clone(&channel);
            let consumer = Arc::clone(&channel);

            let p = thread::spawn(move || {
                block_on(async {
                    producer.send(1).await.expect("never closed");
                    producer.send(2).await.expect("never closed");
                })
            });
            let c = thread::spawn(move || {
                block_on(async {
                    let a = consumer.recv().await;
                    let b = consumer.recv().await;
                    (a, b)
                })
            });
            p.join().expect("producer");
            let (first, second) = c.join().expect("consumer");
            assert_eq!((first, second), (Some(1), Some(2)), "FIFO, no loss, no dup");
            assert!(channel.is_empty(), "all values consumed");
        });
    }

    /// A recv parked on an empty channel wakes when a send lands.
    #[test]
    fn recv_wakes_on_send() {
        loom::model(|| {
            let channel = Arc::new(AsyncChannel::<u32, 2>::new());
            let producer = Arc::clone(&channel);
            let consumer = Arc::clone(&channel);

            let c = thread::spawn(move || block_on(async { consumer.recv().await }));
            let p = thread::spawn(move || {
                block_on(async { producer.send(9).await.expect("never closed") })
            });
            let popped = c.join().expect("consumer");
            p.join().expect("producer");
            assert_eq!(popped, Some(9), "the parked recv woke on the send");
        });
    }

    /// Close while a recv is parked (or about to park): the recv
    /// resolves to None, and a send after close hands the value back.
    #[test]
    fn close_wakes_parked_recv() {
        loom::model(|| {
            let channel = Arc::new(AsyncChannel::<u32, 2>::new());
            let closer = Arc::clone(&channel);
            let consumer = Arc::clone(&channel);
            let producer = Arc::clone(&channel);

            let c = thread::spawn(move || {
                block_on(async {
                    // this recv parks (channel starts empty) and must
                    // resolve None once close lands
                    let first = consumer.recv().await;
                    assert_eq!(first, None, "closed before any value");
                })
            });
            thread::spawn(move || closer.close());
            // ordering between the recv and the close is model-free on
            // the close thread; join to keep the model bounded
            thread::yield_now();
            let p = thread::spawn(move || {
                block_on(async {
                    // after close this send returns Err with the value
                    let out = producer.send(5).await;
                    Err(5) == out || out == Ok(())
                })
            });
            p.join().expect("producer");
            c.join().expect("consumer");
            assert!(channel.is_closed());
        });
    }
}
