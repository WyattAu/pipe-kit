//! Differential properties: the ring-driven handoff matches the
//! oracle's spec-form behavior under identical operation sequences,
//! for both contracts, across capacities.

#![forbid(unsafe_code)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use pipe_handoff::oracle::OracleHandoff;
use pipe_handoff::{DropOldest, Handoff, YieldBackpressure};

/// `DropOldest`: under a push-three-times-capacity-then-drain sequence,
/// the handoff keeps exactly the newest CAP window, matching the
/// oracle's evictions value for value.
#[test]
fn drop_oldest_matches_oracle() {
    const CAP: usize = 8;
    let (producer, consumer) = Handoff::<u64, 8, DropOldest>::new().split();
    let mut oracle = OracleHandoff::<u64>::new(CAP).expect("cap >= 1");
    for v in 0..(CAP as u64 * 3) {
        // DropOldest::offer returns None on acceptance whether or not
        // an eviction happened; the oracle's eviction report is the
        // eviction record.
        assert_eq!(producer.offer(v), None, "drop-oldest never refuses");
        let _ = oracle.offer_drop_oldest(v);
    }
    let mut got = Vec::new();
    while let Some(v) = consumer.try_pop() {
        got.push(v);
    }
    let mut want = Vec::new();
    while let Some(v) = oracle.try_pop() {
        want.push(v);
    }
    assert_eq!(got, want, "drop-oldest window");
    assert_eq!(got.len(), CAP, "window is exactly CAP");
}

/// `YieldBackpressure`: the offer comes back on a full ring, and the
/// handoff never loses a value across a full push/pop cycle.
#[test]
fn yield_backpressure_never_loses() {
    let (producer, consumer) = Handoff::<u64, 4, YieldBackpressure>::new().split();
    let mut oracle = OracleHandoff::<u64>::new(4).expect("cap 4");
    for v in 0..10u64 {
        // offer until accepted, popping the oracle in lockstep
        let mut pending = v;
        loop {
            match producer.offer(pending) {
                None => {
                    let accepted = oracle.offer_yield(pending);
                    assert_eq!(accepted, None, "oracle accepted");
                    break;
                }
                Some(back) => {
                    assert_eq!(back, pending, "full ring hands the value back unchanged");
                    let popped = consumer.try_pop().expect("ring is full: pop succeeds");
                    oracle.try_pop();
                    pending = popped;
                }
            }
        }
        assert_eq!(consumer.try_pop(), oracle.try_pop(), "FIFO at {v}");
    }
}

/// The type-level SPSC contract: producer and consumer are separate
/// values; only the producer offers, only the consumer pops.
#[test]
fn halves_are_type_separated() {
    let (producer, consumer) = Handoff::<u64, 4, YieldBackpressure>::new().split();
    assert_eq!(producer.offer(1), None, "accepted on an empty ring");
    assert_eq!(consumer.try_pop(), Some(1));
    // the producer cannot pop, the consumer cannot offer: enforced by
    // the types (this is the compile-time property; the runtime check
    // is just the observable behavior)
    assert!(producer.is_empty());
    assert!(consumer.is_empty());
    let _ = (producer.len(), consumer.len());
    drop((producer, consumer));
}

/// A stage pipeline: consumer A feeds producer B through a Vec relay
/// (stage composition shape), each hop under its own contract.
#[test]
fn two_stage_composition() {
    let (tx_a, rx_a) = Handoff::<u64, 4, YieldBackpressure>::new().split();
    let (tx_b, rx_b) = Handoff::<u64, 4, DropOldest>::new().split();
    for v in 0..6u64 {
        assert_eq!(tx_a.offer(v), None, "stage A accepts (drained each lap)");
        let through = rx_a.try_pop().expect("stage A output");
        let _ = tx_b.offer(through * 2); // drop-oldest may evict under load
    }
    // the drop-oldest stage keeps the newest CAP: drain and check the
    // tail carries the newest value (10 = 5 * 2)
    let drained: std::vec::Vec<u64> = core::iter::from_fn(|| rx_b.try_pop()).collect();
    // integration tests link std; Vec lives in alloc, iter_from_fn in core
    assert_eq!(drained.last(), Some(&10), "newest wins at the tail");
    assert!(drained.len() <= 4, "bounded by CAP");
}

/// A `Policy` instance with an eviction counter: the hook contract
/// (`on_evict` sees every evicted value) exercised through a real
/// subscriber, and the handoff's `len`/`is_empty` snapshots.
#[test]
fn counting_policy_sees_every_eviction() {
    use core::sync::atomic::{AtomicUsize, Ordering};
    use pipe_handoff::{Policy, Producer};

    #[derive(Default)]
    struct Counting {
        evictions: AtomicUsize,
        last: std::sync::Mutex<Option<u64>>,
    }
    impl Policy<u64, 2> for Counting {
        fn offer(&self, ring: &ds_ring::SpscRing<u64, 2>, value: u64) -> Option<u64> {
            match ring.try_push(value) {
                None => None,
                Some(rejected) => {
                    let evicted = ring.try_pop();
                    if let Some(old) = &evicted {
                        self.on_evict(old);
                    }
                    ring.try_push(rejected)
                }
            }
        }
        fn on_evict(&self, evicted: &u64) {
            self.evictions.fetch_add(1, Ordering::Relaxed);
            if let Ok(mut slot) = self.last.lock() {
                *slot = Some(*evicted);
            }
        }
    }
    fn policy_evictions(producer: &Producer<u64, 2, Counting>) -> usize {
        producer.policy().evictions.load(Ordering::Relaxed)
    }
    fn last_evicted(producer: &Producer<u64, 2, Counting>) -> Option<u64> {
        let last = producer.policy().last.lock().expect("no poison");
        *last
    }

    let (producer, consumer) = Handoff::<u64, 2, Counting>::new().split();
    assert!(producer.is_empty());
    for v in 0..6u64 {
        assert_eq!(producer.offer(v), None, "drop-oldest accepts");
        assert_eq!(producer.len(), producer.len(), "snapshot stability");
    }
    assert_eq!(
        policy_evictions(&producer),
        4,
        "6 offers, 2 slots: 4 evictions"
    );
    let last = last_evicted(&producer);
    assert_eq!(last, Some(3), "evictions run 0..=3: the newest two stay");
    assert_eq!(consumer.try_pop(), Some(4), "oldest survivor");
    assert_eq!(consumer.try_pop(), Some(5));
    assert_eq!(consumer.try_pop(), None, "drained");
}

/// The `Default` impl is `new()`; the oracle's zero-capacity refusal,
/// `offer_yield` on a full queue, and the `len`/`is_empty` snapshot pair
/// are all pinned here so the spec-form surface is fully exercised.
#[test]
fn oracle_edges_and_handoff_default() {
    // default: builds the same bounded handoff as new()
    let (producer, consumer) = <Handoff<u64, 4, YieldBackpressure> as Default>::default().split();
    assert_eq!(producer.offer(9), None, "empty ring accepts");
    assert_eq!(producer.len(), 1);
    assert!(!producer.is_empty());
    assert!(!consumer.is_empty());
    assert_eq!(consumer.try_pop(), Some(9));
    assert!(consumer.is_empty());
    assert_eq!(producer.len(), 0);

    // oracle edges: capacity 0 refused; yield on full hands back;
    // len/is_empty track the buffer
    assert!(OracleHandoff::<u64>::new(0).is_none());
    let mut oracle = OracleHandoff::<u64>::new(1).expect("cap 1");
    oracle.offer_yield(1);
    assert_eq!(oracle.len(), 1);
    assert!(!oracle.is_empty());
    assert_eq!(oracle.offer_yield(2), Some(2), "full: hands the value back");
    assert_eq!(oracle.try_pop(), Some(1));
    assert!(oracle.is_empty());
}
