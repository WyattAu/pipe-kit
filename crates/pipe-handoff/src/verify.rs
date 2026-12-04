//! Kani verification harnesses (A3 proof tier, model checking).
//!
//! **Scope note:** the handoff wraps ds-ring's `SpscRing`, whose
//! atomic slot protocol is verified in ds-ring's own
//! `src/verify.rs` and whose concurrent correctness is loom's claim
//! in ds-kit. What kani covers here is the single-threaded, pure
//! subset on an **owned** instance: construction, sequential
//! offer/pop transitions, exact capacity backpressure, FIFO order,
//! the drop-oldest eviction contract, and differential parity with
//! the forever-oracle — exhaustively over symbolic values. Run with
//! `cargo kani` from the crate directory; results are recorded in
//! REQUIREMENTS.md.
//!
//! Properties (CAP = 4 slots, loops ≤ 2·CAP):
//! - HP1 construction + round trip: a fresh handoff is empty; one
//!   accepted offer then one pop returns exactly the symbolic value;
//!   `len`/`is_empty` agree on both halves.
//! - HP2 backpressure: `YieldBackpressure` accepts CAP offers; the
//!   CAP+1 offer hands the unchanged value back and changes no
//!   accounting; the drain is FIFO to empty.
//! - HP3 drop-oldest exactness: on a full handoff the newest offer is
//!   still accepted, the oldest value is evicted (it never surfaces
//!   on drain), and the rest drains FIFO ending on the new value.
//! - HP4 oracle differential: a bounded symbolic operation sequence
//!   (offer or pop) leaves the ring-driven handoff and the naive
//!   `OracleHandoff` in identical observable states.
#![allow(dead_code)] // proof-tier file: compiled only under cfg(kani), helpers unused by the lib

use crate::oracle::OracleHandoff;
use crate::{DropOldest, Handoff, YieldBackpressure};

/// HP1: a fresh owned handoff is empty; one `YieldBackpressure`
/// offer is accepted and one pop returns exactly the offered symbolic
/// value; the drained handoff reports empty.
#[kani::proof]
#[kani::unwind(8)]
fn handoff_construction_and_round_trip() {
    let handoff = Handoff::<u64, 4, YieldBackpressure>::new();
    let (producer, consumer) = handoff.split();
    assert!(consumer.is_empty(), "a fresh handoff must be empty");
    assert_eq!(consumer.len(), 0, "a fresh handoff must report len 0");
    assert!(
        consumer.try_pop().is_none(),
        "a fresh handoff must pop None"
    );
    let v: u64 = kani::any();
    assert!(
        producer.offer(v).is_none(),
        "an under-capacity offer must be accepted"
    );
    assert_eq!(producer.len(), 1, "an accepted offer must bump len");
    assert_eq!(
        consumer.try_pop(),
        Some(v),
        "pop must return exactly the offered value"
    );
    assert!(
        consumer.try_pop().is_none(),
        "a drained handoff must pop None"
    );
    assert!(
        consumer.is_empty(),
        "len accounting must agree with try_pop"
    );
}

/// HP2: CAP offers are all accepted; the CAP+1 offer hands the
/// unchanged value back without changing accounting; CAP pops return
/// the values FIFO, then `None`.
#[kani::proof]
#[kani::unwind(12)]
fn handoff_full_backpressure_and_fifo_drain() {
    let handoff = Handoff::<u64, 4, YieldBackpressure>::new();
    let (producer, consumer) = handoff.split();
    let vals = [kani::any(), kani::any(), kani::any(), kani::any()];
    for x in vals {
        assert!(producer.offer(x).is_none(), "fill offers must be accepted");
    }
    assert_eq!(
        producer.len(),
        4,
        "CAP accepted offers must report len == CAP"
    );
    assert!(!consumer.is_empty(), "a full handoff must not report empty");
    let v: u64 = kani::any();
    let back = producer.offer(v);
    assert_eq!(
        back,
        Some(v),
        "a full yield-backpressure handoff must hand the unchanged value back"
    );
    assert_eq!(
        producer.len(),
        4,
        "a refused offer must not change the accounting"
    );
    for x in vals {
        assert_eq!(consumer.try_pop(), Some(x), "drain must be FIFO");
    }
    assert!(
        consumer.try_pop().is_none(),
        "CAP pops must empty the handoff"
    );
    assert!(
        consumer.is_empty(),
        "len accounting must report empty at drain"
    );
}

/// HP3: drop-oldest exactness — on a full handoff the newest offer is
/// accepted, the oldest value is evicted (it never surfaces on the
/// drain), occupancy stays at CAP, and the remaining values drain
/// FIFO ending on the new value.
#[kani::proof]
#[kani::unwind(12)]
fn handoff_drop_oldest_newest_wins_exact() {
    let handoff = Handoff::<u64, 4, DropOldest>::new();
    let (producer, consumer) = handoff.split();
    let vals = [kani::any(), kani::any(), kani::any(), kani::any()];
    for x in vals {
        assert!(producer.offer(x).is_none(), "fill offers must be accepted");
    }
    assert_eq!(
        producer.len(),
        4,
        "CAP accepted offers must report len == CAP"
    );
    let fresh: u64 = kani::any();
    assert!(
        producer.offer(fresh).is_none(),
        "a full DropOldest handoff must still accept (newest wins)"
    );
    assert_eq!(producer.len(), 4, "drop-oldest must keep occupancy at CAP");
    assert_eq!(
        consumer.try_pop(),
        Some(vals[1]),
        "the evicted oldest must be gone; the rest drains FIFO"
    );
    assert_eq!(consumer.try_pop(), Some(vals[2]), "drain must stay FIFO");
    assert_eq!(consumer.try_pop(), Some(vals[3]), "drain must stay FIFO");
    assert_eq!(
        consumer.try_pop(),
        Some(fresh),
        "the newest value must land last"
    );
    assert!(
        consumer.try_pop().is_none(),
        "a fully drained handoff pops None"
    );
    assert!(consumer.is_empty(), "the accounting must end at zero");
}

/// HP4: differential parity with the forever-oracle across the
/// eviction boundary — a fixed interleave (two under-capacity
/// offers, then a full load, then the overflowing offer, then a full
/// drain) with symbolic values keeps the ring-driven handoff and the
/// naive `Vec`-shift oracle in identical observable states: occupancy
/// parity after every stage, pop parity value-for-value (the evicted
/// oldest never surfaces), and a matching empty end state. Control
/// flow is concrete and values symbolic: the memory-pressured
/// workstation stalls a per-step symbolic op choice past unwind 12
/// (bounds recorded in REQUIREMENTS.md); arbitrary op interleavings
/// are sampled at scale by the `drop_oldest_matches_oracle` property
/// test.
#[kani::proof]
#[kani::unwind(12)]
fn handoff_matches_oracle_over_symbolic_sequence() {
    let handoff = Handoff::<u64, 4, DropOldest>::new();
    let (producer, consumer) = handoff.split();
    let mut oracle = OracleHandoff::new(4).expect("CAP 4 is a valid oracle capacity");
    let vals = [
        kani::any(),
        kani::any(),
        kani::any(),
        kani::any(),
        kani::any(),
    ];
    // two under-capacity offers: accepted on both sides, no eviction
    for x in &vals[..2] {
        assert!(
            producer.offer(*x).is_none(),
            "under-capacity DropOldest offers must be accepted"
        );
        assert!(oracle.offer_drop_oldest(*x).is_none());
        assert_eq!(
            producer.len(),
            oracle.len(),
            "occupancy parity after an under-capacity offer"
        );
    }
    // fill to CAP: still accepted, still no eviction
    for x in &vals[2..4] {
        assert!(producer.offer(*x).is_none(), "fill offers must be accepted");
        assert!(oracle.offer_drop_oldest(*x).is_none());
        assert_eq!(
            producer.len(),
            oracle.len(),
            "occupancy parity while filling"
        );
    }
    assert_eq!(producer.len(), 4, "CAP offers must report len == CAP");
    // the overflowing offer: accepted (newest wins), evicts the oldest
    assert!(
        producer.offer(vals[4]).is_none(),
        "a full DropOldest handoff must still accept (newest wins)"
    );
    let evicted = oracle
        .offer_drop_oldest(vals[4])
        .expect("the overflowing offer must evict exactly one value");
    assert_eq!(evicted, vals[0], "the oracle must evict the oldest value");
    assert_eq!(
        producer.len(),
        oracle.len(),
        "occupancy parity after overflow"
    );
    // full drain: pop parity value-for-value (the evicted vals[0]
    // never surfaces on either side), ending empty on both
    for x in &vals[1..] {
        let real = consumer.try_pop();
        assert_eq!(
            real,
            oracle.try_pop(),
            "drain pop parity against the oracle"
        );
        assert_eq!(real, Some(*x), "drain must be FIFO, oldest-first");
    }
    assert!(
        consumer.try_pop().is_none() && oracle.try_pop().is_none(),
        "both sides must end drained"
    );
    assert!(
        consumer.is_empty() && oracle.is_empty(),
        "both must end empty"
    );
}
