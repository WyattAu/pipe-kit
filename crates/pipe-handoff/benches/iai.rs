//! Deterministic counter benchmarks (ADR-0022): iai gates regressions,
//! criterion-style wall clock does not.
//!
//! Baseline (2026-12-13, iai-callgrind 0.16.1): yield offer/pop = 847 Ir,
//! drop-oldest full ring = 1129 Ir. Soft gate: +10% Ir is a regression to
//! review.
#![allow(missing_docs)]
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::hint::black_box;

use iai_callgrind::{library_benchmark, library_benchmark_group, main};
use pipe_handoff::{DropOldest, Handoff, YieldBackpressure};

#[library_benchmark]
fn bench_yield_offer_and_pop() -> Option<u64> {
    let (producer, consumer) = Handoff::<u64, 8, YieldBackpressure>::new().split();
    let refused = producer.offer(black_box(42));
    // the ring was empty: the offer must have been accepted
    assert_eq!(refused, None, "accepted on an empty ring");
    consumer.try_pop()
}

#[library_benchmark]
fn bench_drop_oldest_full_ring() -> Option<u64> {
    let (producer, consumer) = Handoff::<u64, 8, DropOldest>::new().split();
    for i in 0..8u64 {
        assert_eq!(producer.offer(i), None, "fill loop cannot fail");
    }
    let refused = producer.offer(black_box(100)); // evicts 0, accepts 100
                                                  // drop-oldest accepts unconditionally; `refused` is None by contract
    let _ = refused;
    consumer.try_pop() // the oldest survivor: 1
}

library_benchmark_group!(
    name = bench_handoff;
    benchmarks = bench_yield_offer_and_pop, bench_drop_oldest_full_ring
);
main!(library_benchmark_groups = bench_handoff);
