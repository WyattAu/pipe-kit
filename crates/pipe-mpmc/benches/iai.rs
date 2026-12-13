//! Deterministic counter benchmarks (ADR-0022): iai gates regressions,
//! criterion-style wall clock does not.
//!
//! Baseline (2026-12-13, iai-callgrind 0.16.1): send/recv roundtrip = 635 Ir,
//! drop-oldest full channel = 1304 Ir, recv poll immediate = 639 Ir.
//! Soft gate: +10% Ir is a regression to review.
#![allow(missing_docs)]
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::hint::black_box;

use iai_callgrind::{library_benchmark, library_benchmark_group, main};
use pipe_mpmc::Mpsc;
use std::future::Future;
use std::task::Poll;

#[library_benchmark]
fn bench_try_send_try_recv_roundtrip() -> Option<u64> {
    let mpsc = Mpsc::<u64, 8>::new();
    let (producer, consumer) = mpsc.split();
    producer
        .try_send(black_box(42))
        .expect("open, space remains");
    consumer.try_recv()
}

#[library_benchmark]
fn bench_drop_oldest_full_channel() -> Option<u64> {
    let mpsc = Mpsc::<u64, 8>::new();
    let (producer, consumer) = mpsc.split();
    for i in 0..8u64 {
        producer.try_send(i).expect("fill loop cannot fail");
    }
    // evicts 0, accepts 100: drop-oldest never refuses on a full channel
    producer
        .try_send(black_box(100))
        .expect("drop-oldest accepts");
    let _ = mpsc.dropped();
    consumer.try_recv() // the oldest survivor: 1
}

#[library_benchmark]
fn bench_recv_poll_immediate_value() -> Option<u64> {
    let mpsc = Mpsc::<u64, 8>::new();
    let (producer, consumer) = mpsc.split();
    producer
        .try_send(black_box(42))
        .expect("open, space remains");
    let waker = &std::task::Waker::noop();
    let mut cx = std::task::Context::from_waker(waker);
    let mut fut = std::pin::pin!(consumer.recv());
    match fut.as_mut().poll(&mut cx) {
        Poll::Ready(v) => v,
        Poll::Pending => None,
    }
}

library_benchmark_group!(
    name = bench_mpmc;
    benchmarks = bench_try_send_try_recv_roundtrip, bench_drop_oldest_full_channel, bench_recv_poll_immediate_value
);
main!(library_benchmark_groups = bench_mpmc);
