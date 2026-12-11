//! Allocation budget for the MPMC send/recv round-trip
//! (measurement standard MS-4, audit 2026-12-09 wave 2).
//!
//! Installs alloc-kit's counting allocator, runs `try_send`/`try_recv`
//! pairs on a preallocated channel, and enforces the committed
//! `tests/alloc.budget` ceiling. Channel construction allocates the
//! ring; the steady-state handoff must not.

#![forbid(unsafe_code)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use alloc_kit::{load_budget_file, reset, snapshot, Budget};
use pipe_mpmc::Mpsc;

#[global_allocator]
static TRACKING: alloc_kit::Tracking = alloc_kit::Tracking;

/// Channel capacity (power of two, >= 2).
const CAP: usize = 8;
/// Send/recv pairs inside the measured window.
const ITERS: usize = 1_000;

fn budget(name: &str) -> Budget {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/alloc.budget");
    load_budget_file(&path)
        .expect("tests/alloc.budget parses")
        .into_iter()
        .find_map(|(n, b)| (n == name).then_some(b))
        .expect("budget entry exists")
}

#[test]
fn mpmc_roundtrip_alloc_budget() {
    let mpsc = Mpsc::<u64, CAP>::new();
    let (producer, consumer) = mpsc.split();

    reset();
    let mut value = 0_u64;
    for _ in 0..ITERS {
        producer.try_send(value).expect("channel stays open");
        let received = consumer.try_recv().expect("just sent");
        assert_eq!(received, value);
        value = value.wrapping_add(1);
    }
    let measured = snapshot();

    println!(
        "MEASURED mpmc-roundtrip: allocs={} live_bytes={}",
        measured.total_allocs, measured.live_bytes
    );
    budget("mpmc-roundtrip")
        .check("mpmc-roundtrip", measured)
        .expect("mpmc-roundtrip within budget");
}
