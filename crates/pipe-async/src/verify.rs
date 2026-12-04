//! Kani verification harnesses (A3 proof tier, model checking).
//!
//! **Scope note:** the channel's concurrency contract — the register
//! + re-check protocol on [`crate::waker::WakerSlot`], lost-wakeup
//! freedom under arbitrary producer/consumer interleavings — is
//! loom's claim, model-checked in `tests/loom_channel.rs`; kani does
//! not model-check threaded paths or atomic sequences. What kani
//! covers here is the single-threaded, pure subset on an **owned**
//! instance: construction and close invariants, the send→poll→recv
//! round trip driven by hand-polling with a noop waker (the crate's
//! own test pattern in `tests/basic.rs`), capacity accounting across
//! bounded transitions, and the pure Pending/register path (an
//! empty-channel recv parks, a send lands, a re-poll retrieves).
//! Run with `cargo kani -Z unstable-options --ignore-global-asm`
//! from the crate directory; results are recorded in REQUIREMENTS.md.
//!
//! Properties (CAP = 4, poll loops ≤ 2·CAP; AP3 at CAP = 2, see its
//! doc comment and REQUIREMENTS.md):
//! - AP1 construction + close semantics: a fresh channel is empty,
//!   open, len 0; after `close`, `send` resolves `Err(value)` and an
//!   empty `recv` resolves `None`, each in a single poll.
//! - AP2 round trip: one polled `send` stores exactly the symbolic
//!   value; one polled `recv` returns exactly it; the accounting
//!   agrees before and after.
//! - AP3 accounting: CAP sends all land; `len` tracks each accept
//!   and never exceeds CAP; after `close`, a roomy `send` still
//!   refuses (convention A), CAP recv polls drain FIFO, the next
//!   resolves `None`, and the accounting ends at zero.
//! - AP4 pending/register path: a recv on an empty open channel
//!   returns `Pending` (waker registered, no panic); a polled send
//!   then lands the value; a re-poll of the same recv future returns
//!   exactly it.
#![allow(dead_code)] // proof-tier file: compiled only under cfg(kani), helpers unused by the lib

use crate::AsyncChannel;
use core::future::Future;
use core::pin::pin;
use core::task::{Context, Poll, Waker};

/// AP1: a fresh owned channel is empty and open; after `close`,
/// `send` hands the value back (`Err`) and an empty `recv` resolves
/// `None`, each in one poll; nothing lands in the ring.
#[kani::proof]
#[kani::unwind(8)]
fn channel_construction_and_close_semantics() {
    let channel = AsyncChannel::<u64, 4>::new();
    assert!(channel.is_empty(), "a fresh channel must be empty");
    assert_eq!(channel.len(), 0, "a fresh channel must report len 0");
    assert!(!channel.is_closed(), "a fresh channel must be open");
    channel.close();
    assert!(channel.is_closed(), "close must be observable");
    let v: u64 = kani::any();
    let waker = &Waker::noop();
    let mut cx = Context::from_waker(waker);
    let send = pin!(channel.send(v));
    assert!(
        matches!(send.poll(&mut cx), Poll::Ready(Err(_))),
        "a closed channel must refuse the send in one poll"
    );
    assert_eq!(channel.len(), 0, "a refused send must not land in the ring");
    let recv = pin!(channel.recv());
    assert!(
        matches!(recv.poll(&mut cx), Poll::Ready(None)),
        "a closed empty channel must resolve recv to None in one poll"
    );
    assert!(
        channel.is_empty(),
        "close semantics must leave the ring empty"
    );
}

/// AP2: one polled send lands exactly the symbolic value; one polled
/// recv returns exactly it; `len`/`is_empty` agree on the way in and
/// out.
#[kani::proof]
#[kani::unwind(8)]
fn channel_send_then_recv_round_trips() {
    let channel = AsyncChannel::<u64, 4>::new();
    let v: u64 = kani::any();
    let waker = &Waker::noop();
    let mut cx = Context::from_waker(waker);
    let send = pin!(channel.send(v));
    assert!(
        matches!(send.poll(&mut cx), Poll::Ready(Ok(()))),
        "an under-capacity send must land in one poll"
    );
    assert_eq!(channel.len(), 1, "an accepted send must bump len");
    assert!(
        !channel.is_empty(),
        "a loaded channel must not report empty"
    );
    let recv = pin!(channel.recv());
    assert!(
        matches!(recv.poll(&mut cx), Poll::Ready(Some(got)) if got == v),
        "recv must return exactly the sent value, in one poll"
    );
    assert!(
        channel.is_empty(),
        "the round trip must leave the ring empty"
    );
    assert_eq!(channel.len(), 0, "the accounting must end at zero");
}

/// AP3: accounting across bounded transitions — CAP sends all land;
/// `len` tracks every accept and occupancy never exceeds CAP; after
/// `close`, a roomy send still refuses (convention A) without
/// changing the accounting; CAP recv polls drain FIFO, the next
/// resolves `None`, and the accounting ends at zero. Run at CAP = 2
/// (the smallest legal ring): the CAP-4 shape with ten mutex-modeled
/// polls stalls the solver on the memory-pressured workstation — the
/// bounds are recorded in REQUIREMENTS.md, and CAP-4 construction /
/// round-trip accounting are covered by AP1, AP2 and AP4.
#[kani::proof]
#[kani::unwind(10)]
fn channel_fill_accounting_and_closed_drain() {
    let channel = AsyncChannel::<u64, 2>::new();
    let vals = [kani::any(), kani::any()];
    let waker = &Waker::noop();
    let mut cx = Context::from_waker(waker);
    for (i, x) in vals.iter().enumerate() {
        let send = pin!(channel.send(*x));
        assert!(
            matches!(send.poll(&mut cx), Poll::Ready(Ok(()))),
            "fill sends must land under capacity"
        );
        assert_eq!(channel.len(), i + 1, "len must track accepted sends");
        assert!(channel.len() <= 2, "occupancy must never exceed CAP");
    }
    assert_eq!(channel.len(), 2, "CAP sends must report len == CAP");
    assert!(!channel.is_empty(), "a full channel must not report empty");
    channel.close();
    assert!(channel.is_closed(), "close must be observable");
    let late: u64 = kani::any();
    let send = pin!(channel.send(late));
    assert!(
        matches!(send.poll(&mut cx), Poll::Ready(Err(_))),
        "a closed channel refuses sends even when roomy (convention A)"
    );
    assert_eq!(
        channel.len(),
        2,
        "a refused send must not change the accounting"
    );
    for x in vals {
        let recv = pin!(channel.recv());
        assert!(
            matches!(recv.poll(&mut cx), Poll::Ready(Some(got)) if got == x),
            "the closed drain must be FIFO"
        );
    }
    let recv = pin!(channel.recv());
    assert!(
        matches!(recv.poll(&mut cx), Poll::Ready(None)),
        "closed and drained must resolve None"
    );
    assert!(channel.is_empty(), "the accounting must end at zero");
}

/// AP4: the pure pending/register path — a recv on an empty open
/// channel returns `Pending` after registering its waker (the
/// single-threaded subset of the register + re-check protocol; the
/// concurrent freedom of that protocol is loom's claim, see the
/// scope note); a polled send then lands the value; a re-poll of the
/// same recv future returns exactly it.
#[kani::proof]
#[kani::unwind(8)]
fn channel_pending_recv_retrieves_landed_send() {
    let channel = AsyncChannel::<u64, 4>::new();
    let v: u64 = kani::any();
    let waker = &Waker::noop();
    let mut cx = Context::from_waker(waker);
    let mut recv = pin!(channel.recv());
    assert!(
        matches!(recv.as_mut().poll(&mut cx), Poll::Pending),
        "a recv on an empty open channel must park (Pending)"
    );
    let send = pin!(channel.send(v));
    assert!(
        matches!(send.poll(&mut cx), Poll::Ready(Ok(()))),
        "the producer must land the value under capacity"
    );
    assert!(
        matches!(recv.as_mut().poll(&mut cx), Poll::Ready(Some(got)) if got == v),
        "the re-polled recv must return exactly the landed value"
    );
    assert!(
        channel.is_empty(),
        "the round trip must leave the ring empty"
    );
    assert_eq!(channel.len(), 0, "the accounting must end at zero");
}
