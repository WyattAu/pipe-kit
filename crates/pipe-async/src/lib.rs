//! Runtime-portable async bounded channel: the async half of the
//! pipeline basis (ADR-0025).
//!
//! [`AsyncChannel`] pairs ds-ring's lock-free ring with two waker
//! slots: the producer parks (its future returns `Pending`) when the
//! ring is full, the consumer parks when it is empty, and each side
//! wakes the other after making progress. No executor dependency: the
//! futures are plain `core::task::Future`s that any runtime (or a bare
//! `block_on`) can drive.
//!
//! Backpressure contract (ADR-0025: bounded, always): [`send`] parks
//! until space exists, so a slow consumer throttles the producer by
//! suspension rather than loss. [`recv`] parks until a value arrives.
//! `None` from `recv` (and `Err` from `send`) only after [`close`].
//!
//! The park/wake edge follows the register + re-check protocol
//! documented on [`waker::WakerSlot`]; the whole protocol is
//! loom-modeled in `tests/loom_channel.rs`.
//!
//! Posture: std (the waker slots use a mutex across threads), no
//! panics, no allocation after construction, poll never blocks the
//! calling thread.

pub mod waker;

#[cfg(kani)]
mod verify;

use core::future::Future;
use core::pin::Pin;
use core::sync::atomic::{AtomicBool, Ordering};
use core::task::{Context, Poll};
use ds_ring::SpscRing;
use waker::WakerSlot;

use alloc::vec::Vec;
extern crate alloc;

/// A bounded async SPSC channel over ds-ring's lock-free ring.
///
/// `CAP` must be a power of two, at least 2 (the ring's protocol).
/// Share with [`Arc`]: producer and consumer futures each hold a
/// clone. Send on the producer half, receive on the consumer half;
/// [`close`] wakes both sides so parked futures observe shutdown.
///
/// The producer's `send` parks on the *producer* waker slot when the
/// ring is full; the consumer's `recv` parks on the *consumer* slot
/// when it is empty. Each successful operation wakes the peer slot.
pub struct AsyncChannel<T, const CAP: usize> {
    ring: SpscRing<T, CAP>,
    /// Producer parks here when the ring is full; the consumer wakes
    /// it after a pop frees a slot.
    producer_slot: WakerSlot,
    /// Consumer parks here when the ring is empty; the producer wakes
    /// it after a push fills it.
    consumer_slot: WakerSlot,
    /// Set by [`AsyncChannel::close`]: wakes both sides, after which
    /// `send` fails with the value back and `recv` returns `None` once
    /// the ring drains.
    closed: AtomicBool,
}

impl<T, const CAP: usize> Default for AsyncChannel<T, CAP> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T, const CAP: usize> AsyncChannel<T, CAP> {
    /// New channel with `CAP` slots. Compile-time refusal of
    /// non-power-of-two and `CAP < 2` capacities (the ring protocol).
    /// The only allocation in the channel's lifetime happens here.
    #[must_use]
    pub fn new() -> Self {
        Self {
            ring: SpscRing::new(),
            producer_slot: WakerSlot::new(),
            consumer_slot: WakerSlot::new(),
            closed: AtomicBool::new(false),
        }
    }

    /// Close the channel: parked futures wake immediately; `send`
    /// thereafter returns `Err(value)` and `recv` returns `None` once
    /// the ring drains.
    pub fn close(&self) {
        self.closed.store(true, Ordering::Release);
        self.producer_slot.wake();
        self.consumer_slot.wake();
    }

    /// Whether [`close`] has been called.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// Approximate live count (Relaxed snapshot; a hint).
    #[must_use]
    pub fn len(&self) -> usize {
        self.ring.len()
    }

    /// True when the channel appears empty.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.ring.is_empty()
    }

    /// The producer-side send future: parks until the ring has space,
    /// then stores the value and wakes the consumer. The returned
    /// future is `#[must_use]` itself: dropping it drops the value.
    pub fn send(&self, value: T) -> Send<'_, T, CAP> {
        Send {
            channel: self,
            value: Some(value),
        }
    }

    /// The consumer-side receive future: parks until a value arrives
    /// or the channel closes (and the ring drains). The returned
    /// future is `#[must_use]` itself: dropping it drops the value.
    pub fn recv(&self) -> Recv<'_, T, CAP> {
        Recv { channel: self }
    }
}

/// Future returned by [`AsyncChannel::send`]. Resolves `Ok(())` when
/// the value is stored; `Err(value)` only after [`close`].
///
/// `T: Unpin`: the future owns the value between polls, and the
/// v0.1.0 no-unsafe posture rules out pin-projection. Every common
/// pipeline payload (`u64`, structs, `Vec`, buffers by reference) is
/// `Unpin`; a self-referential payload would be. Documented
/// limitation, revisit with the A3 lean tier.
#[must_use = "dropping a send future drops the value with it"]
pub struct Send<'a, T, const CAP: usize> {
    channel: &'a AsyncChannel<T, CAP>,
    value: Option<T>,
}

impl<T: Unpin, const CAP: usize> Future for Send<'_, T, CAP> {
    type Output = Result<(), T>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        // completed futures are not re-polled by correct executors;
        // treat a re-poll after completion as the caller's bug but stay
        // total (Ready(Ok) with no work done)
        let Some(value) = this.value.take() else {
            return Poll::Ready(Ok(()));
        };
        // Convention A (tokio-style): once closed, sends always fail -
        // even when the ring has room. A closed channel is final; the
        // buffered values stay recv-drainable, but no new value lands.
        if this.channel.is_closed() {
            return Poll::Ready(Err(value));
        }
        match this.channel.ring.try_push(value) {
            None => {
                // wake the consumer: it may be parked waiting for data
                this.channel.consumer_slot.wake();
                Poll::Ready(Ok(()))
            }
            Some(rejected) => {
                // register, then re-check (the lost-wakeup race, step 3
                // of the protocol on [`waker::WakerSlot`]). The re-check
                // covers close too: a close that lands before this
                // register consumed the wakeup, so the registration
                // must be followed by a closed re-check or the future
                // parks forever (a real lost wakeup the loom model
                // found - recv's variant, same edge).
                this.channel.producer_slot.register(cx.waker());
                if this.channel.is_closed() {
                    return Poll::Ready(Err(rejected));
                }
                match this.channel.ring.try_push(rejected) {
                    None => {
                        this.channel.consumer_slot.wake();
                        Poll::Ready(Ok(()))
                    }
                    Some(again) => {
                        this.value = Some(again);
                        Poll::Pending
                    }
                }
            }
        }
    }
}

/// Future returned by [`AsyncChannel::recv`]. Resolves `Some(value)`
/// when data arrives; `None` after [`close`] and the ring drained.
#[must_use = "dropping a recv future drops the value it would return"]
pub struct Recv<'a, T, const CAP: usize> {
    channel: &'a AsyncChannel<T, CAP>,
}

impl<T, const CAP: usize> Future for Recv<'_, T, CAP> {
    type Output = Option<T>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // attempt 1
        if let Some(value) = self.channel.ring.try_pop() {
            self.channel.producer_slot.wake();
            return Poll::Ready(Some(value));
        }
        if self.channel.is_closed() {
            return Poll::Ready(None);
        }
        // attempt 2: register, re-check (the lost-wakeup race, step 3).
        // The re-check covers close: a close that landed before this
        // register consumed the wakeup, so re-reading `closed` after
        // registering is mandatory (loom-found lost wakeup).
        self.channel.consumer_slot.register(cx.waker());
        if let Some(value) = self.channel.ring.try_pop() {
            self.channel.producer_slot.wake();
            return Poll::Ready(Some(value));
        }
        if self.channel.is_closed() {
            return Poll::Ready(None);
        }
        Poll::Pending
    }
}

/// Drain whatever is currently buffered in the channel (test helper
/// and shutdown sweep).
#[must_use]
pub fn drain<T, const CAP: usize>(channel: &AsyncChannel<T, CAP>) -> Vec<T> {
    let mut out = Vec::new();
    while let Some(v) = channel.ring.try_pop() {
        out.push(v);
    }
    out
}
