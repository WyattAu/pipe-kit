//! Arc-based multi-producer, single-consumer bounded channel with
//! drop-oldest backpressure — the `Send + Sync` shape that
//! [`pipe_handoff`](https://docs.rs/pipe-handoff) (Rc, single-thread) and
//! [`pipe_async`](https://docs.rs/pipe-async) (SPSC) do not cover.
//!
//! # Contract
//!
//! - **Bounded**: capacity `CAP` (a power of two, at least 2 — refused
//!   at compile time by the backing queue); the oldest queued value is
//!   evicted when a push arrives on a full channel (drop-oldest), and
//!   the eviction is counted exactly in [`Mpsc::dropped`].
//! - **Multi-producer**: [`Producer`] is `Clone + Send`; any thread or
//!   task may push. Lock-free internals; no await is held across them.
//! - **Single-consumer**: [`Consumer`] is `!Clone` — exactly one drain
//!   side, matching a dedicated drain task.
//! - **Close**: [`Mpsc::close`] wakes the consumer; `recv` returns `None`
//!   once the channel drains, and pushes fail with [`TrySendError::Closed`].
//!
//! # Internals
//!
//! The channel wraps [`ds_mpmc::MpmcQueue`] — the estate's single
//! lock-free MPMC (Vyukov sequence protocol, loom-modelled in ds-kit's
//! `ds-mpmc`), the consolidation target of audit 2026-12-09. ds-mpmc
//! publishes each payload with a `Release` slot store and consumes it
//! with an `Acquire` load: the per-value happens-before edge a channel
//! needs. The mutex this crate used previously gave a stronger global
//! serialization, but the public contract never required sequential
//! consistency — it requires global FIFO (the enqueue-cursor order, no
//! per-producer reordering), exact drop accounting, and a drain check
//! that never fires early. The first two come from the queue; the last
//! is the `SeqCst` accepted/delivered/dropped ledger on [`Shared`],
//! which replaces the ordering the mutex used to provide for free.
//!
//! The ledger protocol: a producer counts its push in `accepted`
//! *before* publishing it, and the consumer counts each pop in
//! `delivered`; evictions count in `dropped`. Since an in-flight or
//! published-but-unpopped value is always in `accepted` and not yet in
//! `delivered + dropped`, "closed and `accepted == delivered + dropped`"
//! holds exactly when the channel is closed and empty — never earlier.
//!
//! `len` degrades from the mutex's exact count to a concurrent
//! snapshot (exact whenever the channel is quiescent).
//!
//! # Delivery order
//!
//! Cross-producer arrival order is the enqueue-cursor arbitration order
//! (no per-producer reordering). Drop accounting is exact: accepted
//! pushes = delivered + [`Mpsc::dropped`]. Under producer contention an
//! eviction may run against a stale full-snapshot and evict one value
//! a consumer was about to take — it is still counted in
//! [`Mpsc::dropped`], so the identity holds.
//!
//! # Testing
//!
//! The waker protocol follows the register + re-check contract of
//! `pipe_async::waker` (loom-swapped under the `loom` feature), and the
//! queue itself is loom-modelled where it is defined, in ds-kit's
//! `ds-mpmc` (`tests/loom_mpmc.rs`). See `tests/`.
//!
//! # Example
//!
//! ```
//! use pipe_mpmc::Mpsc;
//!
//! let mpsc = Mpsc::<u64, 2>::new();
//! let (producer, consumer) = mpsc.split();
//! producer.try_send(1).expect("not closed");
//! assert_eq!(consumer.try_recv(), Some(1));
//! assert_eq!(mpsc.dropped(), 0);
//! ```

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use pipe_async::waker::WakerSlot;

/// Pads a value to a full cache line so independently written atomics
/// never share one. `64` is the estate cacheline on `x86_64` and
/// `aarch64` (CL-1). Local copy of the L0 `CachePadded<T>` shape because
/// this crate has no metrics-kit dependency to import it from (CL-3);
/// same shape as uring-kit's `Padded`.
#[repr(align(64))]
struct Padded<T>(T);

impl<T> std::ops::Deref for Padded<T> {
    type Target = T;

    #[inline(always)]
    fn deref(&self) -> &T {
        &self.0
    }
}

/// Why a push was refused.
#[derive(Debug, PartialEq, Eq)]
pub enum TrySendError<T> {
    /// The channel is closed; the value is returned.
    Closed(T),
}

/// Shared state behind the producer/consumer handles.
///
/// The counters are each padded to their own cache line (CL-4). The
/// load-bearing separations: `closed` (stored by [`Mpsc::close`] on any
/// caller thread) from the hot counters; `delivered` (written by the
/// single consumer) from `accepted`/`dropped` (written by every
/// producer). `accepted` and `dropped` share their writer threads, so
/// their own separation is not load-bearing (CL-9) and is kept only for
/// a uniform per-field layout. Cost: 64 B per counter instead of 8 B,
/// paid once per channel.
struct Shared<T, const CAP: usize> {
    queue: ds_mpmc::MpmcQueue<T, CAP>,
    /// Wakes the parked consumer after a push.
    consumer_waker: WakerSlot,
    /// Set by [`Mpsc::close`]; `recv` returns `None` after drain.
    closed: Padded<AtomicBool>,
    /// Accepted (published) pushes, counted exactly. Bumped *before*
    /// the publish: see [`Shared::is_drained`].
    accepted: Padded<AtomicU64>,
    /// Drop-oldest evictions, counted exactly.
    dropped: Padded<AtomicU64>,
    /// Values the consumer popped, counted exactly. Only the single
    /// consumer writes it.
    delivered: Padded<AtomicU64>,
}

impl<T, const CAP: usize> Shared<T, CAP> {
    /// Accept one value with drop-oldest backpressure, counting the
    /// acceptance before the publish (the drain ledger's ordering
    /// rule) and every eviction exactly.
    fn push_drop_oldest(&self, value: T) {
        self.accepted.fetch_add(1, Ordering::SeqCst);
        let mut value = value;
        while let Some(rejected) = self.queue.try_push(value) {
            // Full: evict the oldest to make room, then retry. A
            // `None` here means a concurrent consumer drained below
            // capacity between the failed push and the evict — retry
            // the push untouched.
            if self.queue.try_pop().is_some() {
                self.dropped.fetch_add(1, Ordering::SeqCst);
            }
            value = rejected;
        }
    }

    /// Pop one value and count the delivery.
    fn pop_counted(&self) -> Option<T> {
        let value = self.queue.try_pop()?;
        self.delivered.fetch_add(1, Ordering::SeqCst);
        Some(value)
    }

    /// Closed and drained: every accepted push has left the channel
    /// (delivered or dropped).
    ///
    /// All four loads are `SeqCst` so the check sits in the same total
    /// order as the producers' counter updates. The identity that makes
    /// the check exact: `accepted` is counted before its publish, so an
    /// in-flight or published-but-unpopped value keeps
    /// `accepted > delivered + dropped` until it has left the channel —
    /// this is the ordering the previous mutex-guarded implementation
    /// got from holding the lock across check and push.
    fn is_drained(&self) -> bool {
        let settled = self.delivered.load(Ordering::SeqCst) + self.dropped.load(Ordering::SeqCst);
        self.closed.load(Ordering::SeqCst) && self.accepted.load(Ordering::SeqCst) == settled
    }
}

/// Arc-based bounded MPSC channel with drop-oldest backpressure.
///
/// `CAP` must be a power of two, at least 2 (compile-time refusal by
/// the backing [`ds_mpmc::MpmcQueue`], the same constraint this crate
/// has always inherited from its ds-kit queue).
pub struct Mpsc<T, const CAP: usize> {
    inner: Arc<Shared<T, CAP>>,
}

impl<T, const CAP: usize> Default for Mpsc<T, CAP> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T, const CAP: usize> Mpsc<T, CAP> {
    /// New open channel.
    #[must_use]
    pub fn new() -> Self {
        Self {
            inner: Arc::new(Shared {
                queue: ds_mpmc::MpmcQueue::new(),
                consumer_waker: WakerSlot::new(),
                closed: Padded(AtomicBool::new(false)),
                accepted: Padded(AtomicU64::new(0)),
                dropped: Padded(AtomicU64::new(0)),
                delivered: Padded(AtomicU64::new(0)),
            }),
        }
    }

    /// Split into the producer and consumer handles.
    #[must_use]
    pub fn split(&self) -> (Producer<T, CAP>, Consumer<T, CAP>) {
        (
            Producer {
                inner: Arc::clone(&self.inner),
            },
            Consumer {
                inner: Arc::clone(&self.inner),
            },
        )
    }

    /// Total drop-oldest evictions so far (exact accounting).
    #[must_use]
    pub fn dropped(&self) -> u64 {
        self.inner.dropped.load(Ordering::Relaxed)
    }

    /// Queue depth (values waiting for the consumer); a concurrent
    /// snapshot, exact while the channel is quiescent.
    #[must_use]
    pub fn len(&self) -> usize {
        self.inner.queue.len()
    }

    /// True when the queue holds no values.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Close the channel: pushes fail and the consumer drains to `None`.
    pub fn close(&self) {
        self.inner.closed.store(true, Ordering::SeqCst);
        self.inner.consumer_waker.wake();
    }

    /// True once [`Mpsc::close`] ran.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.inner.closed.load(Ordering::Relaxed)
    }
}

/// The pushing half. `Clone + Send`: every enqueue site holds a handle.
pub struct Producer<T, const CAP: usize> {
    inner: Arc<Shared<T, CAP>>,
}

impl<T, const CAP: usize> Clone for Producer<T, CAP> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<T, const CAP: usize> Producer<T, CAP> {
    /// Push a value. On a full channel the oldest queued value is evicted
    /// (counted in [`Mpsc::dropped`]) and the push succeeds — send-side
    /// backpressure is drop-oldest, never blocking.
    ///
    /// # Errors
    ///
    /// [`TrySendError::Closed`] once [`Mpsc::close`] ran; the value is
    /// returned.
    pub fn try_send(&self, value: T) -> Result<(), TrySendError<T>> {
        // `SeqCst` keeps this check in the same total order as the
        // consumer's ledger reads (`Shared::is_drained`): a push that
        // passes here is accounted in `accepted` before its publish,
        // so the drain check can never mistake it for settled state.
        if self.inner.closed.load(Ordering::SeqCst) {
            return Err(TrySendError::Closed(value));
        }
        self.inner.push_drop_oldest(value);
        self.inner.consumer_waker.wake();
        Ok(())
    }

    /// True once the channel is closed.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.inner.closed.load(Ordering::Relaxed)
    }

    /// Total drop-oldest evictions so far (shared counter with
    /// [`Mpsc::dropped`]).
    #[must_use]
    pub fn dropped(&self) -> u64 {
        self.inner.dropped.load(Ordering::Relaxed)
    }
}

/// The draining half. Not `Clone`: exactly one drain side.
pub struct Consumer<T, const CAP: usize> {
    inner: Arc<Shared<T, CAP>>,
}

impl<T, const CAP: usize> Consumer<T, CAP> {
    /// Pop immediately, if a value is queued.
    #[must_use]
    pub fn try_recv(&self) -> Option<T> {
        self.inner.pop_counted()
    }

    /// True once closed AND drained (a subsequent [`Consumer::recv`]
    /// resolves to `None`).
    #[must_use]
    pub fn is_closed_and_empty(&self) -> bool {
        self.inner.is_drained()
    }

    /// Await the next value. Resolves `None` after close + drain.
    #[must_use]
    pub fn recv(&self) -> Recv<T, CAP> {
        Recv {
            inner: Arc::clone(&self.inner),
        }
    }

    /// Queue depth (values waiting for this consumer); a concurrent
    /// snapshot, exact while the channel is quiescent.
    #[must_use]
    pub fn len(&self) -> usize {
        self.inner.queue.len()
    }

    /// True when the queue holds no values.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Total drop-oldest evictions so far (shared counter with
    /// [`Mpsc::dropped`]).
    #[must_use]
    pub fn dropped(&self) -> u64 {
        self.inner.dropped.load(Ordering::Relaxed)
    }
}

/// Future for [`Consumer::recv`].
pub struct Recv<T, const CAP: usize> {
    inner: Arc<Shared<T, CAP>>,
}

impl<T, const CAP: usize> std::future::Future for Recv<T, CAP>
where
    T: Send,
{
    type Output = Option<T>;

    fn poll(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<T>> {
        if let Some(v) = self.inner.pop_counted() {
            return std::task::Poll::Ready(Some(v));
        }
        if self.inner.is_drained() {
            return std::task::Poll::Ready(None);
        }
        self.inner.consumer_waker.register(cx.waker());
        // Register + re-check closes the lost-wakeup race: the peer may
        // have pushed between the first attempt and the registration.
        if let Some(v) = self.inner.pop_counted() {
            return std::task::Poll::Ready(Some(v));
        }
        if self.inner.is_drained() {
            return std::task::Poll::Ready(None);
        }
        std::task::Poll::Pending
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::Padded;

    /// CL-10: a padded cell spans at least one full estate cacheline.
    #[test]
    fn padded_cell_is_a_cacheline() {
        assert!(std::mem::size_of::<Padded<u64>>() >= 64);
    }
}
