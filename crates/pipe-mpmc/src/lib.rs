//! Arc-based multi-producer, single-consumer bounded channel with
//! drop-oldest backpressure — the `Send + Sync` shape that
//! [`pipe_handoff`](https://docs.rs/pipe-handoff) (Rc, single-thread) and
//! [`pipe_async`](https://docs.rs/pipe-async) (SPSC) do not cover.
//!
//! # Contract
//!
//! - **Bounded**: capacity `CAP`; the oldest queued value is evicted when a
//!   push arrives on a full channel (drop-oldest), and the eviction is
//!   counted exactly in [`Mpsc::dropped`].
//! - **Multi-producer**: [`Producer`] is `Clone + Send`; any thread or task
//!   may push. Brief internal locking; no await is held across it.
//! - **Single-consumer**: [`Consumer`] is `!Clone` — exactly one drain
//!   side, matching a dedicated drain task.
//! - **Close**: [`Mpsc::close`] wakes the consumer; `recv` returns `None`
//!   once the channel drains, and pushes fail with [`TrySendError::Closed`].
//!
//! # Delivery order
//!
//! Cross-producer arrival order is the order under the internal lock (no
//! per-producer reordering). Drop accounting is exact: accepted pushes =
//! delivered + [`Mpsc::dropped`].
//!
//! # Testing
//!
//! The waker protocol follows the register + re-check contract of
//! `pipe_async::waker`, and the mutexes swap to loom under `--cfg loom`
//! (feature `loom`, forwarded to `pipe-async`). See `tests/`.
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

#[cfg(not(loom))]
type SharedMutex<T> = std::sync::Mutex<T>;
#[cfg(loom)]
type SharedMutex<T> = loom::sync::Mutex<T>;

/// Why a push was refused.
#[derive(Debug, PartialEq, Eq)]
pub enum TrySendError<T> {
    /// The channel is closed; the value is returned.
    Closed(T),
}

/// Shared state behind the producer/consumer handles.
struct Shared<T, const CAP: usize> {
    ring: ds_ring::SpscRing<T, CAP>,
    /// Wakes the parked consumer after a push.
    consumer_waker: WakerSlot,
    /// Set by [`Mpsc::close`]; `recv` returns `None` after drain.
    closed: AtomicBool,
    /// Drop-oldest evictions, counted exactly.
    dropped: AtomicU64,
}

impl<T, const CAP: usize> Shared<T, CAP> {
    fn push_drop_oldest(&mut self, value: T) {
        // Accept, or reclaim the rejected value to run the eviction policy.
        let mut value = match self.ring.try_push(value) {
            None => return, // accepted
            Some(rejected) => rejected,
        };
        // Full: evict the oldest to make room, then retry once.
        if self.ring.try_pop().is_some() {
            self.dropped.fetch_add(1, Ordering::Relaxed);
            if let Some(rejected) = self.ring.try_push(value) {
                // Zero-capacity edge: nothing retained; the value is
                // dropped and counted.
                self.dropped.fetch_add(1, Ordering::Relaxed);
                drop(rejected);
            }
        } else {
            // Zero-capacity edge: no slot to evict; the value is dropped
            // and counted.
            self.dropped.fetch_add(1, Ordering::Relaxed);
            drop(value);
        }
    }

    fn is_drained(&self) -> bool {
        self.closed.load(Ordering::Relaxed) && self.ring.is_empty()
    }
}

/// Arc-based bounded MPSC channel with drop-oldest backpressure.
///
/// `CAP` must be at least 1; a zero-capacity channel drops every pushed
/// value (documented degenerate behaviour, never panics).
pub struct Mpsc<T, const CAP: usize> {
    inner: Arc<SharedMutex<Shared<T, CAP>>>,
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
            inner: Arc::new(SharedMutex::new(Shared {
                ring: ds_ring::SpscRing::new(),
                consumer_waker: WakerSlot::new(),
                closed: AtomicBool::new(false),
                dropped: AtomicU64::new(0),
            })),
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
        self.inner
            .lock()
            .map(|g| g.dropped.load(Ordering::Relaxed))
            .unwrap_or(0)
    }

    /// Queue depth (values waiting for the consumer).
    #[must_use]
    pub fn len(&self) -> usize {
        self.inner
            .lock()
            .map(|g| g.ring.len())
            .unwrap_or(0)
    }

    /// True when the queue holds no values.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Close the channel: pushes fail and the consumer drains to `None`.
    pub fn close(&self) {
        if let Ok(g) = self.inner.lock() {
            g.closed.store(true, Ordering::Relaxed);
            g.consumer_waker.wake();
        }
    }

    /// True once [`Mpsc::close`] ran.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.inner
            .lock()
            .map(|g| g.closed.load(Ordering::Relaxed))
            .unwrap_or(true)
    }
}

/// The pushing half. `Clone + Send`: every enqueue site holds a handle.
pub struct Producer<T, const CAP: usize> {
    inner: Arc<SharedMutex<Shared<T, CAP>>>,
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
        let mut guard = match self.inner.lock() {
            Ok(g) => g,
            Err(_) => return Err(TrySendError::Closed(value)),
        };
        if guard.closed.load(Ordering::Relaxed) {
            return Err(TrySendError::Closed(value));
        }
        guard.push_drop_oldest(value);
        guard.consumer_waker.wake();
        Ok(())
    }

    /// True once the channel is closed.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.inner
            .lock()
            .map(|g| g.closed.load(Ordering::Relaxed))
            .unwrap_or(true)
    }

    /// Total drop-oldest evictions so far (shared counter with
    /// [`Mpsc::dropped`]).
    #[must_use]
    pub fn dropped(&self) -> u64 {
        self.inner
            .lock()
            .map(|g| g.dropped.load(Ordering::Relaxed))
            .unwrap_or(0)
    }
}

/// The draining half. Not `Clone`: exactly one drain side.
pub struct Consumer<T, const CAP: usize> {
    inner: Arc<SharedMutex<Shared<T, CAP>>>,
}

impl<T, const CAP: usize> Consumer<T, CAP> {
    /// Pop immediately, if a value is queued.
    #[must_use]
    pub fn try_recv(&self) -> Option<T> {
        let guard = self.inner.lock().ok()?;
        guard.ring.try_pop()
    }

    /// True once closed AND drained (a subsequent [`Consumer::recv`]
    /// resolves to `None`).
    #[must_use]
    pub fn is_closed_and_empty(&self) -> bool {
        match self.inner.lock() {
            Ok(g) => g.is_drained(),
            Err(_) => true,
        }
    }

    /// Await the next value. Resolves `None` after close + drain.
    pub fn recv(&self) -> Recv<T, CAP> {
        Recv {
            inner: Arc::clone(&self.inner),
        }
    }

    /// Queue depth (values waiting for this consumer).
    #[must_use]
    pub fn len(&self) -> usize {
        self.inner.lock().map(|g| g.ring.len()).unwrap_or(0)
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
        self.inner
            .lock()
            .map(|g| g.dropped.load(Ordering::Relaxed))
            .unwrap_or(0)
    }
}

/// Future for [`Consumer::recv`].
pub struct Recv<T, const CAP: usize> {
    inner: Arc<SharedMutex<Shared<T, CAP>>>,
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
        let mut guard = match self.inner.lock() {
            Ok(g) => g,
            Err(_) => return std::task::Poll::Ready(None),
        };
        if let Some(v) = guard.ring.try_pop() {
            return std::task::Poll::Ready(Some(v));
        }
        if guard.is_drained() {
            return std::task::Poll::Ready(None);
        }
        guard.consumer_waker.register(cx.waker());
        // Register + re-check closes the lost-wakeup race: the peer may
        // have pushed between the first attempt and the registration.
        if let Some(v) = guard.ring.try_pop() {
            return std::task::Poll::Ready(Some(v));
        }
        if guard.is_drained() {
            return std::task::Poll::Ready(None);
        }
        std::task::Poll::Pending
    }
}
