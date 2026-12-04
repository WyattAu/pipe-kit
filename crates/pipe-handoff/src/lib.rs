//! Bounded producer/consumer handoff pairs over ds-ring's `SpscRing`.
//!
//! The pipeline basis stages inherit (ADR-0025): a handoff is a ring
//! plus a named slow-side contract. Two contracts ship in v0.1.0, both
//! non-allocating after construction and non-blocking:
//!
//! - [`DropOldest`]: the producer never fails. When the ring is full,
//!   the oldest value is evicted (and reported) so the newest wins.
//!   For telemetry-style streams where the newest sample is the truth.
//! - [`YieldBackpressure`]: the producer receives the value back on a
//!   full ring (ds-ring's own semantics) and the caller retries. For
//!   control planes where no value may be lost.
//!
//! Every handoff is bounded by construction: capacity is a const
//! generic (power of two, at least 2, checked at compile time by the
//! ring itself). There is no unbounded queue in this crate, by
//! ADR-0025.
//!
//! The producer-side contract is a type parameter: a
//! `Handoff<u64, DropOldest>` and a `Handoff<u64, YieldBackpressure>`
//! are different types, so a stage graph cannot accidentally downgrade
//! a lossless contract to a lossy one.
//!
//! Hot path contract: no panics, no allocation after construction, no
//! syscalls, `no_std`.

#![no_std]

extern crate alloc;

pub mod oracle;

#[cfg(kani)]
mod verify;

use alloc::rc::Rc;
use ds_ring::SpscRing;

/// The slow-side contract of a [`Handoff`] producer.
pub trait Policy<T, const CAP: usize> {
    /// Producer side: offer one value under this contract.
    ///
    /// Returns the value back when the contract could not accept it
    /// (only possible for retain-everything contracts); `None` means
    /// accepted (possibly by evicting an older value under
    /// [`DropOldest`], which reports through [`Policy::on_evict`]).
    fn offer(&self, ring: &SpscRing<T, CAP>, value: T) -> Option<T>;

    /// Called with each evicted value under [`DropOldest`] (telemetry
    /// hooks: counters, metrics). No-op by default.
    fn on_evict(&self, _evicted: &T) {}
}

/// Newest-wins: when the ring is full, evict the oldest value and
/// accept the new one. The producer never fails; the consumer always
/// sees the freshest window.
///
/// This is the telemetry/stream contract: dropping old samples is the
/// point. Every eviction is reported through [`Policy::on_evict`].
#[derive(Debug, Clone, Copy, Default)]
pub struct DropOldest;

impl<T, const CAP: usize> Policy<T, CAP> for DropOldest {
    fn offer(&self, ring: &SpscRing<T, CAP>, value: T) -> Option<T> {
        match ring.try_push(value) {
            None => None,
            Some(rejected) => {
                // Ring full: evict the oldest (report it), which frees
                // exactly the slot the retry targets. Under the CAP >= 2
                // ring contract the second push cannot fail; if it ever
                // did, bounce the value back rather than lose it.
                let evicted = ring.try_pop();
                if let Some(old) = &evicted {
                    <DropOldest as Policy<T, CAP>>::on_evict(self, old);
                }
                ring.try_push(rejected)
            }
        }
    }
}

/// Retain-everything: when the ring is full, hand the value back to
/// the producer. Nothing is ever evicted or lost; the caller retries
/// (yield, spin with hints, or park on the runtime).
#[derive(Debug, Clone, Copy, Default)]
pub struct YieldBackpressure;

impl<T, const CAP: usize> Policy<T, CAP> for YieldBackpressure {
    fn offer(&self, ring: &SpscRing<T, CAP>, value: T) -> Option<T> {
        ring.try_push(value)
    }
}

/// A bounded producer/consumer handoff over ds-ring's `SpscRing`.
///
/// Construct with [`Handoff::new`] and split with [`Handoff::split`].
/// The producer and consumer halves share the ring through an `Rc`
/// (allocation once, at `new`).
pub struct Handoff<T, const CAP: usize, P> {
    ring: Rc<SpscRing<T, CAP>>,
    policy: P,
}

impl<T, const CAP: usize, P: Policy<T, CAP> + Default> Handoff<T, CAP, P> {
    /// New handoff with `CAP` slots. Compile-time refusal of
    /// non-power-of-two and `CAP < 2` capacities (the ds-ring protocol
    /// requires both). The only allocation in the handoff's lifetime.
    #[must_use]
    pub fn new() -> Self {
        Self {
            ring: Rc::new(SpscRing::new()),
            policy: P::default(),
        }
    }

    /// Split into producer and consumer halves (the type-level SPSC
    /// contract): only the producer applies the policy, only the
    /// consumer pops.
    #[must_use]
    pub fn split(self) -> (Producer<T, CAP, P>, Consumer<T, CAP>) {
        let ring = Rc::clone(&self.ring);
        let policy = self.policy;
        (
            Producer {
                ring,
                policy: alloc::rc::Rc::new(policy),
            },
            Consumer {
                ring: Rc::clone(&self.ring),
            },
        )
    }
}

impl<T, const CAP: usize, P> Default for Handoff<T, CAP, P>
where
    P: Policy<T, CAP> + Default,
{
    fn default() -> Self {
        Self::new()
    }
}

/// The producer half of a [`Handoff`]: offers values under the
/// handoff's contract.
pub struct Producer<T, const CAP: usize, P> {
    ring: Rc<SpscRing<T, CAP>>,
    policy: Rc<P>,
}

impl<T, const CAP: usize, P: Policy<T, CAP>> Producer<T, CAP, P> {
    /// Offer one value under the handoff's contract. `None` means
    /// accepted; `Some(value)` means the contract handed it back
    /// (retain-everything on a full ring) and the caller retries.
    #[must_use = "a returned value is data the contract refused: dropping it loses it"]
    pub fn offer(&self, value: T) -> Option<T> {
        self.policy.offer(&self.ring, value)
    }

    /// Live values in the handoff (approximate, `Relaxed` snapshot).
    #[must_use]
    pub fn len(&self) -> usize {
        self.ring.len()
    }

    /// True when the handoff appears empty.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.ring.is_empty()
    }

    /// The producer's policy (telemetry wiring and instance tests).
    #[must_use]
    pub fn policy(&self) -> &P {
        &self.policy
    }
}

/// The consumer half of a [`Handoff`]: pops values oldest-first.
pub struct Consumer<T, const CAP: usize> {
    ring: Rc<SpscRing<T, CAP>>,
}

impl<T, const CAP: usize> Consumer<T, CAP> {
    /// Pop the oldest value, or `None` when the handoff is empty.
    #[must_use]
    pub fn try_pop(&self) -> Option<T> {
        self.ring.try_pop()
    }

    /// Live values in the handoff (approximate, `Relaxed` snapshot).
    #[must_use]
    pub fn len(&self) -> usize {
        self.ring.len()
    }

    /// True when the handoff appears empty.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.ring.is_empty()
    }
}
