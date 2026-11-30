//! Naive reference forms: the forever-oracle. A plain `Vec` bounded by
//! capacity with shift-on-pop, driven by the same contract logic
//! (drop-oldest = pop front then push back; yield = full means back).
//! Differential tests prove the ring-driven handoff matches this
//! spec-form behavior under identical operation sequences. Do not
//! optimize; do not delete.

/// The oracle handoff state: live values, oldest first.
#[derive(Debug, Clone)]
pub struct OracleHandoff<T> {
    capacity: usize,
    buf: alloc::vec::Vec<T>,
}

impl<T> OracleHandoff<T> {
    /// New oracle handoff with `capacity` slots (capacity 0 mirrors
    /// the real ring's refusal: nothing can ever be handed off).
    #[must_use]
    pub fn new(capacity: usize) -> Option<Self> {
        if capacity == 0 {
            None
        } else {
            Some(Self {
                capacity,
                buf: alloc::vec::Vec::new(),
            })
        }
    }

    /// `DropOldest` offer: evict front on full, push the new value.
    /// Returns the evicted value (the contract's eviction report).
    pub fn offer_drop_oldest(&mut self, value: T) -> Option<T> {
        let evicted = if self.buf.len() == self.capacity {
            self.buf.remove(0)
        } else {
            self.buf.push(value);
            return None;
        };
        self.buf.push(value);
        Some(evicted)
    }

    /// `YieldBackpressure` offer: `Some(value)` back when full.
    pub fn offer_yield(&mut self, value: T) -> Option<T> {
        if self.buf.len() == self.capacity {
            Some(value)
        } else {
            self.buf.push(value);
            None
        }
    }

    /// Pop the oldest value, or `None` when empty.
    pub fn try_pop(&mut self) -> Option<T> {
        if self.buf.is_empty() {
            None
        } else {
            Some(self.buf.remove(0))
        }
    }

    /// Number of live values.
    #[must_use]
    pub fn len(&self) -> usize {
        self.buf.len()
    }

    /// True when the oracle handoff holds no values.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.buf.is_empty()
    }
}
