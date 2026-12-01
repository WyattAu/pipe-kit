//! A single-slot waker register: the park/wake edge between a future
//! and the thread that frees the resource it waits on.
//!
//! SPSC gives this slot its shape: exactly one thread ever *registers*
//! (the waiting side) while at most one thread *wakes* (the peer after
//! it makes progress). The contract is the canonical register +
//! re-check protocol, and the caller MUST follow it:
//!
//! 1. attempt the operation;
//! 2. on failure, `register(cx.waker())`;
//! 3. re-attempt the operation;
//! 4. only if it fails again, return `Poll::Pending`.
//!
//! Step 3 closes the lost-wakeup race: if the peer made progress
//! between steps 1 and 2, the re-attempt succeeds without needing the
//! wakeup. A spurious wake (the peer woke a stale registration) is
//! harmless: the future re-polls, fails, re-registers.
//!
//! `loom`'s mutex is swapped in under `--cfg loom` so the model explores
//! the true interleavings (`loom` feature on this crate).

use core::task::Waker;

#[cfg(not(loom))]
type SlotMutex<T> = std::sync::Mutex<T>;
#[cfg(loom)]
type SlotMutex<T> = loom::sync::Mutex<T>;

/// One waker slot: the waiting side stores its waker, the peer takes
/// and wakes it.
#[derive(Debug, Default)]
pub struct WakerSlot {
    inner: SlotMutex<Option<Waker>>,
}

impl WakerSlot {
    /// New empty slot. Not `const`: loom's modeled mutex is not
    /// const-constructible, and this slot is always built at channel
    /// construction time anyway.
    #[must_use]
    pub fn new() -> Self {
        Self {
            inner: SlotMutex::new(None),
        }
    }

    /// Store (or replace) the waiting side's waker.
    pub fn register(&self, waker: &Waker) {
        if let Ok(mut slot) = self.inner.lock() {
            *slot = Some(waker.clone());
        }
    }

    /// Take and wake the stored waker, if any. Missing is normal: it
    /// means nobody was parked on this slot.
    pub fn wake(&self) {
        if let Ok(mut slot) = self.inner.lock() {
            if let Some(waker) = slot.take() {
                waker.wake();
            }
        }
    }
}
