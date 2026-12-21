//! Deterministic clock port and atomic fake clock for simulation and fast tests.

use std::sync::atomic::{AtomicU64, Ordering};

/// Monotonic wall-clock source expressed in milliseconds since Unix epoch.
pub trait Clock: Send + Sync {
    /// Returns the current timestamp in milliseconds.
    fn now_ms(&self) -> u64;
}

/// Deterministic controllable clock backed by an atomic millisecond counter.
#[derive(Debug)]
pub struct SimClock {
    now_ms: AtomicU64,
}

impl SimClock {
    /// Creates a simulated clock initialized to `start_ms`.
    #[must_use]
    pub const fn new(start_ms: u64) -> Self {
        Self {
            now_ms: AtomicU64::new(start_ms),
        }
    }

    /// Advances the clock forward by `delta_ms` and returns the new timestamp.
    pub fn advance_ms(&self, delta_ms: u64) -> u64 {
        let prev = self.now_ms.fetch_add(delta_ms, Ordering::SeqCst);
        prev.saturating_add(delta_ms)
    }

    /// Sets the clock to an explicit millisecond timestamp.
    pub fn set_ms(&self, timestamp_ms: u64) {
        self.now_ms.store(timestamp_ms, Ordering::SeqCst);
    }
}

impl Clock for SimClock {
    fn now_ms(&self) -> u64 {
        self.now_ms.load(Ordering::SeqCst)
    }
}
