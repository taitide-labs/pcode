use std::sync::atomic::{AtomicU64, Ordering};

pub trait Clock: Send + Sync {
    fn now_ms(&self) -> u64;
}

#[derive(Debug)]
pub struct SimClock {
    now_ms: AtomicU64,
}

impl SimClock {
    #[must_use]
    pub const fn new(start_ms: u64) -> Self {
        Self {
            now_ms: AtomicU64::new(start_ms),
        }
    }

    pub fn advance_ms(&self, delta_ms: u64) -> u64 {
        let prev = self
            .now_ms
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |cur| {
                Some(cur.saturating_add(delta_ms))
            })
            .unwrap_or(u64::MAX);
        prev.saturating_add(delta_ms)
    }

    pub fn set_ms(&self, timestamp_ms: u64) {
        self.now_ms.store(timestamp_ms, Ordering::SeqCst);
    }
}

impl Clock for SimClock {
    fn now_ms(&self) -> u64 {
        self.now_ms.load(Ordering::SeqCst)
    }
}

#[cfg(kani)]
mod kani_proofs {
    use super::{Clock, SimClock};

    #[kani::proof]
    fn sim_clock_advance_is_monotonic_and_matches_stored_value() {
        let start: u64 = kani::any();
        let delta: u64 = kani::any();
        let clock = SimClock::new(start);
        let returned = clock.advance_ms(delta);
        let stored = clock.now_ms();
        assert_eq!(returned, stored);
        assert!(stored >= start);
        assert_eq!(stored, start.saturating_add(delta));
    }
}
