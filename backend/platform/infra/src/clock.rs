//! Production wall-clock adapter backed by `std::time::SystemTime`.

use pcode_backend_core::Clock;
use std::time::{SystemTime, UNIX_EPOCH};

/// System wall clock implementing [`Clock`].
#[derive(Debug, Default, Clone, Copy)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now_ms(&self) -> u64 {
        let elapsed = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_millis());
        u64::try_from(elapsed).unwrap_or(u64::MAX)
    }
}
