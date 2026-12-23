use std::time::{Duration, SystemTime, UNIX_EPOCH};

use pcode_backend_core::Clock;
use pcode_contracts_core::BoxFuture;

#[derive(Debug, Default, Clone, Copy)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now_ms(&self) -> u64 {
        let elapsed = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_millis());
        u64::try_from(elapsed).unwrap_or(u64::MAX)
    }

    fn sleep_until(&self, deadline_ms: u64) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            loop {
                let now = self.now_ms();
                if now >= deadline_ms {
                    return;
                }
                let remaining = deadline_ms.saturating_sub(now);
                tokio::time::sleep(Duration::from_millis(remaining)).await;
            }
        })
    }
}
