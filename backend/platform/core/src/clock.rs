use std::collections::BTreeMap;
use std::future::ready;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use pcode_contracts_core::BoxFuture;
use tokio::sync::oneshot;

use crate::MonotonicCounter;

pub trait Clock: Send + Sync {
    fn now_ms(&self) -> u64;

    fn sleep_until(&self, deadline_ms: u64) -> BoxFuture<'_, ()>;
}

#[derive(Debug)]
struct SimClockWaiters {
    next_id: MonotonicCounter,
    pending: BTreeMap<(u64, u64), oneshot::Sender<()>>,
}

#[derive(Debug)]
pub struct SimClock {
    now_ms: AtomicU64,
    waiter_count: AtomicUsize,
    waiters: Mutex<SimClockWaiters>,
}

struct WaiterCleanupGuard<'a> {
    clock: &'a SimClock,
    key: (u64, u64),
    armed: bool,
}

impl Drop for WaiterCleanupGuard<'_> {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        if let Ok(mut guard) = self.clock.waiters.lock()
            && guard.pending.remove(&self.key).is_some()
        {
            self.clock.waiter_count.fetch_sub(1, Ordering::SeqCst);
        }
    }
}

impl SimClock {
    #[must_use]
    pub const fn new(start_ms: u64) -> Self {
        Self {
            now_ms: AtomicU64::new(start_ms),
            waiter_count: AtomicUsize::new(0),
            waiters: Mutex::new(SimClockWaiters {
                next_id: MonotonicCounter::new(0),
                pending: BTreeMap::new(),
            }),
        }
    }

    pub fn advance_ms(&self, delta_ms: u64) -> u64 {
        let mut cur = self.now_ms.load(Ordering::SeqCst);
        let next = loop {
            let candidate = cur.saturating_add(delta_ms);
            match self
                .now_ms
                .compare_exchange(cur, candidate, Ordering::SeqCst, Ordering::SeqCst)
            {
                Ok(_) => break candidate,
                Err(actual) => cur = actual,
            }
        };
        self.wake_due_waiters(next);
        next
    }

    pub fn advance_to_ms(&self, target_ms: u64) -> u64 {
        let mut cur = self.now_ms.load(Ordering::SeqCst);
        let next = loop {
            let candidate = cur.max(target_ms);
            match self
                .now_ms
                .compare_exchange(cur, candidate, Ordering::SeqCst, Ordering::SeqCst)
            {
                Ok(_) => break candidate,
                Err(actual) => cur = actual,
            }
        };
        self.wake_due_waiters(next);
        next
    }

    fn wake_due_waiters(&self, now_ms: u64) {
        if self.waiter_count.load(Ordering::SeqCst) == 0 {
            return;
        }
        let due_senders: Vec<oneshot::Sender<()>> = {
            let Ok(mut guard) = self.waiters.lock() else {
                return;
            };
            let mut due_keys = Vec::new();
            for &(deadline, id) in guard.pending.keys() {
                if deadline <= now_ms {
                    due_keys.push((deadline, id));
                } else {
                    break;
                }
            }
            let mut senders = Vec::with_capacity(due_keys.len());
            for key in due_keys {
                if let Some(tx) = guard.pending.remove(&key) {
                    senders.push(tx);
                }
            }
            if !senders.is_empty() {
                self.waiter_count.fetch_sub(senders.len(), Ordering::SeqCst);
            }
            senders
        };
        for tx in due_senders {
            let _sent = tx.send(());
        }
    }
}

impl Clock for SimClock {
    fn now_ms(&self) -> u64 {
        self.now_ms.load(Ordering::SeqCst)
    }

    fn sleep_until(&self, deadline_ms: u64) -> BoxFuture<'_, ()> {
        if self.now_ms.load(Ordering::SeqCst) >= deadline_ms {
            return Box::pin(ready(()));
        }
        let registered = {
            let Ok(mut guard) = self.waiters.lock() else {
                return Box::pin(ready(()));
            };
            self.waiter_count.fetch_add(1, Ordering::SeqCst);
            if self.now_ms.load(Ordering::SeqCst) >= deadline_ms {
                self.waiter_count.fetch_sub(1, Ordering::SeqCst);
                return Box::pin(ready(()));
            }
            let Ok(id) = guard.next_id.next_id() else {
                self.waiter_count.fetch_sub(1, Ordering::SeqCst);
                return Box::pin(ready(()));
            };
            let (tx, rx) = oneshot::channel();
            let key = (deadline_ms, id);
            guard.pending.insert(key, tx);
            (key, rx)
        };
        Box::pin(async move {
            let (key, rx) = registered;
            let mut cleanup = WaiterCleanupGuard {
                clock: self,
                key,
                armed: true,
            };
            let _received = rx.await;
            cleanup.armed = false;
        })
    }
}
