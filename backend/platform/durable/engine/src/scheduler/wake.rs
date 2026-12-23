use std::sync::Mutex;

use pcode_backend_core::MonotonicCounter;
use pcode_durable_core::{SessionError, StorageError, Wake};

use super::OnWakeFn;

#[derive(Debug)]
struct WakeNotifierState {
    ticket: MonotonicCounter,
    highest_accepted_ticket: u64,
    latest_pending: Option<Wake>,
    last_delivered: Option<Wake>,
    delivering: bool,
}

#[derive(Debug)]
pub(super) struct WakeNotifier {
    inner: Mutex<WakeNotifierState>,
}

struct DeliveringGuard<'a> {
    notifier: &'a WakeNotifier,
    disarmed: bool,
}

impl Drop for DeliveringGuard<'_> {
    fn drop(&mut self) {
        if self.disarmed {
            return;
        }
        if let Ok(mut state) = self.notifier.inner.lock() {
            state.delivering = false;
        }
    }
}

impl WakeNotifier {
    pub(super) const fn new() -> Self {
        Self {
            inner: Mutex::new(WakeNotifierState {
                ticket: MonotonicCounter::new(0),
                highest_accepted_ticket: 0,
                latest_pending: None,
                last_delivered: None,
                delivering: false,
            }),
        }
    }

    pub(super) fn next_ticket(&self) -> Result<u64, SessionError> {
        let mut state = self.inner.lock().map_err(|err| {
            SessionError::Storage(StorageError::Backend {
                detail: format!("wake notifier mutex poisoned: {err}"),
            })
        })?;
        state
            .ticket
            .next_id()
            .map_err(|err| SessionError::CounterOverflow {
                detail: format!("wake generation counter overflow: {err}"),
            })
    }

    pub(super) fn publish(
        &self,
        ticket: u64,
        wake: Wake,
        callback: Option<&OnWakeFn>,
    ) -> Result<(), SessionError> {
        {
            let mut state = self.inner.lock().map_err(|err| {
                SessionError::Storage(StorageError::Backend {
                    detail: format!("wake notifier mutex poisoned: {err}"),
                })
            })?;
            if ticket < state.highest_accepted_ticket {
                return Ok(());
            }
            state.highest_accepted_ticket = ticket;
            state.latest_pending = Some(wake);
            if state.delivering {
                return Ok(());
            }
            state.delivering = true;
        }

        let mut guard = DeliveringGuard {
            notifier: self,
            disarmed: false,
        };
        loop {
            let next_wake = {
                let mut state = self.inner.lock().map_err(|err| {
                    SessionError::Storage(StorageError::Backend {
                        detail: format!("wake notifier mutex poisoned: {err}"),
                    })
                })?;
                let Some(candidate) = state.latest_pending.take() else {
                    state.delivering = false;
                    guard.disarmed = true;
                    return Ok(());
                };
                if state.last_delivered == Some(candidate) {
                    continue;
                }
                state.last_delivered = Some(candidate);
                candidate
            };
            if let Some(cb) = callback {
                cb(next_wake);
            }
        }
    }
}
