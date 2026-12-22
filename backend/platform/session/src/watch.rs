//! Buffered, PendingOps-coalesced document watches and line-order commit observers.

use pcode_delta::{JsonObject, JsonValue, Op, PendingOps, PendingTake};
use std::sync::{Arc, Mutex};
use tokio::sync::{Notify, mpsc};

use crate::{Seq, StorageWrite};

/// Terminal reason closing a [`DocumentWatch`] or [`CommitObservation`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WatchEnd {
    /// Consumer explicitly called `stop` / `detach`.
    Stopped,
    /// Underlying Session closed normally.
    Ended,
    /// Underlying Session failed fatally.
    Failed { detail: String },
}

/// One coalesced delivery frame emitted by a [`DocumentWatch`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WatchFrame {
    /// Latest immutable document snapshot after all coalesced ops.
    pub value: Arc<JsonObject>,
    /// Coalesced leaf ops (or a single `ReplaceRoot` after `MAX_PENDING_OPS` overflow).
    pub ops: Vec<Op>,
    /// True if the watched document incarnation retired since the previous frame.
    pub retired: bool,
}

#[derive(Debug)]
struct WatchShared {
    latest: Arc<JsonObject>,
    pending: PendingOps,
    dirty: bool,
    retired: bool,
    ended: Option<WatchEnd>,
    stopped: bool,
}

#[derive(Debug, Clone)]
pub(crate) struct WatchSender {
    shared: Arc<Mutex<WatchShared>>,
    notify: Arc<Notify>,
}

impl WatchSender {
    pub(crate) fn push_frame(&self, frame: &WatchFrame) -> bool {
        let Ok(mut guard) = self.shared.lock() else {
            return false;
        };
        if guard.stopped || guard.ended.is_some() {
            return false;
        }
        guard.pending.push(&frame.ops);
        guard.latest = Arc::clone(&frame.value);
        guard.retired |= frame.retired;
        guard.dirty = true;
        drop(guard);
        self.notify.notify_one();
        true
    }

    pub(crate) fn end(&self, end: &WatchEnd) {
        if let Ok(mut guard) = self.shared.lock()
            && guard.ended.is_none()
        {
            guard.ended = Some(end.clone());
        }
        self.notify.notify_waiters();
    }
}

/// Buffered incremental subscription to a document address with `PendingOps` coalescing.
#[derive(Debug)]
pub struct DocumentWatch {
    current: Arc<JsonObject>,
    shared: Arc<Mutex<WatchShared>>,
    notify: Arc<Notify>,
    ended: Option<WatchEnd>,
}

impl DocumentWatch {
    pub(crate) fn channel(initial: Arc<JsonObject>) -> (WatchSender, Self) {
        let shared = Arc::new(Mutex::new(WatchShared {
            latest: Arc::clone(&initial),
            pending: PendingOps::new(),
            dirty: false,
            retired: false,
            ended: None,
            stopped: false,
        }));
        let notify = Arc::new(Notify::new());
        let sender = WatchSender {
            shared: Arc::clone(&shared),
            notify: Arc::clone(&notify),
        };
        let watch = Self {
            current: initial,
            shared,
            notify,
            ended: None,
        };
        (sender, watch)
    }

    /// Returns the immutable revision captured at acquisition or the last delivered frame.
    #[must_use]
    pub fn value(&self) -> &Arc<JsonObject> {
        &self.current
    }

    fn drain_one(&mut self) -> Option<Result<WatchFrame, WatchEnd>> {
        if let Some(end) = &self.ended {
            return Some(Err(end.clone()));
        }
        let Ok(mut guard) = self.shared.lock() else {
            self.ended = Some(WatchEnd::Ended);
            return Some(Err(WatchEnd::Ended));
        };
        if guard.dirty {
            let value = Arc::clone(&guard.latest);
            let ops = match guard.pending.take() {
                PendingTake::Ops(ops) => ops,
                PendingTake::Replace => {
                    vec![Op::ReplaceRoot(JsonValue::Object((*value).clone()))]
                }
            };
            let retired = guard.retired;
            guard.dirty = false;
            guard.retired = false;
            drop(guard);
            self.current = Arc::clone(&value);
            return Some(Ok(WatchFrame {
                value,
                ops,
                retired,
            }));
        }
        if let Some(end) = guard.ended.clone() {
            drop(guard);
            self.ended = Some(end.clone());
            return Some(Err(end));
        }
        None
    }

    /// Waits for the next coalesced frame, or returns `Err(WatchEnd)` once terminated.
    pub async fn next_frame(&mut self) -> Result<WatchFrame, WatchEnd> {
        let notify = Arc::clone(&self.notify);
        loop {
            let notified = notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if let Some(item) = self.drain_one() {
                return item;
            }
            notified.await;
        }
    }

    /// Non-blocking poll for the next already-buffered coalesced frame without awaiting.
    pub fn try_next_frame(&mut self) -> Option<Result<WatchFrame, WatchEnd>> {
        self.drain_one()
    }

    /// Idempotently closes this watch receiver.
    pub fn stop(&mut self) -> WatchEnd {
        if let Ok(mut guard) = self.shared.lock() {
            guard.stopped = true;
            if guard.ended.is_none() {
                guard.ended = Some(WatchEnd::Stopped);
            }
        }
        self.notify.notify_waiters();
        if let Some(end) = &self.ended {
            return end.clone();
        }
        self.ended = Some(WatchEnd::Stopped);
        WatchEnd::Stopped
    }
}

/// One stored commit published in line order to [`CommitObservation`] consumers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitPublication {
    /// Assigned strictly monotonic commit sequence number.
    pub seq: Seq,
    /// Exact writes stored by this commit transaction.
    pub writes: Vec<StorageWrite>,
}

/// Subscription to stored commits in line order.
#[derive(Debug)]
pub struct CommitObservation {
    rx: mpsc::UnboundedReceiver<CommitEvent>,
    ended: Option<WatchEnd>,
}

#[derive(Debug)]
pub(crate) enum CommitEvent {
    Commit(CommitPublication),
    End(WatchEnd),
}

impl CommitObservation {
    pub(crate) fn new(rx: mpsc::UnboundedReceiver<CommitEvent>) -> Self {
        Self { rx, ended: None }
    }

    /// Receives the next stored commit publication or returns `Err(WatchEnd)` once ended.
    pub async fn next_commit(&mut self) -> Result<CommitPublication, WatchEnd> {
        if let Some(end) = &self.ended {
            return Err(end.clone());
        }
        match self.rx.recv().await {
            Some(CommitEvent::Commit(pub_item)) => Ok(pub_item),
            Some(CommitEvent::End(end)) => {
                self.ended = Some(end.clone());
                Err(end)
            }
            None => {
                self.ended = Some(WatchEnd::Ended);
                Err(WatchEnd::Ended)
            }
        }
    }

    /// Detaches this commit observer.
    pub fn detach(&mut self) {
        self.rx.close();
        self.ended = Some(WatchEnd::Stopped);
    }
}
