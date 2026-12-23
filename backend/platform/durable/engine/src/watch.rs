use pcode_delta::{JsonObject, JsonValue, Op, PendingOps, PendingTake};
use std::sync::{Arc, Mutex};
use tokio::sync::{Notify, mpsc};

use crate::{Seq, StorageWrite};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WatchEnd {
    Stopped,
    Ended,
    Failed { detail: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WatchFrame {
    pub value: Arc<JsonObject>,
    pub ops: Vec<Op>,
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

    #[must_use]
    pub fn value(&self) -> &JsonObject {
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

    pub fn try_next_frame(&mut self) -> Option<Result<WatchFrame, WatchEnd>> {
        self.drain_one()
    }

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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitPublication {
    pub seq: Seq,
    pub writes: Vec<StorageWrite>,
}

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

    pub fn try_next_commit(&mut self) -> Option<Result<CommitPublication, WatchEnd>> {
        if let Some(end) = &self.ended {
            return Some(Err(end.clone()));
        }
        match self.rx.try_recv() {
            Ok(CommitEvent::Commit(pub_item)) => Some(Ok(pub_item)),
            Ok(CommitEvent::End(end)) => {
                self.ended = Some(end.clone());
                Some(Err(end))
            }
            Err(mpsc::error::TryRecvError::Empty) => None,
            Err(mpsc::error::TryRecvError::Disconnected) => {
                self.ended = Some(WatchEnd::Ended);
                Some(Err(WatchEnd::Ended))
            }
        }
    }

    pub fn detach(&mut self) {
        self.rx.close();
        self.ended = Some(WatchEnd::Stopped);
    }
}

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<DocumentWatch>();
    assert_send_sync::<CommitObservation>();
};
