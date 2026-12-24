use pcode_delta::{JsonObject, JsonValue, Op, PendingOps, PendingTake};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::{Notify, mpsc};

use crate::{Seq, StorageWrite};

pub(crate) const OBSERVER_CHANNEL_CAPACITY: usize = 256;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WatchEnd {
    Stopped,
    Ended,
    Lagged,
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
struct ObserverSharedState {
    lagged: AtomicBool,
    end: Mutex<Option<WatchEnd>>,
}

#[derive(Debug)]
pub(crate) enum CommitEvent {
    Commit(Arc<CommitPublication>),
    End(WatchEnd),
}

#[derive(Debug)]
pub(crate) struct ObserverSender {
    tx: mpsc::Sender<CommitEvent>,
    shared: Arc<ObserverSharedState>,
}

impl ObserverSender {
    pub(crate) fn try_send_commit(&self, publication: Arc<CommitPublication>) -> bool {
        match self.tx.try_send(CommitEvent::Commit(publication)) {
            Ok(()) => true,
            Err(mpsc::error::TrySendError::Full(_)) => {
                self.shared.lagged.store(true, Ordering::Release);
                if let Ok(mut guard) = self.shared.end.lock()
                    && guard.is_none()
                {
                    *guard = Some(WatchEnd::Lagged);
                }
                false
            }
            Err(mpsc::error::TrySendError::Closed(_)) => false,
        }
    }

    pub(crate) fn end(self, end: &WatchEnd) {
        if let Ok(mut guard) = self.shared.end.lock()
            && guard.is_none()
        {
            *guard = Some(end.clone());
        }
        let _sent = self.tx.try_send(CommitEvent::End(end.clone()));
    }
}

#[derive(Debug)]
pub struct CommitObservation {
    rx: mpsc::Receiver<CommitEvent>,
    shared: Arc<ObserverSharedState>,
    ended: Option<WatchEnd>,
}

impl CommitObservation {
    pub(crate) fn channel() -> (ObserverSender, Self) {
        let (tx, rx) = mpsc::channel(OBSERVER_CHANNEL_CAPACITY);
        let shared = Arc::new(ObserverSharedState {
            lagged: AtomicBool::new(false),
            end: Mutex::new(None),
        });
        let sender = ObserverSender {
            tx,
            shared: Arc::clone(&shared),
        };
        let obs = Self {
            rx,
            shared,
            ended: None,
        };
        (sender, obs)
    }

    fn resolve_disconnected(&mut self) -> WatchEnd {
        let end = self
            .shared
            .end
            .lock()
            .ok()
            .and_then(|guard| guard.clone())
            .unwrap_or(WatchEnd::Ended);
        self.ended = Some(end.clone());
        end
    }

    fn check_lagged(&mut self) -> Option<WatchEnd> {
        if self.shared.lagged.load(Ordering::Acquire) {
            self.rx.close();
            self.ended = Some(WatchEnd::Lagged);
            return Some(WatchEnd::Lagged);
        }
        None
    }

    pub async fn next_commit(&mut self) -> Result<Arc<CommitPublication>, WatchEnd> {
        if let Some(end) = &self.ended {
            return Err(end.clone());
        }
        if let Some(lag) = self.check_lagged() {
            return Err(lag);
        }
        match self.rx.recv().await {
            Some(CommitEvent::Commit(pub_item)) => {
                if let Some(lag) = self.check_lagged() {
                    return Err(lag);
                }
                Ok(pub_item)
            }
            Some(CommitEvent::End(end)) => {
                self.ended = Some(end.clone());
                Err(end)
            }
            None => Err(self.resolve_disconnected()),
        }
    }

    pub fn try_next_commit(&mut self) -> Option<Result<Arc<CommitPublication>, WatchEnd>> {
        if let Some(end) = &self.ended {
            return Some(Err(end.clone()));
        }
        if let Some(lag) = self.check_lagged() {
            return Some(Err(lag));
        }
        match self.rx.try_recv() {
            Ok(CommitEvent::Commit(pub_item)) => {
                if let Some(lag) = self.check_lagged() {
                    return Some(Err(lag));
                }
                Some(Ok(pub_item))
            }
            Ok(CommitEvent::End(end)) => {
                self.ended = Some(end.clone());
                Some(Err(end))
            }
            Err(mpsc::error::TryRecvError::Empty) => None,
            Err(mpsc::error::TryRecvError::Disconnected) => Some(Err(self.resolve_disconnected())),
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
