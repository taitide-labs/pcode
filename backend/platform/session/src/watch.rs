//! Document watches with `PendingOps` folding and stored-commit observations (`spec.md §9.1`).

use pcode_delta::{JsonObject, Op};
use std::sync::Arc;
use tokio::sync::mpsc;

use crate::{Seq, StorageWrite};

/// Terminal reason a watch or commit observation ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WatchEnd {
    /// Explicitly stopped by caller.
    Stopped,
    /// Owner ended (session closed or task-scoped document's task terminated).
    Ended,
    /// Session failed fatally.
    Failed { detail: String },
}

/// One coalesced delivery frame emitted by a [`DocumentWatch`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WatchFrame {
    /// Latest immutable document revision value.
    pub value: Arc<JsonObject>,
    /// Folded delta operations transforming the previous delivered revision into `value`.
    pub ops: Vec<Op>,
    /// True if the watched incarnation retired since the previous frame.
    pub retired: bool,
}

/// Buffered incremental subscription to a document address.
#[derive(Debug)]
pub struct DocumentWatch {
    current: Arc<JsonObject>,
    rx: mpsc::UnboundedReceiver<WatchEvent>,
    ended: Option<WatchEnd>,
}

#[derive(Debug)]
pub(crate) enum WatchEvent {
    Frame(WatchFrame),
    End(WatchEnd),
}

impl DocumentWatch {
    pub(crate) fn new(initial: Arc<JsonObject>, rx: mpsc::UnboundedReceiver<WatchEvent>) -> Self {
        Self {
            current: initial,
            rx,
            ended: None,
        }
    }

    /// Returns the immutable revision captured at acquisition or the last delivered frame.
    #[must_use]
    pub fn value(&self) -> &Arc<JsonObject> {
        &self.current
    }

    /// Waits for the next coalesced frame, or returns `Err(WatchEnd)` once terminated.
    pub async fn next_frame(&mut self) -> Result<WatchFrame, WatchEnd> {
        if let Some(end) = &self.ended {
            return Err(end.clone());
        }
        match self.rx.recv().await {
            Some(WatchEvent::Frame(frame)) => {
                self.current = Arc::clone(&frame.value);
                Ok(frame)
            }
            Some(WatchEvent::End(end)) => {
                self.ended = Some(end.clone());
                Err(end)
            }
            None => {
                self.ended = Some(WatchEnd::Ended);
                Err(WatchEnd::Ended)
            }
        }
    }

    /// Non-blocking poll for the next already-buffered frame without awaiting.
    pub fn try_next_frame(&mut self) -> Option<Result<WatchFrame, WatchEnd>> {
        if let Some(end) = &self.ended {
            return Some(Err(end.clone()));
        }
        match self.rx.try_recv() {
            Ok(WatchEvent::Frame(frame)) => {
                self.current = Arc::clone(&frame.value);
                Some(Ok(frame))
            }
            Ok(WatchEvent::End(end)) => {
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

    /// Idempotently closes this watch receiver.
    pub fn stop(&mut self) -> WatchEnd {
        self.rx.close();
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

/// Subscription to stored commits in line order (`spec.md §4`).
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
