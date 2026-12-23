use pcode_backend_core::MonotonicCounter;
use pcode_delta::{JsonObject, Op, PendingOps};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard};
use tokio::sync::{Notify, mpsc, oneshot};

use crate::watch::{CommitEvent, WatchSender};
use crate::{
    CheckpointFn, CommitPublication, DocumentAddress, DocumentId, DocumentScope, Seq, SessionError,
    SessionOptions, Storage, StorageCounters, StorageError, StorageWrite, TouchKey, WatchEnd,
    WatchFrame,
};

pub(super) const MAX_OUTSTANDING: usize = 256;

pub type CloseListenerFn = Arc<dyn Fn() + Send + Sync>;

#[derive(Debug, Clone)]
pub(super) struct CachedDoc {
    pub(super) address: DocumentAddress,
    pub(super) scope: DocumentScope,
    pub(super) version: u32,
    pub(super) value: Arc<JsonObject>,
    pub(super) deltas_since_base: usize,
    pub(super) retired: bool,
    pub(super) last_accessed_ms: u64,
}

pub(super) struct DeferredDoc {
    pub(super) id: DocumentId,
    pub(super) address: DocumentAddress,
    pub(super) version: u32,
    pub(super) disk_deltas_since_base: usize,
    pub(super) current_value: Arc<JsonObject>,
    pub(super) pending_ops: PendingOps,
    pub(super) checkpoint_when: CheckpointFn,
    pub(super) deadline_ms: u64,
}

pub(super) struct DocWatchUpdate {
    pub(super) address: DocumentAddress,
    pub(super) frame: WatchFrame,
}

pub(super) struct StagedDocChange {
    pub(super) id: DocumentId,
    pub(super) address: DocumentAddress,
    pub(super) scope: DocumentScope,
    pub(super) version: u32,
    pub(super) next_value: Arc<JsonObject>,
    pub(super) ops: Vec<Op>,
    pub(super) deltas_since_base: usize,
    pub(super) checkpoint_when: CheckpointFn,
    pub(super) created_in_same_tx: bool,
}

pub(super) enum StagedAction {
    Direct {
        write: Box<StorageWrite>,
        cache_insert: Option<(DocumentId, CachedDoc)>,
        watch_update: Option<DocWatchUpdate>,
    },
    DocChange(StagedDocChange),
}

pub(super) struct QueuedCommit {
    pub(super) batch_id: u64,
    pub(super) writes: Vec<StorageWrite>,
    pub(super) watch_updates: Vec<DocWatchUpdate>,
    pub(super) done_tx: oneshot::Sender<Result<(), SessionError>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum EngineLifecycle {
    Open,
    Closed,
    Poisoned,
}

pub(super) struct EngineState {
    pub(super) lifecycle: EngineLifecycle,
    pub(super) flusher_running: bool,
    pub(super) deferred_timer_running: bool,
    pub(super) next_batch_id: MonotonicCounter,
    pub(super) next_close_listener_id: MonotonicCounter,
    pub(super) counters: StorageCounters,
    pub(super) pending_batches: VecDeque<QueuedCommit>,
    pub(super) in_flight_keys: BTreeMap<u64, BTreeSet<TouchKey>>,
    pub(super) gate_notify: Arc<Notify>,
    pub(super) deferred_docs: BTreeMap<DocumentId, DeferredDoc>,
    pub(super) deferred_by_addr: BTreeMap<DocumentAddress, DocumentId>,
    pub(super) doc_cache: BTreeMap<DocumentId, CachedDoc>,
    pub(super) doc_watches: BTreeMap<DocumentAddress, Vec<WatchSender>>,
    pub(super) commit_observers: Vec<mpsc::UnboundedSender<CommitEvent>>,
    pub(super) close_listeners: BTreeMap<u64, CloseListenerFn>,
    pub(super) close_listeners_fired: bool,
}

impl EngineState {
    pub(super) const fn is_open(&self) -> bool {
        matches!(self.lifecycle, EngineLifecycle::Open)
    }

    pub(super) const fn is_failed(&self) -> bool {
        matches!(self.lifecycle, EngineLifecycle::Poisoned)
    }

    pub(super) const fn is_closed(&self) -> bool {
        matches!(self.lifecycle, EngineLifecycle::Closed)
    }

    pub(super) fn mark_closed(&mut self) {
        if matches!(self.lifecycle, EngineLifecycle::Open) {
            self.lifecycle = EngineLifecycle::Closed;
        }
    }

    pub(super) fn mark_poisoned(&mut self) {
        self.lifecycle = EngineLifecycle::Poisoned;
    }

    pub(super) fn check_open(&self) -> Result<(), SessionError> {
        match self.lifecycle {
            EngineLifecycle::Open => Ok(()),
            EngineLifecycle::Closed => Err(SessionError::SessionClosed),
            EngineLifecycle::Poisoned => Err(SessionError::SessionFailed),
        }
    }

    pub(super) fn alloc_batch_id(&mut self) -> Result<u64, SessionError> {
        self.next_batch_id
            .next_id()
            .map_err(|err| SessionError::CounterOverflow {
                detail: format!("commit batch id overflow: {err}"),
            })
    }

    pub(super) fn alloc_close_listener_id(&mut self) -> Result<u64, SessionError> {
        self.next_close_listener_id
            .next_id()
            .map_err(|err| SessionError::CounterOverflow {
                detail: format!("close listener id overflow: {err}"),
            })
    }

    pub(super) fn key_is_unpublished(&self, key: &TouchKey) -> bool {
        if self.in_flight_keys.is_empty() {
            return false;
        }
        if matches!(key, TouchKey::All) {
            return true;
        }
        self.in_flight_keys
            .values()
            .any(|keys| keys.contains(key) || keys.contains(&TouchKey::All))
    }

    pub(super) fn notify_doc_watch(&mut self, address: &DocumentAddress, frame: &WatchFrame) {
        if let Some(senders) = self.doc_watches.get_mut(address) {
            senders.retain(|tx| tx.push_frame(frame));
            if senders.is_empty() {
                drop(self.doc_watches.remove(address));
            }
        }
    }

    pub(super) fn notify_commit_observers(&mut self, seq: Seq, writes: Vec<StorageWrite>) {
        let publication = CommitPublication { seq, writes };
        self.commit_observers
            .retain(|tx| tx.send(CommitEvent::Commit(publication.clone())).is_ok());
    }

    pub(super) fn end_all_watchers(&mut self, end: &WatchEnd) {
        for senders in self.doc_watches.values_mut() {
            for tx in senders.drain(..) {
                tx.end(end);
            }
        }
        self.doc_watches.clear();
        for tx in self.commit_observers.drain(..) {
            let _sent = tx.send(CommitEvent::End(end.clone()));
        }
    }

    pub(super) fn take_close_listeners(&mut self) -> Vec<CloseListenerFn> {
        if self.close_listeners_fired {
            return Vec::new();
        }
        self.close_listeners_fired = true;
        std::mem::take(&mut self.close_listeners)
            .into_values()
            .collect()
    }

    pub(super) fn evict_idle_docs(&mut self, now_ms: u64, retention_ms: u64) -> usize {
        if retention_ms == u64::MAX {
            return 0;
        }
        let before = self.doc_cache.len();
        let deferred = &self.deferred_docs;
        let watches = &self.doc_watches;
        self.doc_cache.retain(|doc_id, cached| {
            if deferred.contains_key(doc_id) {
                return true;
            }
            if watches.get(&cached.address).is_some_and(|w| !w.is_empty()) {
                return true;
            }
            now_ms.saturating_sub(cached.last_accessed_ms) < retention_ms
        });
        before.saturating_sub(self.doc_cache.len())
    }
}

pub(super) struct SessionInner {
    pub(super) storage: Arc<dyn Storage>,
    pub(super) options: SessionOptions,
    pub(super) line_lock: tokio::sync::Mutex<()>,
    pub(super) state: Mutex<EngineState>,
    pub(super) flush_notify: Arc<Notify>,
    pub(super) deferred_timer_notify: Arc<Notify>,
}

impl SessionInner {
    pub(super) fn new(
        storage: Arc<dyn Storage>,
        options: SessionOptions,
        counters: StorageCounters,
    ) -> Self {
        Self {
            storage,
            options,
            line_lock: tokio::sync::Mutex::new(()),
            state: Mutex::new(EngineState {
                lifecycle: EngineLifecycle::Open,
                flusher_running: false,
                deferred_timer_running: false,
                next_batch_id: MonotonicCounter::new(0),
                next_close_listener_id: MonotonicCounter::new(0),
                counters,
                pending_batches: VecDeque::new(),
                in_flight_keys: BTreeMap::new(),
                gate_notify: Arc::new(Notify::new()),
                deferred_docs: BTreeMap::new(),
                deferred_by_addr: BTreeMap::new(),
                doc_cache: BTreeMap::new(),
                doc_watches: BTreeMap::new(),
                commit_observers: Vec::new(),
                close_listeners: BTreeMap::new(),
                close_listeners_fired: false,
            }),
            flush_notify: Arc::new(Notify::new()),
            deferred_timer_notify: Arc::new(Notify::new()),
        }
    }

    pub(super) fn lock_state(&self) -> Result<MutexGuard<'_, EngineState>, SessionError> {
        self.state.lock().map_err(|err| {
            SessionError::Storage(StorageError::Backend {
                detail: format!("session engine mutex poisoned: {err}"),
            })
        })
    }

    pub(super) fn check_open(&self) -> Result<(), SessionError> {
        let guard = self.lock_state()?;
        guard.check_open()
    }

    pub(super) async fn wait_for_key(&self, key: &TouchKey) -> Result<(), SessionError> {
        let notify = {
            let guard = self.lock_state()?;
            Arc::clone(&guard.gate_notify)
        };
        loop {
            let notified = notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let guard = self.lock_state()?;
                guard.check_open()?;
                if !guard.key_is_unpublished(key) {
                    return Ok(());
                }
            }
            notified.await;
        }
    }

    pub(super) async fn wait_for_capacity(&self) -> Result<(), SessionError> {
        let notify = {
            let guard = self.lock_state()?;
            Arc::clone(&guard.gate_notify)
        };
        loop {
            let notified = notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let guard = self.lock_state()?;
                guard.check_open()?;
                if guard.in_flight_keys.len() < MAX_OUTSTANDING {
                    return Ok(());
                }
            }
            notified.await;
        }
    }

    pub(super) async fn wait_for_all_published(&self) -> Result<(), SessionError> {
        let notify = {
            let guard = self.lock_state()?;
            Arc::clone(&guard.gate_notify)
        };
        loop {
            let notified = notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let guard = self.lock_state()?;
                if guard.is_failed() {
                    return Err(SessionError::SessionFailed);
                }
                if guard.in_flight_keys.is_empty() {
                    return Ok(());
                }
            }
            notified.await;
        }
    }

    pub(super) async fn run_storage<T, F>(&self, f: F) -> Result<T, SessionError>
    where
        T: Send + 'static,
        F: FnOnce(&dyn Storage) -> Result<T, StorageError> + Send + 'static,
    {
        let storage = Arc::clone(&self.storage);
        tokio::task::spawn_blocking(move || f(storage.as_ref()))
            .await
            .map_err(|err| {
                SessionError::Storage(StorageError::Backend {
                    detail: format!("storage read task panicked: {err}"),
                })
            })?
            .map_err(SessionError::from)
    }
}
