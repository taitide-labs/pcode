use arc_swap::ArcSwap;
use pcode_backend_core::MonotonicCounter;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use tokio::sync::{Notify, mpsc};

use crate::events::{DurableEvent, DurableEventSink, emit_durable_event};
use crate::watch::{ObserverSender, WatchSender};
use crate::{
    CommitPublication, DocumentAddress, Seq, SessionError, SessionOptions, Storage, StorageError,
    StorageWrite, WatchEnd, WatchFrame,
};

use super::super::actor::ActorMsg;
use super::{LIFECYCLE_CLOSED, LIFECYCLE_OPEN, LIFECYCLE_POISONED, PublishedSnapshot};

pub type CloseListenerFn = Arc<dyn Fn() + Send + Sync>;

pub(in super::super) struct CloseRegistry {
    next_id: MonotonicCounter,
    listeners: BTreeMap<u64, CloseListenerFn>,
    fired: bool,
}

impl CloseRegistry {
    pub(super) const fn new() -> Self {
        Self {
            next_id: MonotonicCounter::new(0),
            listeners: BTreeMap::new(),
            fired: false,
        }
    }

    pub(in super::super) fn subscribe(
        &mut self,
        listener: CloseListenerFn,
    ) -> Result<Result<u64, CloseListenerFn>, SessionError> {
        if self.fired {
            return Ok(Err(listener));
        }
        let id = self
            .next_id
            .next_id()
            .map_err(|err| SessionError::CounterOverflow {
                detail: format!("close listener id overflow: {err}"),
            })?;
        self.listeners.insert(id, listener);
        Ok(Ok(id))
    }

    pub(in super::super) fn unsubscribe(&mut self, id: u64) {
        drop(self.listeners.remove(&id));
    }

    pub(super) fn take_listeners(&mut self) -> Vec<CloseListenerFn> {
        if self.fired {
            return Vec::new();
        }
        self.fired = true;
        std::mem::take(&mut self.listeners).into_values().collect()
    }
}

pub(in super::super) struct WatchRegistry {
    watches: BTreeMap<DocumentAddress, Vec<WatchSender>>,
    ended: Option<WatchEnd>,
}

impl WatchRegistry {
    pub(super) const fn new() -> Self {
        Self {
            watches: BTreeMap::new(),
            ended: None,
        }
    }

    pub(in super::super) fn register(&mut self, address: DocumentAddress, sender: WatchSender) {
        if let Some(end) = &self.ended {
            sender.end(end);
            return;
        }
        self.watches.entry(address).or_default().push(sender);
    }

    pub(in super::super) fn notify(&mut self, address: &DocumentAddress, frame: &WatchFrame) {
        if let Some(senders) = self.watches.get_mut(address) {
            senders.retain(|tx| tx.push_frame(frame));
            if senders.is_empty() {
                drop(self.watches.remove(address));
            }
        }
    }

    pub(in super::super) fn watched_addresses(&self) -> BTreeSet<DocumentAddress> {
        self.watches
            .iter()
            .filter(|&(_, senders)| !senders.is_empty())
            .map(|(addr, _)| addr.clone())
            .collect()
    }

    pub(in super::super) fn end_all(&mut self, end: &WatchEnd) {
        if self.ended.is_some() {
            return;
        }
        self.ended = Some(end.clone());
        for senders in self.watches.values_mut() {
            for tx in senders.drain(..) {
                tx.end(end);
            }
        }
        self.watches.clear();
    }
}

pub(in super::super) struct ObserverRegistry {
    observers: Vec<ObserverSender>,
    ended: Option<WatchEnd>,
}

impl ObserverRegistry {
    pub(super) const fn new() -> Self {
        Self {
            observers: Vec::new(),
            ended: None,
        }
    }

    pub(in super::super) fn register(&mut self, sender: ObserverSender) {
        if let Some(end) = &self.ended {
            sender.end(end);
            return;
        }
        self.observers.push(sender);
    }

    pub(in super::super) fn notify(&mut self, seq: Seq, writes: Vec<StorageWrite>) {
        if self.observers.is_empty() {
            return;
        }
        let publication = Arc::new(CommitPublication { seq, writes });
        self.observers
            .retain(|sender| sender.try_send_commit(Arc::clone(&publication)));
    }

    pub(in super::super) fn end_all(&mut self, end: &WatchEnd) {
        if self.ended.is_some() {
            return;
        }
        self.ended = Some(end.clone());
        for sender in self.observers.drain(..) {
            sender.end(end);
        }
    }
}

pub(in super::super) struct SessionShared {
    pub(in super::super) storage: Arc<dyn Storage>,
    pub(in super::super) options: SessionOptions,
    pub(in super::super) published: ArcSwap<PublishedSnapshot>,
    pub(in super::super) lifecycle: AtomicU8,
    pub(in super::super) cached_doc_count: AtomicUsize,
    pub(in super::super) deferred_earliest_ms: AtomicU64,
    pub(in super::super) deferred_timer_running: AtomicBool,
    pub(in super::super) deferred_timer_notify: Arc<Notify>,
    pub(in super::super) runtime_handle: std::sync::OnceLock<tokio::runtime::Handle>,
    close_listeners_fired: AtomicBool,
    event_sink: Mutex<Option<Arc<dyn DurableEventSink>>>,
    pub(in super::super) close_registry: Mutex<CloseRegistry>,
    pub(in super::super) watch_registry: Mutex<WatchRegistry>,
    pub(in super::super) observer_registry: Mutex<ObserverRegistry>,
}

impl SessionShared {
    pub(in super::super) fn new(
        storage: Arc<dyn Storage>,
        options: SessionOptions,
        initial_snapshot: PublishedSnapshot,
        initial_cached_docs: usize,
    ) -> Self {
        Self {
            storage,
            options,
            published: ArcSwap::from_pointee(initial_snapshot),
            lifecycle: AtomicU8::new(LIFECYCLE_OPEN),
            cached_doc_count: AtomicUsize::new(initial_cached_docs),
            deferred_earliest_ms: AtomicU64::new(u64::MAX),
            deferred_timer_running: AtomicBool::new(false),
            deferred_timer_notify: Arc::new(Notify::new()),
            runtime_handle: std::sync::OnceLock::new(),
            close_listeners_fired: AtomicBool::new(false),
            event_sink: Mutex::new(None),
            close_registry: Mutex::new(CloseRegistry::new()),
            watch_registry: Mutex::new(WatchRegistry::new()),
            observer_registry: Mutex::new(ObserverRegistry::new()),
        }
    }

    pub(in super::super) fn check_open(&self) -> Result<(), SessionError> {
        match self.lifecycle.load(Ordering::Acquire) {
            LIFECYCLE_OPEN => Ok(()),
            LIFECYCLE_CLOSED => Err(SessionError::SessionClosed),
            _ => Err(SessionError::SessionFailed),
        }
    }

    pub(in super::super) fn is_open(&self) -> bool {
        self.lifecycle.load(Ordering::Acquire) == LIFECYCLE_OPEN
    }

    pub(in super::super) fn is_failed(&self) -> bool {
        self.lifecycle.load(Ordering::Acquire) == LIFECYCLE_POISONED
    }

    pub(in super::super) fn is_closed(&self) -> bool {
        self.lifecycle.load(Ordering::Acquire) == LIFECYCLE_CLOSED
    }

    pub(in super::super) fn mark_closed(&self) {
        let _prev = self.lifecycle.compare_exchange(
            LIFECYCLE_OPEN,
            LIFECYCLE_CLOSED,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }

    pub(in super::super) fn mark_poisoned(&self) {
        self.lifecycle.store(LIFECYCLE_POISONED, Ordering::Release);
    }

    pub(in super::super) fn lock_close(
        &self,
    ) -> Result<MutexGuard<'_, CloseRegistry>, SessionError> {
        self.close_registry.lock().map_err(|err| {
            SessionError::Storage(StorageError::Backend {
                detail: format!("close registry mutex poisoned: {err}"),
            })
        })
    }

    pub(in super::super) fn lock_watches(
        &self,
    ) -> Result<MutexGuard<'_, WatchRegistry>, SessionError> {
        self.watch_registry.lock().map_err(|err| {
            SessionError::Storage(StorageError::Backend {
                detail: format!("watch registry mutex poisoned: {err}"),
            })
        })
    }

    pub(in super::super) fn watched_addresses(
        &self,
    ) -> Result<BTreeSet<DocumentAddress>, SessionError> {
        Ok(self.lock_watches()?.watched_addresses())
    }

    pub(in super::super) fn lock_observers(
        &self,
    ) -> Result<MutexGuard<'_, ObserverRegistry>, SessionError> {
        self.observer_registry.lock().map_err(|err| {
            SessionError::Storage(StorageError::Backend {
                detail: format!("observer registry mutex poisoned: {err}"),
            })
        })
    }

    pub(in super::super) fn fire_close_listeners(&self) {
        if self.close_listeners_fired.swap(true, Ordering::AcqRel) {
            return;
        }
        let listeners = self
            .close_registry
            .lock()
            .map_or_else(|_| Vec::new(), |mut guard| guard.take_listeners());
        for listener in listeners {
            listener();
        }
    }

    pub(in super::super) fn set_event_sink(&self, sink: Option<Arc<dyn DurableEventSink>>) {
        if let Ok(mut guard) = self.event_sink.lock() {
            *guard = sink;
        }
    }

    pub(in super::super) fn emit_event(&self, event: DurableEvent) {
        let sink = self.event_sink.lock().ok().and_then(|guard| guard.clone());
        emit_durable_event(sink.as_ref(), event);
    }

    pub(in super::super) async fn run_storage<T, F>(&self, f: F) -> Result<T, SessionError>
    where
        T: Send + 'static,
        F: FnOnce(&dyn Storage) -> Result<T, StorageError> + Send + 'static,
    {
        let storage = Arc::clone(&self.storage);
        let result = tokio::task::spawn_blocking(move || f(storage.as_ref()))
            .await
            .map_err(|err| {
                SessionError::Storage(StorageError::Backend {
                    detail: format!("storage read task panicked: {err}"),
                })
            })?;
        match result {
            Ok(value) => Ok(value),
            Err(err) => {
                self.emit_event(DurableEvent::StorageFailed {
                    operation: "read".to_owned(),
                    detail: err.to_string(),
                });
                Err(SessionError::from(err))
            }
        }
    }
}

pub(in super::super) struct SessionInner {
    pub(in super::super) shared: Arc<SessionShared>,
    pub(in super::super) actor_tx: mpsc::Sender<ActorMsg>,
}

impl SessionInner {
    pub(in super::super) const fn new(
        shared: Arc<SessionShared>,
        actor_tx: mpsc::Sender<ActorMsg>,
    ) -> Self {
        Self { shared, actor_tx }
    }
}
