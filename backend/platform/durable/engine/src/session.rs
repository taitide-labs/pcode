mod actor;
mod queries;
mod state;
mod tx;

use crate::{
    ActiveTaskGraph, CommitObservation, DocumentAddress, DocumentPoint, DocumentWatch,
    SessionError, Storage,
};
use pcode_backend_core::Clock;
use pcode_delta::JsonObject;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use tokio::sync::{mpsc, oneshot};

use self::actor::{
    ActorMsg, CheckedCommitJob, ClosureCommitJob, ClosureReadAndObserveJob, spawn_commit_actor,
};
pub use self::state::CloseListenerFn;
use self::state::{MAX_OUTSTANDING, PublishedSnapshot, SessionInner, SessionShared, WorkingSet};
pub use self::tx::{CommitDecision, DocChange, ReadTx, WriteTx};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Persistence {
    #[default]
    Immediate,
    Deferred {
        within_ms: u64,
    },
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CommitOptions {
    pub persistence: Persistence,
}

pub struct SessionOptions {
    pub clock: Arc<dyn Clock>,
    pub read_only: bool,
    pub document_retention_ms: u64,
    pub default_persist_within_ms: u64,
}

impl std::fmt::Debug for SessionOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionOptions")
            .field("read_only", &self.read_only)
            .field("document_retention_ms", &self.document_retention_ms)
            .field("default_persist_within_ms", &self.default_persist_within_ms)
            .finish_non_exhaustive()
    }
}

#[derive(Clone)]
pub struct Session {
    inner: Arc<SessionInner>,
}

impl std::fmt::Debug for Session {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Session")
            .field("options", &self.inner.shared.options)
            .finish_non_exhaustive()
    }
}

struct DeferredTimerGuard {
    shared: Arc<SessionShared>,
    disarmed: bool,
}

impl DeferredTimerGuard {
    const fn new(shared: Arc<SessionShared>) -> Self {
        Self {
            shared,
            disarmed: false,
        }
    }

    const fn disarm(&mut self) {
        self.disarmed = true;
    }
}

impl Drop for DeferredTimerGuard {
    fn drop(&mut self) {
        if self.disarmed {
            return;
        }
        self.shared
            .deferred_timer_running
            .store(false, Ordering::Release);
    }
}

fn ensure_deferred_timer_from_shared(
    shared: &Arc<SessionShared>,
    actor_weak: &mpsc::WeakSender<ActorMsg>,
    notify_if_running: bool,
) {
    if !shared.is_open() {
        return;
    }
    // ORDERING: Dekker SeqCst check on deferred_earliest_ms + compare_exchange on deferred_timer_running prevents lost timer spawn against timer exit.
    if shared.deferred_earliest_ms.load(Ordering::SeqCst) == u64::MAX {
        return;
    }
    let spawned = shared
        .deferred_timer_running
        .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
        .is_ok();
    if spawned {
        let handle = shared
            .runtime_handle
            .get()
            .cloned()
            .or_else(|| tokio::runtime::Handle::try_current().ok());
        if let Some(rt) = handle {
            let shared_clone = Arc::clone(shared);
            let weak_clone = actor_weak.clone();
            drop(rt.spawn(async move {
                run_deferred_timer(shared_clone, weak_clone).await;
            }));
        } else {
            shared
                .deferred_timer_running
                .store(false, Ordering::Release);
        }
    } else if notify_if_running {
        shared.deferred_timer_notify.notify_one();
    }
}

fn ensure_deferred_timer(inner: &Arc<SessionInner>) {
    ensure_deferred_timer_from_shared(&inner.shared, &inner.actor_tx.downgrade(), false);
}

async fn run_deferred_timer(shared: Arc<SessionShared>, actor_weak: mpsc::WeakSender<ActorMsg>) {
    let mut timer_guard = DeferredTimerGuard::new(Arc::clone(&shared));
    loop {
        let notified = shared.deferred_timer_notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        let deadline_ms = shared.deferred_earliest_ms.load(Ordering::SeqCst);
        if !shared.is_open() || deadline_ms == u64::MAX {
            // ORDERING: Dekker SeqCst clear of deferred_timer_running before re-reading deferred_earliest_ms guarantees either this timer re-arms or the producer spawns a new one.
            shared.deferred_timer_running.store(false, Ordering::SeqCst);
            if shared.is_open()
                && shared.deferred_earliest_ms.load(Ordering::SeqCst) != u64::MAX
                && shared
                    .deferred_timer_running
                    .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                    .is_ok()
            {
                continue;
            }
            timer_guard.disarm();
            return;
        }

        tokio::select! {
            () = shared.options.clock.sleep_until(deadline_ms) => {}
            () = notified => {
                continue;
            }
        }

        let now_ms = shared.options.clock.now_ms();
        if now_ms < deadline_ms {
            continue;
        }

        let Some(actor_tx) = actor_weak.upgrade() else {
            return;
        };
        let (reply_tx, reply_rx) = oneshot::channel();
        if actor_tx
            .send(ActorMsg::FlushDeferred {
                due_at_ms: Some(now_ms),
                reply: reply_tx,
            })
            .await
            .is_err()
        {
            return;
        }
        if !matches!(reply_rx.await, Ok(Ok(()))) {
            return;
        }
    }
}

impl Session {
    pub fn open(storage: Arc<dyn Storage>, options: SessionOptions) -> Result<Self, SessionError> {
        let now_ms = options.clock.now_ms();
        let ws = WorkingSet::warm_from_storage(storage.as_ref(), now_ms)?;
        let initial_cached = ws.hot_docs.len();
        let published = PublishedSnapshot::from_working_set(&ws);
        let shared = Arc::new(SessionShared::new(
            storage,
            options,
            published.clone(),
            initial_cached,
        ));
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let _set = shared.runtime_handle.set(handle);
        }
        let (actor_tx, actor_rx) = mpsc::channel(MAX_OUTSTANDING);
        spawn_commit_actor(
            Arc::clone(&shared),
            actor_tx.downgrade(),
            ws,
            published,
            actor_rx,
        )?;
        Ok(Self {
            inner: Arc::new(SessionInner::new(shared, actor_tx)),
        })
    }

    #[must_use]
    pub fn is_read_only(&self) -> bool {
        self.inner.shared.options.read_only
    }

    pub fn set_event_sink(&self, sink: Option<Arc<dyn crate::DurableEventSink>>) {
        self.inner.shared.set_event_sink(sink);
    }

    pub async fn commit<R, F>(&self, options: CommitOptions, callback: F) -> Result<R, SessionError>
    where
        R: Send + 'static,
        F: FnOnce(ReadTx<'_>) -> Result<CommitDecision<R>, SessionError> + Send + 'static,
    {
        self.inner.shared.check_open()?;
        if matches!(options.persistence, Persistence::Deferred { .. })
            && let Ok(handle) = tokio::runtime::Handle::try_current()
        {
            let _set = self.inner.shared.runtime_handle.set(handle);
        }
        let (reply_tx, reply_rx) = oneshot::channel();
        let job = Box::new(ClosureCommitJob {
            options,
            callback,
            reply: reply_tx,
        });
        if self
            .inner
            .actor_tx
            .send(ActorMsg::Commit(job))
            .await
            .is_err()
        {
            return Err(self.closed_or_failed_error());
        }
        let result = match reply_rx.await {
            Ok(res) => res,
            Err(_) => Err(self.closed_or_failed_error()),
        };
        if result.is_ok() && matches!(options.persistence, Persistence::Deferred { .. }) {
            ensure_deferred_timer(&self.inner);
        }
        result
    }

    pub(crate) async fn commit_with_storage_check<R, F>(
        &self,
        options: CommitOptions,
        callback: F,
    ) -> Result<R, SessionError>
    where
        R: Send + 'static,
        F: FnOnce(ReadTx<'_>, &dyn Storage) -> Result<CommitDecision<R>, SessionError>
            + Send
            + 'static,
    {
        self.inner.shared.check_open()?;
        if matches!(options.persistence, Persistence::Deferred { .. })
            && let Ok(handle) = tokio::runtime::Handle::try_current()
        {
            let _set = self.inner.shared.runtime_handle.set(handle);
        }
        let (reply_tx, reply_rx) = oneshot::channel();
        let job = Box::new(CheckedCommitJob {
            options,
            callback,
            reply: reply_tx,
        });
        if self
            .inner
            .actor_tx
            .send(ActorMsg::Commit(job))
            .await
            .is_err()
        {
            return Err(self.closed_or_failed_error());
        }
        let result = match reply_rx.await {
            Ok(res) => res,
            Err(_) => Err(self.closed_or_failed_error()),
        };
        if result.is_ok() && matches!(options.persistence, Persistence::Deferred { .. }) {
            ensure_deferred_timer(&self.inner);
        }
        result
    }

    pub async fn snapshot_doc(
        &self,
        address: &DocumentAddress,
    ) -> Result<Option<Arc<JsonObject>>, SessionError> {
        self.inner.shared.check_open()?;
        if !self.inner.shared.options.read_only {
            let snap = self.inner.shared.published.load();
            if let Some(val) = snap.deferred_overlay.get(address) {
                return Ok(Some(Arc::clone(val)));
            }
            if let Some(doc) = snap.hot_docs_by_addr.get(address) {
                return Ok(Some(Arc::clone(&doc.value)));
            }
        }
        let addr_owned = address.clone();
        let stored = self
            .inner
            .shared
            .run_storage(move |s| s.find_document_by_address(&addr_owned, DocumentPoint::Current))
            .await?;
        Ok(stored.map(|doc| Arc::new(doc.value)))
    }

    pub async fn watch_doc(
        &self,
        address: &DocumentAddress,
    ) -> Result<Option<DocumentWatch>, SessionError> {
        self.inner.shared.check_open()?;
        let (reply_tx, reply_rx) = oneshot::channel();
        if self
            .inner
            .actor_tx
            .send(ActorMsg::WatchDoc {
                address: address.clone(),
                reply: reply_tx,
            })
            .await
            .is_err()
        {
            return Err(self.closed_or_failed_error());
        }
        match reply_rx.await {
            Ok(res) => res,
            Err(_) => Err(self.closed_or_failed_error()),
        }
    }

    pub fn subscribe_close(&self, listener: CloseListenerFn) -> Result<u64, SessionError> {
        let mut guard = self.inner.shared.lock_close()?;
        match guard.subscribe(listener)? {
            Ok(id) => Ok(id),
            Err(cb) => {
                drop(guard);
                cb();
                Ok(0)
            }
        }
    }

    pub fn unsubscribe_close(&self, id: u64) {
        if let Ok(mut guard) = self.inner.shared.close_registry.lock() {
            guard.unsubscribe(id);
        }
    }

    pub fn evict_idle_docs(&self) -> Result<usize, SessionError> {
        self.inner.shared.check_open()?;
        let now_ms = self.inner.shared.options.clock.now_ms();
        let (reply_tx, reply_rx) = std::sync::mpsc::sync_channel(1);
        let mut msg = ActorMsg::EvictIdleDocs {
            now_ms,
            reply: reply_tx,
        };
        loop {
            match self.inner.actor_tx.try_send(msg) {
                Ok(()) => break,
                Err(mpsc::error::TrySendError::Full(returned)) => {
                    msg = returned;
                    std::thread::yield_now();
                }
                Err(mpsc::error::TrySendError::Closed(_)) => {
                    return Err(self.closed_or_failed_error());
                }
            }
        }
        match reply_rx.recv() {
            Ok(res) => res,
            Err(_) => Err(self.closed_or_failed_error()),
        }
    }

    #[must_use]
    pub fn cached_doc_count(&self) -> usize {
        self.inner.shared.cached_doc_count.load(Ordering::Acquire)
    }

    pub fn observe_commits(&self) -> Result<CommitObservation, SessionError> {
        self.inner.shared.check_open()?;
        let mut guard = match self.inner.shared.lock_observers() {
            Ok(guard) => guard,
            Err(err) => {
                self.inner.shared.mark_poisoned();
                return Err(err);
            }
        };
        self.inner.shared.check_open()?;
        let (sender, obs) = CommitObservation::channel();
        guard.register(sender);
        Ok(obs)
    }

    pub async fn read_and_observe_commits<R, F>(
        &self,
        callback: F,
    ) -> Result<(R, CommitObservation), SessionError>
    where
        R: Send + 'static,
        F: FnOnce(&ReadTx<'_>) -> Result<R, SessionError> + Send + 'static,
    {
        self.inner.shared.check_open()?;
        let (reply_tx, reply_rx) = oneshot::channel();
        let job = Box::new(ClosureReadAndObserveJob {
            callback,
            reply: reply_tx,
        });
        if self
            .inner
            .actor_tx
            .send(ActorMsg::ReadAndObserve(job))
            .await
            .is_err()
        {
            return Err(self.closed_or_failed_error());
        }
        match reply_rx.await {
            Ok(res) => res,
            Err(_) => Err(self.closed_or_failed_error()),
        }
    }

    pub(crate) async fn snapshot_active_graph(&self) -> Result<ActiveTaskGraph, SessionError> {
        self.inner.shared.check_open()?;
        if !self.inner.shared.options.read_only {
            return Ok(self.inner.shared.published.load().to_active_graph());
        }
        let tasks = self.scan_active_tasks().await?;
        let convs = self.scan_all_conversations().await?;
        Ok(ActiveTaskGraph::from_records(tasks, convs))
    }

    pub(crate) async fn snapshot_active_tasks_and_observe(
        &self,
    ) -> Result<(ActiveTaskGraph, CommitObservation), SessionError> {
        self.inner.shared.check_open()?;
        let (reply_tx, reply_rx) = oneshot::channel();
        if self
            .inner
            .actor_tx
            .send(ActorMsg::SnapshotActiveAndObserve { reply: reply_tx })
            .await
            .is_err()
        {
            return Err(self.closed_or_failed_error());
        }
        match reply_rx.await {
            Ok(res) => res,
            Err(_) => Err(self.closed_or_failed_error()),
        }
    }

    pub async fn flush_deferred(&self) -> Result<(), SessionError> {
        if self.inner.shared.options.read_only {
            return Err(SessionError::ReadOnlySession);
        }
        self.inner.shared.check_open()?;
        let (reply_tx, reply_rx) = oneshot::channel();
        if self
            .inner
            .actor_tx
            .send(ActorMsg::FlushDeferred {
                due_at_ms: None,
                reply: reply_tx,
            })
            .await
            .is_err()
        {
            return Err(self.closed_or_failed_error());
        }
        match reply_rx.await {
            Ok(res) => res,
            Err(_) => Err(self.closed_or_failed_error()),
        }
    }

    pub async fn close(&self) -> Result<(), SessionError> {
        if self.inner.shared.is_closed() {
            return Ok(());
        }
        let (reply_tx, reply_rx) = oneshot::channel();
        if self
            .inner
            .actor_tx
            .send(ActorMsg::Close { reply: reply_tx })
            .await
            .is_err()
        {
            return Ok(());
        }
        match reply_rx.await {
            Ok(res) => res,
            Err(_) => Ok(()),
        }
    }

    #[must_use]
    pub fn is_failed(&self) -> bool {
        self.inner.shared.is_failed()
    }

    #[must_use]
    pub(crate) fn is_closed(&self) -> bool {
        self.inner.shared.is_closed()
    }

    #[must_use]
    pub fn clock(&self) -> &dyn Clock {
        self.inner.shared.options.clock.as_ref()
    }

    fn closed_or_failed_error(&self) -> SessionError {
        if self.inner.shared.is_failed() {
            SessionError::SessionFailed
        } else {
            SessionError::SessionClosed
        }
    }
}

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Session>();
};
