//! Single-writer Session engine with Group Commit, Key Touch Gate, Deferred Commit, and two-phase Typestate Tx.

mod flusher;
mod state;
mod tx;

use pcode_backend_core::Clock;
use pcode_delta::{JsonObject, Op, PendingOps, PendingTake};
use std::collections::BTreeSet;
use std::sync::Arc;
use tokio::sync::{mpsc, oneshot};

use crate::watch::CommitEvent;
use crate::{
    CheckpointInfo, CommitObservation, DocumentAddress, DocumentContent, DocumentPoint,
    DocumentWatch, SessionError, Storage, StorageWrite, WatchEnd, WatchFrame,
};

pub use self::state::CloseListenerFn;
use self::state::{
    CachedDoc, DeferredDoc, DocWatchUpdate, EngineState, QueuedCommit, SessionInner, StagedAction,
    StagedDocChange,
};
pub use self::tx::{CommitDecision, ReadTx, WriteTx};

/// Durability timing requested for one [`Session::commit`] call.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Persistence {
    /// Wait until Storage durably stores and publishes the commit before resolving.
    #[default]
    Immediate,
    /// Permit holding the commit in memory up to `within_ms` when eligible (`session:INV-03`).
    Deferred { within_ms: u64 },
}

/// Options controlling one [`Session::commit`] invocation.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CommitOptions {
    /// Persistence mode (`Immediate` or `Deferred`).
    pub persistence: Persistence,
}

/// Configuration for opening a [`Session`].
pub struct SessionOptions {
    /// Deterministic or system clock for timestamps, deferred deadlines, and cache retention.
    pub clock: Arc<dyn Clock>,
    /// When true, all mutations reject with [`SessionError::ReadOnlySession`].
    pub read_only: bool,
    /// Idle cache retention window in milliseconds for unobserved documents.
    pub document_retention_ms: u64,
    /// Default flush window for deferred commits in milliseconds.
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

/// Logical key tracked by the `KeyTouchGate` to prevent observing unpublished commits (`session:INV-06`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TouchKey {
    /// Conversation metadata record.
    Conversation(crate::ConversationId),
    /// Entry record.
    Entry(crate::EntryId),
    /// Newest entries tail of a conversation.
    ConversationTail(crate::ConversationId),
    /// Live document address.
    DocumentAddress(DocumentAddress),
    /// Specific document incarnation.
    DocumentId(crate::DocumentId),
    /// Task record.
    Task(crate::TaskId),
    /// Submission record.
    Submission(crate::SubmissionId),
    /// Conversation-scoped submission idempotency key.
    RequestId(crate::ConversationId, String),
    /// Global barrier key touched by unkeyed scans.
    All,
}

/// Open durable Session owning one mutation line over a [`Storage`] backend.
pub struct Session {
    inner: Arc<SessionInner>,
}

impl std::fmt::Debug for Session {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Session")
            .field("options", &self.inner.options)
            .finish_non_exhaustive()
    }
}

fn content_from_pending(
    version: u32,
    current_value: &JsonObject,
    pending_ops: &mut PendingOps,
    deltas_since_base: usize,
    checkpoint_when: &crate::CheckpointFn,
) -> (DocumentContent, usize) {
    match pending_ops.take() {
        PendingTake::Replace => (
            DocumentContent::Base {
                version,
                value: current_value.clone(),
            },
            0,
        ),
        PendingTake::Ops(ops) => {
            let info = CheckpointInfo { deltas_since_base };
            if checkpoint_when(current_value, &ops, info) {
                (
                    DocumentContent::Base {
                        version,
                        value: current_value.clone(),
                    },
                    0,
                )
            } else {
                (
                    DocumentContent::Delta { version, ops },
                    deltas_since_base.saturating_add(1),
                )
            }
        }
    }
}

fn apply_deferred_change(
    state: &mut EngineState,
    change: StagedDocChange,
    now_ms: u64,
    deadline_ms: u64,
) {
    let next_arc = Arc::clone(&change.next_value);
    let address = change.address.clone();
    let frame_ops = change.ops.clone();

    if let Some(existing) = state.deferred_docs.get_mut(&change.id) {
        existing.pending_ops.push(&change.ops);
        existing.current_value = Arc::clone(&next_arc);
        existing.deadline_ms = existing.deadline_ms.min(deadline_ms);
    } else {
        let mut pending_ops = PendingOps::new();
        pending_ops.push(&change.ops);
        state.deferred_by_addr.insert(address.clone(), change.id);
        state.deferred_docs.insert(
            change.id,
            DeferredDoc {
                id: change.id,
                address: address.clone(),
                version: change.version,
                disk_deltas_since_base: change.deltas_since_base,
                current_value: Arc::clone(&next_arc),
                pending_ops,
                checkpoint_when: change.checkpoint_when,
                deadline_ms,
            },
        );
    }

    state.doc_cache.insert(
        change.id,
        CachedDoc {
            address: address.clone(),
            scope: change.scope,
            version: change.version,
            value: Arc::clone(&next_arc),
            deltas_since_base: change.deltas_since_base,
            retired: false,
            last_accessed_ms: now_ms,
        },
    );

    state.notify_doc_watch(
        &address,
        &WatchFrame {
            value: next_arc,
            ops: frame_ops,
            retired: false,
        },
    );
}

fn materialize_immediate_actions(
    state: &mut EngineState,
    actions: Vec<StagedAction>,
    now_ms: u64,
) -> (Vec<StorageWrite>, Vec<DocWatchUpdate>) {
    let mut writes = Vec::with_capacity(actions.len());
    let mut watch_updates = Vec::new();

    for action in actions {
        match action {
            StagedAction::Direct {
                write,
                cache_insert,
                watch_update,
            } => {
                if let StorageWrite::DocumentRetire { id } = write.as_ref()
                    && let Some(deferred) = state.deferred_docs.remove(id)
                {
                    let _removed = state.deferred_by_addr.remove(&deferred.address);
                }
                if let Some((doc_id, cached)) = cache_insert {
                    state.doc_cache.insert(doc_id, cached);
                }
                if let Some(upd) = watch_update {
                    watch_updates.push(upd);
                }
                writes.push(*write);
            }
            StagedAction::DocChange(change) => {
                let (content, next_deltas) =
                    if let Some(mut deferred) = state.deferred_docs.remove(&change.id) {
                        let _removed = state.deferred_by_addr.remove(&deferred.address);
                        deferred.pending_ops.push(&change.ops);
                        content_from_pending(
                            change.version,
                            &change.next_value,
                            &mut deferred.pending_ops,
                            deferred.disk_deltas_since_base,
                            &change.checkpoint_when,
                        )
                    } else {
                        let info = CheckpointInfo {
                            deltas_since_base: change.deltas_since_base,
                        };
                        if (change.checkpoint_when)(&change.next_value, &change.ops, info) {
                            (
                                DocumentContent::Base {
                                    version: change.version,
                                    value: (*change.next_value).clone(),
                                },
                                0,
                            )
                        } else {
                            (
                                DocumentContent::Delta {
                                    version: change.version,
                                    ops: change.ops.clone(),
                                },
                                change.deltas_since_base.saturating_add(1),
                            )
                        }
                    };

                state.doc_cache.insert(
                    change.id,
                    CachedDoc {
                        address: change.address.clone(),
                        scope: change.scope,
                        version: change.version,
                        value: Arc::clone(&change.next_value),
                        deltas_since_base: next_deltas,
                        retired: false,
                        last_accessed_ms: now_ms,
                    },
                );
                watch_updates.push(DocWatchUpdate {
                    address: change.address,
                    frame: WatchFrame {
                        value: change.next_value,
                        ops: change.ops,
                        retired: false,
                    },
                });
                writes.push(StorageWrite::DocumentChange {
                    id: change.id,
                    content,
                });
            }
        }
    }
    (writes, watch_updates)
}

impl Session {
    /// Opens a Session over `storage`, initializing monotonic ID allocators from stored state.
    pub fn open(storage: Arc<dyn Storage>, options: SessionOptions) -> Result<Self, SessionError> {
        let counters = storage.next_counters()?;
        let inner = Arc::new(SessionInner::new(storage, options, counters));
        Ok(Self { inner })
    }

    /// Executes an atomic two-phase transaction on the single mutation line.
    pub async fn commit<R, F>(&self, options: CommitOptions, callback: F) -> Result<R, SessionError>
    where
        R: Send + 'static,
        F: AsyncFnOnce(ReadTx<'_>) -> Result<CommitDecision<R>, SessionError>,
    {
        let line_guard = self.inner.line_lock.lock().await;
        self.inner.check_open()?;

        let read_tx = ReadTx::new(&self.inner);
        let decision = callback(read_tx).await?;

        if decision.actions.is_empty() {
            drop(line_guard);
            return Ok(decision.output);
        }
        if self.inner.options.read_only {
            drop(line_guard);
            return Err(SessionError::ReadOnlySession);
        }

        let now_ms = self.inner.options.clock.now_ms();
        if let Persistence::Deferred { within_ms } = options.persistence
            && decision.is_deferred_eligible()
        {
            for key in &decision.touched_keys {
                self.inner.wait_for_key(key).await?;
            }
            let deadline_ms = now_ms.saturating_add(within_ms);
            {
                let mut guard = self.inner.lock_state()?;
                guard.check_open()?;
                for action in decision.actions {
                    if let StagedAction::DocChange(change) = action {
                        apply_deferred_change(&mut guard, change, now_ms, deadline_ms);
                    }
                }
                let _ = guard.evict_idle_docs(now_ms, self.inner.options.document_retention_ms);
            }
            drop(line_guard);
            return Ok(decision.output);
        }

        self.inner.wait_for_capacity().await?;
        let (done_tx, done_rx) = oneshot::channel();
        {
            let mut guard = self.inner.lock_state()?;
            guard.check_open()?;
            let (writes, watch_updates) =
                materialize_immediate_actions(&mut guard, decision.actions, now_ms);
            guard.counters = decision.next_counters;
            let _ = guard.evict_idle_docs(now_ms, self.inner.options.document_retention_ms);
            let batch_id = guard.alloc_batch_id();
            guard
                .in_flight_keys
                .insert(batch_id, decision.touched_keys.clone());
            guard.pending_batches.push_back(QueuedCommit {
                batch_id,
                writes,
                watch_updates,
                done_tx,
            });
        }

        flusher::ensure_flusher(&self.inner)?;
        drop(line_guard);

        match done_rx.await {
            Ok(Ok(())) => Ok(decision.output),
            Ok(Err(err)) => Err(err),
            Err(_) => Err(SessionError::SessionFailed),
        }
    }

    /// Returns the latest committed (or held deferred) immutable snapshot of a live document.
    pub async fn snapshot_doc(
        &self,
        address: &DocumentAddress,
    ) -> Result<Option<Arc<JsonObject>>, SessionError> {
        self.inner.check_open()?;
        self.inner
            .wait_for_key(&TouchKey::DocumentAddress(address.clone()))
            .await?;

        {
            let guard = self.inner.lock_state()?;
            guard.check_open()?;
            if let Some(doc_id) = guard.deferred_by_addr.get(address)
                && let Some(deferred) = guard.deferred_docs.get(doc_id)
            {
                return Ok(Some(Arc::clone(&deferred.current_value)));
            }
        }

        let stored = self
            .inner
            .storage
            .find_document_by_address(address, DocumentPoint::Current)?;
        Ok(stored.map(|doc| Arc::new(doc.value)))
    }

    /// Acquires a buffered PendingOps-coalesced [`DocumentWatch`] on `address` atomically on the mutation line.
    pub async fn watch_doc(
        &self,
        address: &DocumentAddress,
    ) -> Result<Option<DocumentWatch>, SessionError> {
        let line_guard = self.inner.line_lock.lock().await;
        self.inner.check_open()?;
        self.inner
            .wait_for_key(&TouchKey::DocumentAddress(address.clone()))
            .await?;

        let from_deferred = {
            let guard = self.inner.lock_state()?;
            guard.check_open()?;
            guard
                .deferred_by_addr
                .get(address)
                .and_then(|id| guard.deferred_docs.get(id))
                .map(|d| Arc::clone(&d.current_value))
        };

        let initial_arc = if let Some(val) = from_deferred {
            val
        } else {
            let Some(stored) = self
                .inner
                .storage
                .find_document_by_address(address, DocumentPoint::Current)?
            else {
                drop(line_guard);
                return Ok(None);
            };
            Arc::new(stored.value)
        };

        let (tx, watch) = DocumentWatch::channel(initial_arc);
        {
            let mut guard = self.inner.lock_state()?;
            guard.check_open()?;
            guard
                .doc_watches
                .entry(address.clone())
                .or_default()
                .push(tx);
        }
        drop(line_guard);
        Ok(Some(watch))
    }

    /// Registers a listener invoked synchronously once when the Session begins closing or fatally fails.
    pub fn subscribe_close(&self, listener: CloseListenerFn) -> Result<u64, SessionError> {
        let mut guard = self.inner.lock_state()?;
        if guard.close_fired {
            drop(guard);
            let _ignored = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                listener();
            }));
            return Ok(0);
        }
        let id = guard.next_close_listener_id;
        guard.next_close_listener_id = guard.next_close_listener_id.saturating_add(1);
        guard.close_listeners.insert(id, listener);
        Ok(id)
    }

    /// Idempotently removes a previously registered close listener.
    pub fn unsubscribe_close(&self, id: u64) {
        if let Ok(mut guard) = self.inner.state.lock() {
            drop(guard.close_listeners.remove(&id));
        }
    }

    /// Evicts unobserved, non-deferred documents idle for at least `document_retention_ms`.
    pub fn evict_idle_docs(&self) -> Result<usize, SessionError> {
        let now_ms = self.inner.options.clock.now_ms();
        let mut guard = self.inner.lock_state()?;
        Ok(guard.evict_idle_docs(now_ms, self.inner.options.document_retention_ms))
    }

    /// Returns the number of currently cached documents in memory.
    #[must_use]
    pub fn cached_doc_count(&self) -> usize {
        self.inner
            .state
            .lock()
            .map_or(0, |guard| guard.doc_cache.len())
    }

    /// Attaches a stored-commit observer receiving line-ordered [`crate::CommitPublication`]s.
    pub fn observe_commits(&self) -> Result<CommitObservation, SessionError> {
        let mut guard = self.inner.lock_state()?;
        guard.check_open()?;
        let (tx, rx) = mpsc::unbounded_channel();
        guard.commit_observers.push(tx);
        Ok(CommitObservation::new(rx))
    }

    /// Flushes all currently held deferred document changes to Storage.
    pub async fn flush_deferred(&self) -> Result<(), SessionError> {
        let line_guard = self.inner.line_lock.lock().await;
        let done_rx = {
            let mut guard = self.inner.lock_state()?;
            guard.check_open()?;
            if guard.deferred_docs.is_empty() {
                drop(guard);
                drop(line_guard);
                return Ok(());
            }
            if self.inner.options.read_only {
                return Err(SessionError::ReadOnlySession);
            }

            let deferred_list: Vec<DeferredDoc> = std::mem::take(&mut guard.deferred_docs)
                .into_values()
                .collect();
            guard.deferred_by_addr.clear();

            let mut writes = Vec::with_capacity(deferred_list.len());
            let mut touched = BTreeSet::new();
            for mut item in deferred_list {
                let (content, next_deltas) = content_from_pending(
                    item.version,
                    &item.current_value,
                    &mut item.pending_ops,
                    item.disk_deltas_since_base,
                    &item.checkpoint_when,
                );
                if let Some(cached) = guard.doc_cache.get_mut(&item.id) {
                    cached.deltas_since_base = next_deltas;
                }
                touched.insert(TouchKey::DocumentId(item.id));
                touched.insert(TouchKey::DocumentAddress(item.address));
                writes.push(StorageWrite::DocumentChange {
                    id: item.id,
                    content,
                });
            }

            let (done_tx, done_rx) = oneshot::channel();
            let batch_id = guard.alloc_batch_id();
            guard.in_flight_keys.insert(batch_id, touched);
            guard.pending_batches.push_back(QueuedCommit {
                batch_id,
                writes,
                watch_updates: Vec::new(),
                done_tx,
            });
            done_rx
        };

        flusher::ensure_flusher(&self.inner)?;
        drop(line_guard);

        match done_rx.await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(err)) => Err(err),
            Err(_) => Err(SessionError::SessionFailed),
        }
    }

    /// Closes the Session, flushing held deferred writes and ending all watches.
    pub async fn close(&self) -> Result<(), SessionError> {
        let should_flush = {
            let guard = self.inner.lock_state()?;
            !guard.closed && !guard.failed && !self.inner.options.read_only
        };
        if should_flush {
            self.flush_deferred().await?;
        }
        self.inner.wait_for_all_published().await?;

        let mut guard = self.inner.lock_state()?;
        if guard.closed {
            return Ok(());
        }
        guard.closed = true;
        guard.fire_close_listeners();
        guard.end_all_watchers(&WatchEnd::Ended);
        guard.gate_notify.notify_waiters();
        Ok(())
    }

    /// Returns true if the Session suffered a fatal storage error and must be reopened.
    #[must_use]
    pub fn is_failed(&self) -> bool {
        self.inner.state.lock().is_ok_and(|guard| guard.failed)
    }

    /// Returns the clock backing this Session.
    #[must_use]
    pub fn clock(&self) -> &Arc<dyn Clock> {
        &self.inner.options.clock
    }

    /// Reads a committed conversation record by ID through `KeyTouchGate`.
    pub async fn get_conversation(
        &self,
        id: crate::ConversationId,
    ) -> Result<Option<crate::ConversationRecord>, SessionError> {
        self.inner.check_open()?;
        self.inner.wait_for_key(&TouchKey::Conversation(id)).await?;
        Ok(self.inner.storage.get_conversation(id)?)
    }

    /// Reads a committed entry record by ID through `KeyTouchGate`.
    pub async fn get_entry(
        &self,
        id: crate::EntryId,
    ) -> Result<Option<crate::EntryRecord>, SessionError> {
        self.inner.check_open()?;
        self.inner.wait_for_key(&TouchKey::Entry(id)).await?;
        Ok(self.inner.storage.get_entry(id)?)
    }

    /// Reads a committed submission record by ID through `KeyTouchGate`.
    pub async fn get_submission(
        &self,
        id: crate::SubmissionId,
    ) -> Result<Option<crate::SubmissionRecord>, SessionError> {
        self.inner.check_open()?;
        self.inner.wait_for_key(&TouchKey::Submission(id)).await?;
        Ok(self.inner.storage.get_submission(id)?)
    }

    /// Scans entries matching `query` with cursor pagination after ensuring pending writes published.
    pub async fn scan_entries(
        &self,
        query: &crate::EntryQuery,
        limit: usize,
        cursor: Option<crate::Cursor>,
    ) -> Result<crate::Page<crate::EntryRecord>, SessionError> {
        self.inner.check_open()?;
        self.inner
            .wait_for_key(&TouchKey::ConversationTail(query.conversation_id))
            .await?;
        Ok(self.inner.storage.scan_entries(query, limit, cursor)?)
    }

    /// Scans all committed task records across the Session.
    pub async fn scan_all_tasks(&self) -> Result<Vec<crate::TaskRecord>, SessionError> {
        self.inner.check_open()?;
        self.inner.wait_for_all_published().await?;
        let mut out = Vec::new();
        let mut cursor = None;
        loop {
            let page = self
                .inner
                .storage
                .scan_tasks(&crate::TaskQuery::default(), 256, cursor)?;
            out.extend(page.items);
            match page.next {
                Some(next_cur) => cursor = Some(next_cur),
                None => break,
            }
        }
        Ok(out)
    }

    /// Scans all committed conversation records across the Session.
    pub async fn scan_all_conversations(
        &self,
    ) -> Result<Vec<crate::ConversationRecord>, SessionError> {
        self.inner.check_open()?;
        self.inner.wait_for_all_published().await?;
        let mut out = Vec::new();
        let mut cursor = None;
        loop {
            let page = self.inner.storage.scan_conversations(
                &crate::ConversationQuery::default(),
                256,
                cursor,
            )?;
            out.extend(page.items);
            match page.next {
                Some(next_cur) => cursor = Some(next_cur),
                None => break,
            }
        }
        Ok(out)
    }

    /// Reads a committed task record by ID through `KeyTouchGate`.
    pub async fn get_task_published(
        &self,
        id: crate::TaskId,
    ) -> Result<Option<crate::TaskRecord>, SessionError> {
        self.inner.check_open()?;
        self.inner.wait_for_key(&TouchKey::Task(id)).await?;
        Ok(self.inner.storage.get_task(id)?)
    }
}

const _: Option<(Op, CommitEvent)> = None;
