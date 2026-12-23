mod flusher;
mod state;
mod tx;

use crate::{
    CheckpointInfo, CommitObservation, DocumentAddress, DocumentContent, DocumentPoint,
    DocumentWatch, SessionError, Storage, StorageWrite, WatchEnd, WatchFrame,
};
use pcode_backend_core::Clock;
use pcode_delta::{JsonObject, PendingOps, PendingTake};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use tokio::sync::{mpsc, oneshot};

pub use self::state::CloseListenerFn;
use self::state::{
    CachedDoc, DeferredDoc, DocWatchUpdate, EngineState, QueuedCommit, SessionInner, StagedAction,
    StagedDocChange,
};
pub use self::tx::{CommitDecision, ReadTx, WriteTx};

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

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TouchKey {
    Conversation(crate::ConversationId),
    Entry(crate::EntryId),
    ConversationTail(crate::ConversationId),
    DocumentAddress(DocumentAddress),
    DocumentId(crate::DocumentId),
    Task(crate::TaskId),
    Submission(crate::SubmissionId),
    RequestId(crate::ConversationId, String),
    All,
}

#[derive(Clone)]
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

struct DeferredTimerGuard {
    inner: Arc<SessionInner>,
    disarmed: bool,
}

impl DeferredTimerGuard {
    const fn new(inner: Arc<SessionInner>) -> Self {
        Self {
            inner,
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
        if let Ok(mut guard) = self.inner.state.lock() {
            guard.deferred_timer_running = false;
        }
    }
}

fn ensure_deferred_timer(inner: &Arc<SessionInner>) -> Result<(), SessionError> {
    let should_spawn = {
        let mut guard = inner.lock_state()?;
        if !guard.is_open() || guard.deferred_docs.is_empty() || guard.deferred_timer_running {
            false
        } else {
            guard.deferred_timer_running = true;
            true
        }
    };
    if should_spawn {
        let runner = Arc::clone(inner);
        drop(tokio::spawn(async move {
            run_deferred_timer(runner).await;
        }));
    }
    inner.deferred_timer_notify.notify_one();
    Ok(())
}

async fn run_deferred_timer(inner: Arc<SessionInner>) {
    let mut timer_guard = DeferredTimerGuard::new(Arc::clone(&inner));
    loop {
        let notified = inner.deferred_timer_notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        let earliest = {
            let Ok(mut guard) = inner.state.lock() else {
                return;
            };
            if !guard.is_open() || guard.deferred_docs.is_empty() {
                guard.deferred_timer_running = false;
                timer_guard.disarm();
                return;
            }
            guard
                .deferred_docs
                .values()
                .map(|doc| doc.deadline_ms)
                .min()
        };

        let Some(deadline_ms) = earliest else {
            continue;
        };

        tokio::select! {
            () = inner.options.clock.sleep_until(deadline_ms) => {}
            () = notified => {
                continue;
            }
        }

        let now_ms = inner.options.clock.now_ms();
        if now_ms < deadline_ms {
            continue;
        }

        let line_guard = inner.line_lock.lock().await;
        let staged = stage_deferred_flush_locked(&inner, Some(now_ms));
        match staged {
            Ok(Some(done_rx)) => {
                if flusher::ensure_flusher(&inner).is_err() {
                    drop(line_guard);
                    return;
                }
                drop(line_guard);
                if !matches!(done_rx.await, Ok(Ok(()))) {
                    return;
                }
            }
            Ok(None) => {
                drop(line_guard);
            }
            Err(_) => {
                drop(line_guard);
                return;
            }
        }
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

fn touched_deferred_ids(
    state: &EngineState,
    touched_keys: &BTreeSet<TouchKey>,
) -> Vec<crate::DocumentId> {
    if state.deferred_docs.is_empty() {
        return Vec::new();
    }
    if touched_keys.contains(&TouchKey::All) {
        return state.deferred_docs.keys().copied().collect();
    }
    let mut ids = BTreeSet::new();
    for key in touched_keys {
        match key {
            TouchKey::DocumentId(id) if state.deferred_docs.contains_key(id) => {
                ids.insert(*id);
            }
            TouchKey::DocumentAddress(addr) => {
                if let Some(id) = state.deferred_by_addr.get(addr)
                    && state.deferred_docs.contains_key(id)
                {
                    ids.insert(*id);
                }
            }
            TouchKey::Conversation(_)
            | TouchKey::Entry(_)
            | TouchKey::ConversationTail(_)
            | TouchKey::DocumentId(_)
            | TouchKey::Task(_)
            | TouchKey::Submission(_)
            | TouchKey::RequestId(_, _)
            | TouchKey::All => {}
        }
    }
    ids.into_iter().collect()
}

struct PreparedDeferredFlush {
    id: crate::DocumentId,
    content: DocumentContent,
    next_deltas: usize,
}

struct PreparedImmediateBatch {
    deferred_updates: Vec<(crate::DocumentId, usize)>,
    cache_inserts: Vec<(crate::DocumentId, CachedDoc)>,
    writes: Vec<StorageWrite>,
    watch_updates: Vec<DocWatchUpdate>,
}

struct FlushRollback<'a> {
    inner: &'a SessionInner,
    batch_id: u64,
    deferred: BTreeMap<crate::DocumentId, DeferredDoc>,
    armed: bool,
}

impl<'a> FlushRollback<'a> {
    const fn new(
        inner: &'a SessionInner,
        batch_id: u64,
        deferred: BTreeMap<crate::DocumentId, DeferredDoc>,
    ) -> Self {
        Self {
            inner,
            batch_id,
            deferred,
            armed: true,
        }
    }

    const fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for FlushRollback<'_> {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        if let Ok(mut guard) = self.inner.state.lock() {
            let _removed = guard.in_flight_keys.remove(&self.batch_id);
            if guard.is_open() {
                for (id, doc) in std::mem::take(&mut self.deferred) {
                    guard.deferred_by_addr.insert(doc.address.clone(), id);
                    guard.deferred_docs.insert(id, doc);
                }
            }
            guard.gate_notify.notify_waiters();
        }
    }
}

fn take_deferred_for_immediate(
    state: &mut EngineState,
    actions: &[StagedAction],
    touched_keys: &BTreeSet<TouchKey>,
) -> (
    Vec<crate::DocumentId>,
    BTreeMap<crate::DocumentId, DeferredDoc>,
) {
    let directly_mutated: BTreeSet<crate::DocumentId> = actions
        .iter()
        .filter_map(|action| match action {
            StagedAction::DocChange(change) => Some(change.id),
            StagedAction::Direct { write, .. } => match write.as_ref() {
                StorageWrite::DocumentRetire { id } => Some(*id),
                StorageWrite::Conversation { .. }
                | StorageWrite::Entry { .. }
                | StorageWrite::Task { .. }
                | StorageWrite::Submission { .. }
                | StorageWrite::DocumentCreate { .. }
                | StorageWrite::DocumentChange { .. }
                | StorageWrite::DocumentCopy { .. } => None,
            },
        })
        .collect();

    let mut side_ids = Vec::new();
    let mut taken_deferred = BTreeMap::new();
    for doc_id in touched_deferred_ids(state, touched_keys) {
        if directly_mutated.contains(&doc_id) {
            continue;
        }
        if let Some(deferred) = state.deferred_docs.remove(&doc_id) {
            let _removed = state.deferred_by_addr.remove(&deferred.address);
            side_ids.push(doc_id);
            taken_deferred.insert(doc_id, deferred);
        }
    }

    for action in actions {
        match action {
            StagedAction::DocChange(change) => {
                if let Some(deferred) = state.deferred_docs.remove(&change.id) {
                    let _removed = state.deferred_by_addr.remove(&deferred.address);
                    taken_deferred.insert(change.id, deferred);
                }
            }
            StagedAction::Direct { write, .. } => {
                if let StorageWrite::DocumentRetire { id } = write.as_ref()
                    && let Some(deferred) = state.deferred_docs.remove(id)
                {
                    let _removed = state.deferred_by_addr.remove(&deferred.address);
                    taken_deferred.insert(*id, deferred);
                }
            }
        }
    }
    (side_ids, taken_deferred)
}

fn doc_change_content(
    change: &StagedDocChange,
    deferred: Option<&DeferredDoc>,
) -> (DocumentContent, usize) {
    if let Some(deferred) = deferred {
        let mut pending = deferred.pending_ops.clone();
        pending.push(&change.ops);
        return content_from_pending(
            change.version,
            &change.next_value,
            &mut pending,
            deferred.disk_deltas_since_base,
            &change.checkpoint_when,
        );
    }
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
}

fn prepare_immediate_actions_unlocked(
    side_ids: &[crate::DocumentId],
    deferred_map: &BTreeMap<crate::DocumentId, DeferredDoc>,
    actions: Vec<StagedAction>,
    now_ms: u64,
) -> PreparedImmediateBatch {
    let mut deferred_updates = Vec::with_capacity(side_ids.len());
    let mut cache_inserts = Vec::with_capacity(actions.len());
    let mut writes = Vec::with_capacity(side_ids.len().saturating_add(actions.len()));
    let mut watch_updates = Vec::new();
    let mut consumed_direct = BTreeSet::new();

    for doc_id in side_ids {
        if let Some(deferred) = deferred_map.get(doc_id) {
            let mut pending = deferred.pending_ops.clone();
            let (content, next_deltas) = content_from_pending(
                deferred.version,
                &deferred.current_value,
                &mut pending,
                deferred.disk_deltas_since_base,
                &deferred.checkpoint_when,
            );
            deferred_updates.push((deferred.id, next_deltas));
            writes.push(StorageWrite::DocumentChange {
                id: deferred.id,
                content,
                rev_idx: None,
                prune_prior_revisions: false,
            });
        }
    }

    for action in actions {
        match action {
            StagedAction::Direct {
                write,
                cache_insert,
                watch_update,
            } => {
                if let Some(entry) = cache_insert {
                    cache_inserts.push(entry);
                }
                if let Some(upd) = watch_update {
                    watch_updates.push(upd);
                }
                writes.push(*write);
            }
            StagedAction::DocChange(change) => {
                let deferred = consumed_direct
                    .insert(change.id)
                    .then(|| deferred_map.get(&change.id))
                    .flatten();
                let (content, next_deltas) = doc_change_content(&change, deferred);

                cache_inserts.push((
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
                ));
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
                    rev_idx: None,
                    prune_prior_revisions: false,
                });
            }
        }
    }

    PreparedImmediateBatch {
        deferred_updates,
        cache_inserts,
        writes,
        watch_updates,
    }
}

fn prepare_deferred_flush_unlocked(
    deferred_map: &BTreeMap<crate::DocumentId, DeferredDoc>,
) -> Vec<PreparedDeferredFlush> {
    deferred_map
        .values()
        .map(|item| {
            let mut pending = item.pending_ops.clone();
            let (content, next_deltas) = content_from_pending(
                item.version,
                &item.current_value,
                &mut pending,
                item.disk_deltas_since_base,
                &item.checkpoint_when,
            );
            PreparedDeferredFlush {
                id: item.id,
                content,
                next_deltas,
            }
        })
        .collect()
}

fn insert_deferred_touch_keys(
    keys: &mut BTreeSet<TouchKey>,
    deferred_map: &BTreeMap<crate::DocumentId, DeferredDoc>,
) {
    for (id, doc) in deferred_map {
        keys.insert(TouchKey::DocumentId(*id));
        keys.insert(TouchKey::DocumentAddress(doc.address.clone()));
    }
}

fn stage_deferred_flush_locked(
    inner: &SessionInner,
    due_at_ms: Option<u64>,
) -> Result<Option<oneshot::Receiver<Result<(), SessionError>>>, SessionError> {
    let (batch_id, deferred_map): (u64, BTreeMap<crate::DocumentId, DeferredDoc>) = {
        let mut guard = inner.lock_state()?;
        guard.check_open()?;
        if inner.options.read_only {
            return Err(SessionError::ReadOnlySession);
        }
        if guard.deferred_docs.is_empty() {
            return Ok(None);
        }
        let taken = match due_at_ms {
            None => {
                let batch_id = guard.alloc_batch_id()?;
                let map = std::mem::take(&mut guard.deferred_docs);
                guard.deferred_by_addr.clear();
                (batch_id, map)
            }
            Some(now_ms) => {
                let due_ids: Vec<crate::DocumentId> = guard
                    .deferred_docs
                    .iter()
                    .filter_map(|(id, doc)| (doc.deadline_ms <= now_ms).then_some(*id))
                    .collect();
                if due_ids.is_empty() {
                    return Ok(None);
                }
                let batch_id = guard.alloc_batch_id()?;
                let mut map = BTreeMap::new();
                for id in due_ids {
                    if let Some(doc) = guard.deferred_docs.remove(&id) {
                        let _removed = guard.deferred_by_addr.remove(&doc.address);
                        map.insert(id, doc);
                    }
                }
                (batch_id, map)
            }
        };
        let mut touched = BTreeSet::new();
        insert_deferred_touch_keys(&mut touched, &taken.1);
        guard.in_flight_keys.insert(taken.0, touched);
        taken
    };

    let mut rollback = FlushRollback::new(inner, batch_id, deferred_map);
    let prepared = prepare_deferred_flush_unlocked(&rollback.deferred);

    let mut guard = inner.lock_state()?;
    guard.check_open()?;
    let mut writes = Vec::with_capacity(prepared.len());
    for item in prepared {
        if let Some(cached) = guard.doc_cache.get_mut(&item.id) {
            cached.deltas_since_base = item.next_deltas;
        }
        writes.push(StorageWrite::DocumentChange {
            id: item.id,
            content: item.content,
            rev_idx: None,
            prune_prior_revisions: false,
        });
    }

    let (done_tx, done_rx) = oneshot::channel();
    guard.pending_batches.push_back(QueuedCommit {
        batch_id,
        writes,
        watch_updates: Vec::new(),
        done_tx,
    });
    rollback.disarm();
    Ok(Some(done_rx))
}

impl Session {
    pub fn open(storage: Arc<dyn Storage>, options: SessionOptions) -> Result<Self, SessionError> {
        let counters = storage.next_counters()?;
        let inner = Arc::new(SessionInner::new(storage, options, counters));
        Ok(Self { inner })
    }

    #[must_use]
    pub fn is_read_only(&self) -> bool {
        self.inner.options.read_only
    }

    pub async fn commit<R, F>(&self, options: CommitOptions, callback: F) -> Result<R, SessionError>
    where
        R: Send + 'static,
        F: AsyncFnOnce(ReadTx<'_>) -> Result<CommitDecision<R>, SessionError>,
    {
        let line_guard = self.inner.line_lock.lock().await;
        self.inner.check_open()?;

        let read_tx = ReadTx::new(&self.inner);
        let decision = callback(read_tx).await?;

        let now_ms = self.inner.options.clock.now_ms();
        if let Persistence::Deferred { within_ms } = options.persistence
            && decision.is_deferred_eligible()
        {
            if self.inner.options.read_only {
                drop(line_guard);
                return Err(SessionError::ReadOnlySession);
            }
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
            ensure_deferred_timer(&self.inner)?;
            drop(line_guard);
            return Ok(decision.output);
        }

        let has_touched_deferred = {
            let guard = self.inner.lock_state()?;
            guard.check_open()?;
            !touched_deferred_ids(&guard, &decision.touched_keys).is_empty()
        };
        if decision.actions.is_empty() && !has_touched_deferred {
            drop(line_guard);
            return Ok(decision.output);
        }
        if self.inner.options.read_only {
            drop(line_guard);
            return Err(SessionError::ReadOnlySession);
        }

        self.inner.wait_for_capacity().await?;
        let (batch_id, side_ids, taken_deferred) = {
            let mut guard = self.inner.lock_state()?;
            guard.check_open()?;
            let batch_id = guard.alloc_batch_id()?;
            let (side_ids, taken_deferred) =
                take_deferred_for_immediate(&mut guard, &decision.actions, &decision.touched_keys);
            let mut in_flight = decision.touched_keys.clone();
            insert_deferred_touch_keys(&mut in_flight, &taken_deferred);
            guard.in_flight_keys.insert(batch_id, in_flight);
            (batch_id, side_ids, taken_deferred)
        };
        let mut rollback = FlushRollback::new(&self.inner, batch_id, taken_deferred);
        let prepared = prepare_immediate_actions_unlocked(
            &side_ids,
            &rollback.deferred,
            decision.actions,
            now_ms,
        );
        let (done_tx, done_rx) = oneshot::channel();
        {
            let mut guard = self.inner.lock_state()?;
            guard.check_open()?;
            for (doc_id, next_deltas) in prepared.deferred_updates {
                if let Some(cached) = guard.doc_cache.get_mut(&doc_id) {
                    cached.deltas_since_base = next_deltas;
                }
            }
            for (doc_id, cached) in prepared.cache_inserts {
                guard.doc_cache.insert(doc_id, cached);
            }
            guard.counters = decision.next_counters;
            let _ = guard.evict_idle_docs(now_ms, self.inner.options.document_retention_ms);
            guard.pending_batches.push_back(QueuedCommit {
                batch_id,
                writes: prepared.writes,
                watch_updates: prepared.watch_updates,
                done_tx,
            });
            rollback.disarm();
        }

        flusher::ensure_flusher(&self.inner)?;
        drop(line_guard);

        match done_rx.await {
            Ok(Ok(())) => Ok(decision.output),
            Ok(Err(err)) => Err(err),
            Err(_) => Err(SessionError::SessionFailed),
        }
    }

    pub async fn snapshot_doc(
        &self,
        address: &DocumentAddress,
    ) -> Result<Option<Arc<JsonObject>>, SessionError> {
        let key = TouchKey::DocumentAddress(address.clone());
        let notify = {
            let guard = self.inner.lock_state()?;
            guard.check_open()?;
            Arc::clone(&guard.gate_notify)
        };
        loop {
            let notified = notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let guard = self.inner.lock_state()?;
                guard.check_open()?;
                if !guard.key_is_unpublished(&key) {
                    if let Some(doc_id) = guard.deferred_by_addr.get(address)
                        && let Some(deferred) = guard.deferred_docs.get(doc_id)
                    {
                        return Ok(Some(Arc::clone(&deferred.current_value)));
                    }
                    break;
                }
            }
            notified.await;
        }

        let addr_owned = address.clone();
        let stored = self
            .inner
            .run_storage(move |s| s.find_document_by_address(&addr_owned, DocumentPoint::Current))
            .await?;
        Ok(stored.map(|doc| Arc::new(doc.value)))
    }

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
            let addr_owned = address.clone();
            let Some(stored) = self
                .inner
                .run_storage(move |s| {
                    s.find_document_by_address(&addr_owned, DocumentPoint::Current)
                })
                .await?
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

    pub fn subscribe_close(&self, listener: CloseListenerFn) -> Result<u64, SessionError> {
        let mut guard = self.inner.lock_state()?;
        if guard.close_listeners_fired {
            drop(guard);
            listener();
            return Ok(0);
        }
        let id = guard.alloc_close_listener_id()?;
        guard.close_listeners.insert(id, listener);
        Ok(id)
    }

    pub fn unsubscribe_close(&self, id: u64) {
        if let Ok(mut guard) = self.inner.state.lock() {
            drop(guard.close_listeners.remove(&id));
        }
    }

    pub fn evict_idle_docs(&self) -> Result<usize, SessionError> {
        let now_ms = self.inner.options.clock.now_ms();
        let mut guard = self.inner.lock_state()?;
        Ok(guard.evict_idle_docs(now_ms, self.inner.options.document_retention_ms))
    }

    #[must_use]
    pub fn cached_doc_count(&self) -> usize {
        self.inner
            .state
            .lock()
            .map_or(0, |guard| guard.doc_cache.len())
    }

    pub fn observe_commits(&self) -> Result<CommitObservation, SessionError> {
        let mut guard = self.inner.lock_state()?;
        guard.check_open()?;
        let (tx, rx) = mpsc::unbounded_channel();
        guard.commit_observers.push(tx);
        Ok(CommitObservation::new(rx))
    }

    pub async fn read_and_observe_commits<R, F>(
        &self,
        callback: F,
    ) -> Result<(R, CommitObservation), SessionError>
    where
        F: AsyncFnOnce(&ReadTx<'_>) -> Result<R, SessionError>,
    {
        let line_guard = self.inner.line_lock.lock().await;
        self.inner.check_open()?;

        if !self.inner.options.read_only
            && let Some(done_rx) = stage_deferred_flush_locked(&self.inner, None)?
        {
            flusher::ensure_flusher(&self.inner)?;
            match done_rx.await {
                Ok(Ok(())) => {}
                Ok(Err(err)) => {
                    drop(line_guard);
                    return Err(err);
                }
                Err(_) => {
                    drop(line_guard);
                    return Err(SessionError::SessionFailed);
                }
            }
        }

        self.inner.wait_for_all_published().await?;
        let read_tx = ReadTx::new(&self.inner);
        let baseline = callback(&read_tx).await?;
        let obs = self.observe_commits()?;
        drop(line_guard);
        Ok((baseline, obs))
    }

    pub(crate) async fn snapshot_tasks_and_observe(
        &self,
    ) -> Result<
        (
            Vec<crate::TaskRecord>,
            Vec<crate::ConversationRecord>,
            CommitObservation,
        ),
        SessionError,
    > {
        let line_guard = self.inner.line_lock.lock().await;
        self.inner.check_open()?;
        self.inner.wait_for_all_published().await?;
        let obs = self.observe_commits()?;
        let (tasks, convs) = self
            .inner
            .run_storage(|s| {
                let mut tasks = Vec::new();
                let mut cursor = None;
                loop {
                    let page = s.scan_tasks(&crate::TaskQuery::default(), 256, cursor)?;
                    tasks.extend(page.items);
                    match page.next {
                        Some(next_cur) => cursor = Some(next_cur),
                        None => break,
                    }
                }
                let mut convs = Vec::new();
                let mut conv_cursor = None;
                loop {
                    let page = s.scan_conversations(
                        &crate::ConversationQuery::default(),
                        256,
                        conv_cursor,
                    )?;
                    convs.extend(page.items);
                    match page.next {
                        Some(next_cur) => conv_cursor = Some(next_cur),
                        None => break,
                    }
                }
                Ok((tasks, convs))
            })
            .await?;
        drop(line_guard);
        Ok((tasks, convs, obs))
    }

    pub async fn flush_deferred(&self) -> Result<(), SessionError> {
        if self.inner.options.read_only {
            return Err(SessionError::ReadOnlySession);
        }
        let line_guard = self.inner.line_lock.lock().await;
        let Some(done_rx) = stage_deferred_flush_locked(&self.inner, None)? else {
            drop(line_guard);
            return Ok(());
        };

        flusher::ensure_flusher(&self.inner)?;
        drop(line_guard);

        match done_rx.await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(err)) => Err(err),
            Err(_) => Err(SessionError::SessionFailed),
        }
    }

    pub async fn close(&self) -> Result<(), SessionError> {
        let line_guard = self.inner.line_lock.lock().await;
        let should_flush = {
            let guard = self.inner.lock_state()?;
            guard.is_open() && !self.inner.options.read_only
        };
        if should_flush && let Some(done_rx) = stage_deferred_flush_locked(&self.inner, None)? {
            flusher::ensure_flusher(&self.inner)?;
            match done_rx.await {
                Ok(Ok(())) => {}
                Ok(Err(err)) => {
                    drop(line_guard);
                    return Err(err);
                }
                Err(_) => {
                    drop(line_guard);
                    return Err(SessionError::SessionFailed);
                }
            }
        }
        self.inner.wait_for_all_published().await?;

        let listeners = {
            let mut guard = self.inner.lock_state()?;
            if guard.is_closed() {
                drop(guard);
                drop(line_guard);
                return Ok(());
            }
            guard.mark_closed();
            let listeners = guard.take_close_listeners();
            guard.end_all_watchers(&WatchEnd::Ended);
            guard.gate_notify.notify_waiters();
            listeners
        };
        self.inner.deferred_timer_notify.notify_waiters();
        drop(line_guard);
        for listener in listeners {
            listener();
        }
        Ok(())
    }

    #[must_use]
    pub fn is_failed(&self) -> bool {
        self.inner.state.lock().is_ok_and(|guard| guard.is_failed())
    }

    #[must_use]
    pub fn clock(&self) -> &dyn Clock {
        self.inner.options.clock.as_ref()
    }

    pub async fn get_conversation(
        &self,
        id: crate::ConversationId,
    ) -> Result<Option<crate::ConversationRecord>, SessionError> {
        self.inner.check_open()?;
        self.inner.wait_for_key(&TouchKey::Conversation(id)).await?;
        self.inner
            .run_storage(move |s| s.get_conversation(id))
            .await
    }

    pub async fn get_entry(
        &self,
        id: crate::EntryId,
    ) -> Result<Option<crate::EntryRecord>, SessionError> {
        self.inner.check_open()?;
        self.inner.wait_for_key(&TouchKey::Entry(id)).await?;
        self.inner.run_storage(move |s| s.get_entry(id)).await
    }

    pub async fn get_submission(
        &self,
        id: crate::SubmissionId,
    ) -> Result<Option<crate::SubmissionRecord>, SessionError> {
        self.inner.check_open()?;
        self.inner.wait_for_key(&TouchKey::Submission(id)).await?;
        self.inner.run_storage(move |s| s.get_submission(id)).await
    }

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
        let q = query.clone();
        self.inner
            .run_storage(move |s| s.scan_entries(&q, limit, cursor))
            .await
    }

    pub async fn scan_all_tasks(&self) -> Result<Vec<crate::TaskRecord>, SessionError> {
        self.inner.check_open()?;
        self.inner.wait_for_all_published().await?;
        self.inner
            .run_storage(|s| {
                let mut out = Vec::new();
                let mut cursor = None;
                loop {
                    let page = s.scan_tasks(&crate::TaskQuery::default(), 256, cursor)?;
                    out.extend(page.items);
                    match page.next {
                        Some(next_cur) => cursor = Some(next_cur),
                        None => break,
                    }
                }
                Ok(out)
            })
            .await
    }

    pub async fn scan_all_conversations(
        &self,
    ) -> Result<Vec<crate::ConversationRecord>, SessionError> {
        self.inner.check_open()?;
        self.inner.wait_for_all_published().await?;
        self.inner
            .run_storage(|s| {
                let mut out = Vec::new();
                let mut cursor = None;
                loop {
                    let page =
                        s.scan_conversations(&crate::ConversationQuery::default(), 256, cursor)?;
                    out.extend(page.items);
                    match page.next {
                        Some(next_cur) => cursor = Some(next_cur),
                        None => break,
                    }
                }
                Ok(out)
            })
            .await
    }

    pub async fn get_task_published(
        &self,
        id: crate::TaskId,
    ) -> Result<Option<crate::TaskRecord>, SessionError> {
        self.inner.check_open()?;
        self.inner.wait_for_key(&TouchKey::Task(id)).await?;
        self.inner.run_storage(move |s| s.get_task(id)).await
    }
}

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Session>();
    assert_send_sync::<ReadTx<'static>>();
};
