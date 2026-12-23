use arc_swap::ArcSwap;
use pcode_backend_core::MonotonicCounter;
use pcode_delta::{JsonObject, Op, PendingOps};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use tokio::sync::{Notify, mpsc};

use crate::watch::{CommitEvent, WatchSender};
use crate::{
    ActiveTaskGraph, CheckpointFn, CommitPublication, ConversationId, ConversationQuery,
    ConversationRecord, DocumentAddress, DocumentId, DocumentPoint, DocumentQuery, DocumentScope,
    DocumentScopeKey, EntryId, Seq, SessionError, SessionOptions, Storage, StorageCounters,
    StorageError, StorageWrite, StoredDocument, SubmissionId, SubmissionQuery, SubmissionRecord,
    SubmissionStatus, TaskEnvelopeData, TaskEnvelopeState, TaskId, TaskQuery, TaskRecord,
    TaskStatus, WatchEnd, WatchFrame,
};

use super::actor::ActorMsg;

pub(super) const MAX_OUTSTANDING: usize = 256;

pub type CloseListenerFn = Arc<dyn Fn() + Send + Sync>;

pub(super) const LIFECYCLE_OPEN: u8 = 0;
pub(super) const LIFECYCLE_CLOSED: u8 = 1;
pub(super) const LIFECYCLE_POISONED: u8 = 2;

#[derive(Debug, Clone)]
pub(super) struct HotDoc {
    pub(super) id: DocumentId,
    pub(super) address: DocumentAddress,
    pub(super) scope: DocumentScope,
    pub(super) version: u32,
    pub(super) value: Arc<JsonObject>,
    pub(super) deltas_since_base: usize,
    pub(super) next_rev_idx: Option<u32>,
    pub(super) created_at: Option<Seq>,
    pub(super) retired_at: Option<Seq>,
    pub(super) retired: bool,
    pub(super) last_accessed_ms: u64,
    pub(super) rewind_history: Vec<(Seq, u32, Arc<JsonObject>)>,
}

impl HotDoc {
    pub(super) fn from_stored(stored: StoredDocument, now_ms: u64) -> Self {
        let value_arc = Arc::new(stored.value);
        let address = stored.record.address();
        let is_rewindable = matches!(
            stored.record.scope,
            DocumentScope::Conversation { policy, .. } if policy.is_rewindable()
        );
        let rewind_history = if is_rewindable {
            vec![(
                stored.record.created_at,
                stored.version,
                Arc::clone(&value_arc),
            )]
        } else {
            Vec::new()
        };
        Self {
            id: stored.record.id,
            address,
            scope: stored.record.scope,
            version: stored.version,
            value: value_arc,
            deltas_since_base: stored.deltas_since_base,
            next_rev_idx: None,
            created_at: Some(stored.record.created_at),
            retired_at: stored.record.retired_at,
            retired: stored.record.retired_at.is_some(),
            last_accessed_ms: now_ms,
            rewind_history,
        }
    }

    pub(super) fn to_stored(&self) -> StoredDocument {
        let fallback_seq = Seq::from(std::num::NonZeroU64::MIN);
        StoredDocument {
            record: crate::DocumentRecord {
                id: self.id,
                kind: self.address.kind.clone(),
                key: self.address.key.clone(),
                scope: self.scope.clone(),
                created_at: self.created_at.unwrap_or(fallback_seq),
                retired_at: self.retired_at,
            },
            version: self.version,
            value: (*self.value).clone(),
            deltas_since_base: self.deltas_since_base,
        }
    }

    pub(super) fn snapshot_at(&self, at: DocumentPoint) -> Option<(u32, Arc<JsonObject>)> {
        match at {
            DocumentPoint::Current => {
                (!self.retired).then(|| (self.version, Arc::clone(&self.value)))
            }
            DocumentPoint::At(seq) => {
                if self.created_at.is_some_and(|c| seq < c) {
                    return None;
                }
                if self.retired_at.is_some_and(|r| seq >= r) {
                    return None;
                }
                self.rewind_history
                    .iter()
                    .rev()
                    .find(|(s, _, _)| *s <= seq)
                    .map(|(_, ver, val)| (*ver, Arc::clone(val)))
            }
        }
    }
}

pub(super) struct DeferredDoc {
    pub(super) address: DocumentAddress,
    pub(super) version: u32,
    pub(super) disk_deltas_since_base: usize,
    pub(super) current_value: Arc<JsonObject>,
    pub(super) pending_ops: PendingOps,
    pub(super) checkpoint_when: CheckpointFn,
    pub(super) deadline_ms: u64,
}

#[derive(Debug, Clone)]
pub(super) struct PublishedDoc {
    pub(super) id: DocumentId,
    pub(super) value: Arc<JsonObject>,
}

#[derive(Debug, Clone, Default)]
pub(super) struct PublishedSnapshot {
    pub(super) last_seq: u64,
    pub(super) conversations: BTreeMap<ConversationId, ConversationRecord>,
    pub(super) active_tasks: BTreeMap<TaskId, TaskRecord>,
    pub(super) failed_terminal_wait_targets: BTreeSet<TaskId>,
    pub(super) hot_docs_by_addr: BTreeMap<DocumentAddress, PublishedDoc>,
    pub(super) deferred_overlay: BTreeMap<DocumentAddress, Arc<JsonObject>>,
    pub(super) conv_latest_head: BTreeMap<ConversationId, Option<EntryId>>,
}

impl PublishedSnapshot {
    pub(super) fn from_working_set(ws: &WorkingSet) -> Self {
        let mut hot_docs_by_addr = BTreeMap::new();
        for doc in ws.hot_docs.values() {
            if !doc.retired {
                hot_docs_by_addr.insert(
                    doc.address.clone(),
                    PublishedDoc {
                        id: doc.id,
                        value: Arc::clone(&doc.value),
                    },
                );
            }
        }
        let mut deferred_overlay = BTreeMap::new();
        for def in ws.deferred.values() {
            deferred_overlay.insert(def.address.clone(), Arc::clone(&def.current_value));
        }
        Self {
            last_seq: ws.counters.last_seq,
            conversations: ws.conversations.clone(),
            active_tasks: ws.live_tasks.clone(),
            failed_terminal_wait_targets: ws.failed_terminal_wait_targets.clone(),
            hot_docs_by_addr,
            deferred_overlay,
            conv_latest_head: ws.conv_latest_head.clone(),
        }
    }

    pub(super) fn to_active_graph(&self) -> ActiveTaskGraph {
        let mut graph = ActiveTaskGraph::from_records(
            self.active_tasks.values().cloned().collect(),
            self.conversations.values().cloned().collect(),
        );
        for &tid in &self.failed_terminal_wait_targets {
            graph.mark_terminal_non_completed(tid);
        }
        graph
    }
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
        cache_insert: Option<(DocumentId, HotDoc)>,
        watch_update: Option<DocWatchUpdate>,
    },
    DocChange(StagedDocChange),
}

pub(super) struct WorkingSet {
    pub(super) counters: StorageCounters,
    pub(super) conversations: BTreeMap<ConversationId, ConversationRecord>,
    pub(super) conv_latest_head: BTreeMap<ConversationId, Option<EntryId>>,
    pub(super) entry_meta: BTreeMap<EntryId, (ConversationId, Seq)>,
    pub(super) live_tasks: BTreeMap<TaskId, TaskRecord>,
    pub(super) failed_terminal_wait_targets: BTreeSet<TaskId>,
    pub(super) live_task_docs: BTreeMap<TaskId, BTreeSet<DocumentId>>,
    pub(super) active_submissions: BTreeMap<SubmissionId, SubmissionRecord>,
    pub(super) hot_docs: BTreeMap<DocumentId, HotDoc>,
    pub(super) addr_index: BTreeMap<DocumentAddress, Option<DocumentId>>,
    pub(super) deferred: BTreeMap<DocumentId, DeferredDoc>,
    pub(super) deferred_by_addr: BTreeMap<DocumentAddress, DocumentId>,
}

struct WarmedDocs {
    hot_docs: BTreeMap<DocumentId, HotDoc>,
    addr_index: BTreeMap<DocumentAddress, Option<DocumentId>>,
    live_task_docs: BTreeMap<TaskId, BTreeSet<DocumentId>>,
}

impl WorkingSet {
    fn warm_failed_wait_targets(
        storage: &dyn Storage,
        live_tasks: &BTreeMap<TaskId, TaskRecord>,
    ) -> Result<BTreeSet<TaskId>, SessionError> {
        let mut failed_terminal_wait_targets = BTreeSet::new();
        for task in live_tasks.values() {
            if let Ok(env) = TaskEnvelopeData::from_record(task)
                && let TaskEnvelopeState::Waiting {
                    on,
                    policy: crate::JoinPolicy::FailFast,
                    ..
                } = env.state
            {
                for target_id in on {
                    if !live_tasks.contains_key(&target_id)
                        && let Some(rec) = storage.get_task(target_id)?
                        && rec.status == TaskStatus::Terminal
                        && TaskEnvelopeData::from_record(&rec)
                            .ok()
                            .and_then(|e| e.state.outcome().cloned())
                            .is_some_and(|o| !o.is_completed())
                    {
                        failed_terminal_wait_targets.insert(target_id);
                    }
                }
            }
        }
        Ok(failed_terminal_wait_targets)
    }

    fn warm_active_docs(
        storage: &dyn Storage,
        conversations: &BTreeMap<ConversationId, ConversationRecord>,
        live_tasks: &BTreeMap<TaskId, TaskRecord>,
        now_ms: u64,
    ) -> Result<WarmedDocs, SessionError> {
        let mut hot_docs = BTreeMap::new();
        let mut addr_index = BTreeMap::new();
        let mut live_task_docs: BTreeMap<TaskId, BTreeSet<DocumentId>> = BTreeMap::new();

        let mut scopes = Vec::with_capacity(
            1usize
                .saturating_add(conversations.len())
                .saturating_add(live_tasks.len()),
        );
        scopes.push(DocumentScopeKey::Session);
        for &cid in conversations.keys() {
            scopes.push(DocumentScopeKey::Conversation(cid));
        }
        for &tid in live_tasks.keys() {
            scopes.push(DocumentScopeKey::Task(tid));
        }
        for scope in scopes {
            let docs = storage.query_documents(&DocumentQuery {
                scope,
                at: DocumentPoint::Current,
                kind: None,
            })?;
            for stored in docs {
                let hot = HotDoc::from_stored(stored, now_ms);
                if let DocumentScope::Task { task_id } = hot.scope {
                    live_task_docs.entry(task_id).or_default().insert(hot.id);
                }
                addr_index.insert(hot.address.clone(), Some(hot.id));
                hot_docs.insert(hot.id, hot);
            }
        }
        Ok(WarmedDocs {
            hot_docs,
            addr_index,
            live_task_docs,
        })
    }

    pub(super) fn warm_from_storage(
        storage: &dyn Storage,
        now_ms: u64,
    ) -> Result<Self, SessionError> {
        let counters = storage.next_counters()?;
        let mut conversations = BTreeMap::new();
        let mut conv_latest_head = BTreeMap::new();
        let mut conv_cursor = None;
        loop {
            let page =
                storage.scan_conversations(&ConversationQuery::default(), 256, conv_cursor)?;
            for conv in page.items {
                let head = storage.latest_active_head(conv.id)?;
                conv_latest_head.insert(conv.id, head);
                conversations.insert(conv.id, conv);
            }
            match page.next {
                Some(next) => conv_cursor = Some(next),
                None => break,
            }
        }

        let mut live_tasks = BTreeMap::new();
        let mut task_cursor = None;
        loop {
            let page = storage.scan_tasks(
                &TaskQuery {
                    exclude_terminal: true,
                    ..TaskQuery::default()
                },
                256,
                task_cursor,
            )?;
            for task in page.items {
                if task.status != TaskStatus::Terminal {
                    live_tasks.insert(task.id, task);
                }
            }
            match page.next {
                Some(next) => task_cursor = Some(next),
                None => break,
            }
        }

        let failed_terminal_wait_targets = Self::warm_failed_wait_targets(storage, &live_tasks)?;

        let mut active_submissions = BTreeMap::new();
        for status in [SubmissionStatus::Queued, SubmissionStatus::Placed] {
            let mut sub_cursor = None;
            loop {
                let page = storage.scan_submissions(
                    &SubmissionQuery {
                        status: Some(status),
                        ..SubmissionQuery::default()
                    },
                    256,
                    sub_cursor,
                )?;
                for sub in page.items {
                    active_submissions.insert(sub.id, sub);
                }
                match page.next {
                    Some(next) => sub_cursor = Some(next),
                    None => break,
                }
            }
        }

        let warmed = Self::warm_active_docs(storage, &conversations, &live_tasks, now_ms)?;

        Ok(Self {
            counters,
            conversations,
            conv_latest_head,
            entry_meta: BTreeMap::new(),
            live_tasks,
            failed_terminal_wait_targets,
            live_task_docs: warmed.live_task_docs,
            active_submissions,
            hot_docs: warmed.hot_docs,
            addr_index: warmed.addr_index,
            deferred: BTreeMap::new(),
            deferred_by_addr: BTreeMap::new(),
        })
    }

    pub(super) fn clear_on_poison(&mut self) {
        self.conversations.clear();
        self.conv_latest_head.clear();
        self.entry_meta.clear();
        self.live_tasks.clear();
        self.failed_terminal_wait_targets.clear();
        self.live_task_docs.clear();
        self.active_submissions.clear();
        self.hot_docs.clear();
        self.addr_index.clear();
        self.deferred.clear();
        self.deferred_by_addr.clear();
    }

    pub(super) fn earliest_deferred_deadline(&self) -> u64 {
        self.deferred
            .values()
            .map(|doc| doc.deadline_ms)
            .min()
            .unwrap_or(u64::MAX)
    }

    pub(super) fn insert_hot_doc(&mut self, doc: HotDoc) {
        if let DocumentScope::Task { task_id } = doc.scope {
            if doc.retired {
                if let Some(set) = self.live_task_docs.get_mut(&task_id) {
                    let _removed = set.remove(&doc.id);
                }
            } else {
                self.live_task_docs
                    .entry(task_id)
                    .or_default()
                    .insert(doc.id);
            }
        }
        if doc.retired {
            if self.addr_index.get(&doc.address) == Some(&Some(doc.id)) {
                self.addr_index.insert(doc.address.clone(), None);
            }
        } else {
            self.addr_index.insert(doc.address.clone(), Some(doc.id));
        }
        self.hot_docs.insert(doc.id, doc);
    }

    pub(super) fn upsert_task(&mut self, task: TaskRecord) {
        let task_id = task.id;
        if task.status == TaskStatus::Terminal {
            let non_completed = TaskEnvelopeData::from_record(&task)
                .ok()
                .and_then(|e| e.state.outcome().cloned())
                .is_some_and(|o| !o.is_completed());
            drop(self.live_tasks.remove(&task_id));
            drop(self.live_task_docs.remove(&task_id));
            if non_completed && self.is_referenced_by_fail_fast_waiter(task_id) {
                self.failed_terminal_wait_targets.insert(task_id);
            }
        } else {
            self.live_tasks.insert(task_id, task);
            let _removed = self.failed_terminal_wait_targets.remove(&task_id);
        }
        self.prune_failed_terminal_wait_targets();
    }

    pub(super) fn upsert_submission(&mut self, sub: SubmissionRecord) {
        if matches!(
            sub.status,
            SubmissionStatus::Done | SubmissionStatus::Unanswered
        ) {
            drop(self.active_submissions.remove(&sub.id));
        } else {
            self.active_submissions.insert(sub.id, sub);
        }
    }

    pub(super) fn evict_idle_docs(
        &mut self,
        now_ms: u64,
        retention_ms: u64,
        watched_addrs: &BTreeSet<DocumentAddress>,
    ) -> usize {
        if retention_ms == u64::MAX {
            return 0;
        }
        let before = self.hot_docs.len();
        let deferred = &self.deferred;
        let mut evicted_addrs = Vec::new();
        self.hot_docs.retain(|doc_id, cached| {
            if deferred.contains_key(doc_id) {
                return true;
            }
            if watched_addrs.contains(&cached.address) {
                return true;
            }
            let keep = now_ms.saturating_sub(cached.last_accessed_ms) < retention_ms;
            if !keep {
                evicted_addrs.push((cached.address.clone(), *doc_id));
            }
            keep
        });
        for (addr, doc_id) in evicted_addrs {
            if self.addr_index.get(&addr) == Some(&Some(doc_id)) {
                let _removed = self.addr_index.remove(&addr);
            }
        }
        before.saturating_sub(self.hot_docs.len())
    }

    fn is_referenced_by_fail_fast_waiter(&self, target_id: TaskId) -> bool {
        self.live_tasks.values().any(|task| {
            !task.abort_requested
                && TaskEnvelopeData::from_record(task).is_ok_and(|env| {
                    matches!(
                        env.state,
                        TaskEnvelopeState::Waiting {
                            ref on,
                            policy: crate::JoinPolicy::FailFast,
                            ..
                        } if on.contains(&target_id)
                    )
                })
        })
    }

    fn prune_failed_terminal_wait_targets(&mut self) {
        if self.failed_terminal_wait_targets.is_empty() {
            return;
        }
        let mut needed = BTreeSet::new();
        for task in self.live_tasks.values() {
            if task.abort_requested {
                continue;
            }
            if let Ok(env) = TaskEnvelopeData::from_record(task)
                && let TaskEnvelopeState::Waiting {
                    on,
                    policy: crate::JoinPolicy::FailFast,
                    ..
                } = env.state
            {
                for tid in on {
                    if self.failed_terminal_wait_targets.contains(&tid) {
                        needed.insert(tid);
                    }
                }
            }
        }
        self.failed_terminal_wait_targets = needed;
    }
}

pub(super) struct CloseRegistry {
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

    pub(super) fn subscribe(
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

    pub(super) fn unsubscribe(&mut self, id: u64) {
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

pub(super) struct WatchRegistry {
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

    pub(super) fn register(&mut self, address: DocumentAddress, sender: WatchSender) {
        if let Some(end) = &self.ended {
            sender.end(end);
            return;
        }
        self.watches.entry(address).or_default().push(sender);
    }

    pub(super) fn notify(&mut self, address: &DocumentAddress, frame: &WatchFrame) {
        if let Some(senders) = self.watches.get_mut(address) {
            senders.retain(|tx| tx.push_frame(frame));
            if senders.is_empty() {
                drop(self.watches.remove(address));
            }
        }
    }

    pub(super) fn watched_addresses(&self) -> BTreeSet<DocumentAddress> {
        self.watches
            .iter()
            .filter(|&(_, senders)| !senders.is_empty())
            .map(|(addr, _)| addr.clone())
            .collect()
    }

    pub(super) fn end_all(&mut self, end: &WatchEnd) {
        self.ended = Some(end.clone());
        for senders in self.watches.values_mut() {
            for tx in senders.drain(..) {
                tx.end(end);
            }
        }
        self.watches.clear();
    }
}

pub(super) struct ObserverRegistry {
    observers: Vec<mpsc::UnboundedSender<CommitEvent>>,
    ended: Option<WatchEnd>,
}

impl ObserverRegistry {
    pub(super) const fn new() -> Self {
        Self {
            observers: Vec::new(),
            ended: None,
        }
    }

    pub(super) fn register(&mut self, tx: mpsc::UnboundedSender<CommitEvent>) {
        if let Some(end) = &self.ended {
            let _sent = tx.send(CommitEvent::End(end.clone()));
            return;
        }
        self.observers.push(tx);
    }

    pub(super) fn notify(&mut self, seq: Seq, writes: Vec<StorageWrite>) {
        let publication = CommitPublication { seq, writes };
        self.observers
            .retain(|tx| tx.send(CommitEvent::Commit(publication.clone())).is_ok());
    }

    pub(super) fn end_all(&mut self, end: &WatchEnd) {
        self.ended = Some(end.clone());
        for tx in self.observers.drain(..) {
            let _sent = tx.send(CommitEvent::End(end.clone()));
        }
    }
}

pub(super) struct SessionShared {
    pub(super) storage: Arc<dyn Storage>,
    pub(super) options: SessionOptions,
    pub(super) published: ArcSwap<PublishedSnapshot>,
    pub(super) lifecycle: AtomicU8,
    pub(super) cached_doc_count: AtomicUsize,
    pub(super) deferred_earliest_ms: AtomicU64,
    pub(super) deferred_timer_running: AtomicBool,
    pub(super) deferred_timer_notify: Arc<Notify>,
    pub(super) close_registry: Mutex<CloseRegistry>,
    pub(super) watch_registry: Mutex<WatchRegistry>,
    pub(super) observer_registry: Mutex<ObserverRegistry>,
}

impl SessionShared {
    pub(super) fn new(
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
            close_registry: Mutex::new(CloseRegistry::new()),
            watch_registry: Mutex::new(WatchRegistry::new()),
            observer_registry: Mutex::new(ObserverRegistry::new()),
        }
    }

    pub(super) fn check_open(&self) -> Result<(), SessionError> {
        match self.lifecycle.load(Ordering::Acquire) {
            LIFECYCLE_OPEN => Ok(()),
            LIFECYCLE_CLOSED => Err(SessionError::SessionClosed),
            _ => Err(SessionError::SessionFailed),
        }
    }

    pub(super) fn is_open(&self) -> bool {
        self.lifecycle.load(Ordering::Acquire) == LIFECYCLE_OPEN
    }

    pub(super) fn is_failed(&self) -> bool {
        self.lifecycle.load(Ordering::Acquire) == LIFECYCLE_POISONED
    }

    pub(super) fn is_closed(&self) -> bool {
        self.lifecycle.load(Ordering::Acquire) == LIFECYCLE_CLOSED
    }

    pub(super) fn mark_closed(&self) {
        let _prev = self.lifecycle.compare_exchange(
            LIFECYCLE_OPEN,
            LIFECYCLE_CLOSED,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }

    pub(super) fn mark_poisoned(&self) {
        self.lifecycle.store(LIFECYCLE_POISONED, Ordering::Release);
    }

    pub(super) fn lock_close(&self) -> Result<MutexGuard<'_, CloseRegistry>, SessionError> {
        self.close_registry.lock().map_err(|err| {
            SessionError::Storage(StorageError::Backend {
                detail: format!("close registry mutex poisoned: {err}"),
            })
        })
    }

    pub(super) fn lock_watches(&self) -> Result<MutexGuard<'_, WatchRegistry>, SessionError> {
        self.watch_registry.lock().map_err(|err| {
            SessionError::Storage(StorageError::Backend {
                detail: format!("watch registry mutex poisoned: {err}"),
            })
        })
    }

    pub(super) fn lock_observers(&self) -> Result<MutexGuard<'_, ObserverRegistry>, SessionError> {
        self.observer_registry.lock().map_err(|err| {
            SessionError::Storage(StorageError::Backend {
                detail: format!("observer registry mutex poisoned: {err}"),
            })
        })
    }

    pub(super) fn fire_close_listeners(&self) {
        let listeners = self
            .close_registry
            .lock()
            .map_or_else(|_| Vec::new(), |mut guard| guard.take_listeners());
        for listener in listeners {
            listener();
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

pub(super) struct SessionInner {
    pub(super) shared: Arc<SessionShared>,
    pub(super) actor_tx: mpsc::Sender<ActorMsg>,
}

impl SessionInner {
    pub(super) const fn new(shared: Arc<SessionShared>, actor_tx: mpsc::Sender<ActorMsg>) -> Self {
        Self { shared, actor_tx }
    }
}
