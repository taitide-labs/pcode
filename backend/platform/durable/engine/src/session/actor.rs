use pcode_delta::{JsonObject, PendingOps, PendingTake};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use tokio::sync::{mpsc, oneshot};

use crate::{
    ActiveTaskGraph, CheckpointInfo, CommitObservation, CommitOutcome, ConversationId,
    ConversationRecord, DocumentAddress, DocumentContent, DocumentId, DocumentPoint, DocumentScope,
    DocumentWatch, EntryId, Seq, SessionError, Storage, StorageError, StorageWrite,
    TaskEnvelopeData, TaskRecord, TaskStatus, WatchEnd, WatchFrame,
};

use super::state::{
    DeferredDoc, DocWatchUpdate, HotDoc, PublishedDoc, PublishedSnapshot, SessionShared,
    StagedAction, StagedDocChange, WorkingSet,
};
use super::tx::{CommitDecision, ReadTx};
use super::{CommitOptions, Persistence};

pub(super) type FinishFn = Box<dyn FnOnce(Result<(), SessionError>) + Send>;

pub(super) struct ExecutedWrite {
    pub(super) options: CommitOptions,
    pub(super) decision: CommitDecision<()>,
    pub(super) finish: FinishFn,
}

pub(super) enum CommitJobOutcome {
    Executed(Box<ExecutedWrite>),
    CallbackErr(Box<dyn FnOnce(Option<SessionError>) + Send>),
}

pub(super) trait CommitJob: Send + 'static {
    fn run(
        self: Box<Self>,
        ws: &WorkingSet,
        storage: &dyn Storage,
        now_ms: u64,
        read_only_session: bool,
    ) -> CommitJobOutcome;
    fn fail(self: Box<Self>, err: SessionError);
}

pub(super) struct ClosureCommitJob<R, F> {
    pub(super) options: CommitOptions,
    pub(super) callback: F,
    pub(super) reply: oneshot::Sender<Result<R, SessionError>>,
}

impl<R, F> CommitJob for ClosureCommitJob<R, F>
where
    R: Send + 'static,
    F: FnOnce(ReadTx<'_>) -> Result<CommitDecision<R>, SessionError> + Send + 'static,
{
    fn run(
        self: Box<Self>,
        ws: &WorkingSet,
        storage: &dyn Storage,
        now_ms: u64,
        read_only_session: bool,
    ) -> CommitJobOutcome {
        let Self {
            options,
            callback,
            reply,
        } = *self;
        let read_tx = ReadTx::new(ws, storage, now_ms, read_only_session);
        match callback(read_tx) {
            Ok(decision) => {
                let output = decision.output;
                let unit_decision = CommitDecision {
                    output: (),
                    actions: decision.actions,
                    touched_deferred_ids: decision.touched_deferred_ids,
                    touched_deferred_addrs: decision.touched_deferred_addrs,
                    next_counters: decision.next_counters,
                    prefetched_docs: decision.prefetched_docs,
                    prefetched_entries: decision.prefetched_entries,
                    extra_failed_terminal_wait_targets: decision.extra_failed_terminal_wait_targets,
                };
                CommitJobOutcome::Executed(Box::new(ExecutedWrite {
                    options,
                    decision: unit_decision,
                    finish: Box::new(move |res| {
                        let _sent = reply.send(res.map(|()| output));
                    }),
                }))
            }
            Err(err) => CommitJobOutcome::CallbackErr(Box::new(move |override_err| {
                let _sent = reply.send(Err(override_err.unwrap_or(err)));
            })),
        }
    }

    fn fail(self: Box<Self>, err: SessionError) {
        let _sent = self.reply.send(Err(err));
    }
}

pub(super) trait ReadAndObserveJob: Send + 'static {
    fn run(
        self: Box<Self>,
        ws: &WorkingSet,
        storage: &dyn Storage,
        now_ms: u64,
        read_only_session: bool,
        shared: &SessionShared,
    );
    fn fail(self: Box<Self>, err: SessionError);
}

pub(super) struct ClosureReadAndObserveJob<R, F> {
    pub(super) callback: F,
    pub(super) reply: oneshot::Sender<Result<(R, CommitObservation), SessionError>>,
}

impl<R, F> ReadAndObserveJob for ClosureReadAndObserveJob<R, F>
where
    R: Send + 'static,
    F: FnOnce(&ReadTx<'_>) -> Result<R, SessionError> + Send + 'static,
{
    fn run(
        self: Box<Self>,
        ws: &WorkingSet,
        storage: &dyn Storage,
        now_ms: u64,
        read_only_session: bool,
        shared: &SessionShared,
    ) {
        let Self { callback, reply } = *self;
        let read_tx = ReadTx::new(ws, storage, now_ms, read_only_session);
        let result = callback(&read_tx).and_then(|baseline| {
            let mut observers = shared.lock_observers()?;
            let (tx, rx) = mpsc::unbounded_channel();
            observers.register(tx);
            Ok((baseline, CommitObservation::new(rx)))
        });
        let _sent = reply.send(result);
    }

    fn fail(self: Box<Self>, err: SessionError) {
        let _sent = self.reply.send(Err(err));
    }
}

pub(super) enum ActorMsg {
    Commit(Box<dyn CommitJob>),
    FlushDeferred {
        due_at_ms: Option<u64>,
        reply: oneshot::Sender<Result<(), SessionError>>,
    },
    WatchDoc {
        address: DocumentAddress,
        reply: oneshot::Sender<Result<Option<DocumentWatch>, SessionError>>,
    },
    ReadAndObserve(Box<dyn ReadAndObserveJob>),
    SnapshotActiveAndObserve {
        reply: oneshot::Sender<Result<(ActiveTaskGraph, CommitObservation), SessionError>>,
    },
    EvictIdleDocs {
        now_ms: u64,
        reply: std::sync::mpsc::SyncSender<Result<usize, SessionError>>,
    },
    Close {
        reply: oneshot::Sender<Result<(), SessionError>>,
    },
}

enum PublishedDocOp {
    Upsert(DocumentAddress, PublishedDoc),
    Retire(DocumentAddress, DocumentId),
}

#[derive(Default)]
struct SnapshotDelta {
    conversations: Vec<ConversationRecord>,
    entry_heads: Vec<(ConversationId, EntryId)>,
    tasks: Vec<TaskRecord>,
    failed_terminal_wait_targets: BTreeSet<crate::TaskId>,
    doc_ops: Vec<PublishedDocOp>,
    removed_deferred_addrs: Vec<DocumentAddress>,
}

struct PreparedBatch {
    writes: Vec<StorageWrite>,
    watch_updates: Vec<DocWatchUpdate>,
    delta: SnapshotDelta,
    finish: FinishFn,
}

struct CommitActor {
    shared: Arc<SessionShared>,
    actor_weak: mpsc::WeakSender<ActorMsg>,
    ws: WorkingSet,
    published_state: PublishedSnapshot,
    rx: mpsc::Receiver<ActorMsg>,
    pending: VecDeque<ActorMsg>,
}

pub(super) fn spawn_commit_actor(
    shared: Arc<SessionShared>,
    actor_weak: mpsc::WeakSender<ActorMsg>,
    ws: WorkingSet,
    published_state: PublishedSnapshot,
    rx: mpsc::Receiver<ActorMsg>,
) -> Result<(), SessionError> {
    std::thread::Builder::new()
        .name("pcode-durable-commit".to_owned())
        .spawn(move || {
            let mut actor = CommitActor {
                shared,
                actor_weak,
                ws,
                published_state,
                rx,
                pending: VecDeque::new(),
            };
            actor.run();
        })
        .map_err(|err| {
            SessionError::Storage(StorageError::Backend {
                detail: format!("failed to spawn commit actor thread: {err}"),
            })
        })?;
    Ok(())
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

fn compute_rev_and_prune(
    scope: &DocumentScope,
    content: &DocumentContent,
    current_next_rev: Option<u32>,
) -> (Option<u32>, bool, Option<u32>) {
    let is_base = matches!(content, DocumentContent::Base { .. });
    let keep_history = matches!(
        scope,
        DocumentScope::Conversation { policy, .. } if policy.is_rewindable()
    );
    let prune_prior = is_base && !keep_history;
    if prune_prior {
        return (Some(0), true, Some(1));
    }
    match current_next_rev {
        Some(r) => (Some(r), false, r.checked_add(1)),
        None => (None, false, None),
    }
}

fn receipt_for(receipts: &[(usize, Seq)], index: usize) -> Option<Seq> {
    receipts
        .iter()
        .find_map(|(i, seq)| if *i == index { Some(*seq) } else { None })
}

fn fail_msg(msg: ActorMsg, err: SessionError) {
    match msg {
        ActorMsg::Commit(job) => job.fail(err),
        ActorMsg::FlushDeferred { reply, .. } => {
            let _sent = reply.send(Err(err));
        }
        ActorMsg::WatchDoc { reply, .. } => {
            let _sent = reply.send(Err(err));
        }
        ActorMsg::ReadAndObserve(job) => job.fail(err),
        ActorMsg::SnapshotActiveAndObserve { reply } => {
            let _sent = reply.send(Err(err));
        }
        ActorMsg::EvictIdleDocs { reply, .. } => {
            let _sent = reply.send(Ok(0));
        }
        ActorMsg::Close { reply } => {
            let _sent = reply.send(Ok(()));
        }
    }
}

impl CommitActor {
    fn run(&mut self) {
        while let Some(first) = self.rx.blocking_recv() {
            self.pending.push_back(first);
            while self.pending.len() < super::state::MAX_OUTSTANDING {
                match self.rx.try_recv() {
                    Ok(msg) => self.pending.push_back(msg),
                    Err(_) => break,
                }
            }
            self.process_pending();
        }
    }

    fn process_pending(&mut self) {
        let mut group: Vec<PreparedBatch> = Vec::new();

        while let Some(msg) = self.pending.pop_front() {
            if self.shared.is_failed() {
                self.flush_group(&mut group);
                self.handle_non_open_msg(msg, SessionError::SessionFailed);
                continue;
            }
            if self.shared.is_closed() {
                self.flush_group(&mut group);
                self.handle_non_open_msg(msg, SessionError::SessionClosed);
                continue;
            }

            match msg {
                ActorMsg::Commit(job) => {
                    self.handle_commit_job(job, &mut group);
                }
                ActorMsg::FlushDeferred { due_at_ms, reply } => {
                    if self.shared.options.read_only {
                        let _sent = reply.send(Err(SessionError::ReadOnlySession));
                        continue;
                    }
                    if let Some(batch) = self.stage_deferred_flush(due_at_ms, reply) {
                        group.push(batch);
                    }
                }
                ActorMsg::WatchDoc { address, reply } => {
                    self.flush_group(&mut group);
                    if !self.shared.is_open() {
                        let err = if self.shared.is_failed() {
                            SessionError::SessionFailed
                        } else {
                            SessionError::SessionClosed
                        };
                        let _sent = reply.send(Err(err));
                        continue;
                    }
                    self.handle_watch_doc(address, reply);
                }
                ActorMsg::ReadAndObserve(job) => {
                    self.flush_group(&mut group);
                    if !self.shared.is_open() {
                        let err = if self.shared.is_failed() {
                            SessionError::SessionFailed
                        } else {
                            SessionError::SessionClosed
                        };
                        job.fail(err);
                        continue;
                    }
                    if !self.shared.options.read_only && !self.ws.deferred.is_empty() {
                        let (tx, _rx) = oneshot::channel();
                        if let Some(batch) = self.stage_deferred_flush(None, tx) {
                            group.push(batch);
                            self.flush_group(&mut group);
                        }
                        if !self.shared.is_open() {
                            job.fail(SessionError::SessionFailed);
                            continue;
                        }
                    }
                    let now_ms = self.shared.options.clock.now_ms();
                    job.run(
                        &self.ws,
                        self.shared.storage.as_ref(),
                        now_ms,
                        self.shared.options.read_only,
                        &self.shared,
                    );
                }
                ActorMsg::SnapshotActiveAndObserve { reply } => {
                    self.flush_group(&mut group);
                    if !self.shared.is_open() {
                        let err = if self.shared.is_failed() {
                            SessionError::SessionFailed
                        } else {
                            SessionError::SessionClosed
                        };
                        let _sent = reply.send(Err(err));
                        continue;
                    }
                    self.handle_snapshot_active_and_observe(reply);
                }
                ActorMsg::EvictIdleDocs { now_ms, reply } => {
                    self.flush_group(&mut group);
                    let res = self.handle_evict_idle_docs(now_ms);
                    let _sent = reply.send(res);
                }
                ActorMsg::Close { reply } => {
                    self.handle_close(&mut group, reply);
                }
            }
        }

        self.flush_group(&mut group);
    }

    fn handle_non_open_msg(&mut self, msg: ActorMsg, err: SessionError) {
        if let ActorMsg::Close { reply } = msg {
            if self.shared.is_failed() {
                self.shared.mark_closed();
                self.shared.fire_close_listeners();
            }
            let _sent = reply.send(Ok(()));
            return;
        }
        fail_msg(msg, err);
    }

    fn handle_commit_job(&mut self, job: Box<dyn CommitJob>, group: &mut Vec<PreparedBatch>) {
        let now_ms = self.shared.options.clock.now_ms();
        let outcome = job.run(
            &self.ws,
            self.shared.storage.as_ref(),
            now_ms,
            self.shared.options.read_only,
        );
        let exec = match outcome {
            CommitJobOutcome::CallbackErr(finish) => {
                if group.is_empty() {
                    finish(None);
                } else {
                    self.flush_group(group);
                    if self.shared.is_open() {
                        finish(None);
                    } else {
                        finish(Some(SessionError::SessionFailed));
                    }
                }
                return;
            }
            CommitJobOutcome::Executed(exec) => *exec,
        };

        for (doc_id, hot) in exec.decision.prefetched_docs.clone() {
            if !self.ws.hot_docs.contains_key(&doc_id) {
                self.ws.insert_hot_doc(hot);
            }
        }
        for (eid, (cid, seq_opt)) in &exec.decision.prefetched_entries {
            if let Some(seq) = seq_opt {
                self.ws.entry_meta.entry(*eid).or_insert((*cid, *seq));
            }
        }

        if let Persistence::Deferred { within_ms } = exec.options.persistence
            && exec.decision.is_deferred_eligible()
        {
            if self.shared.options.read_only {
                (exec.finish)(Err(SessionError::ReadOnlySession));
                return;
            }
            self.flush_group(group);
            if !self.shared.is_open() {
                (exec.finish)(Err(SessionError::SessionFailed));
                return;
            }
            self.apply_deferred_commit(exec.decision.actions, now_ms, within_ms);
            (exec.finish)(Ok(()));
            return;
        }

        let touched_deferred = self.collect_touched_deferred_ids(
            &exec.decision.touched_deferred_ids,
            &exec.decision.touched_deferred_addrs,
        );
        if exec.decision.actions.is_empty() && touched_deferred.is_empty() {
            if !group.is_empty() {
                self.flush_group(group);
                if !self.shared.is_open() {
                    (exec.finish)(Err(SessionError::SessionFailed));
                    return;
                }
            }
            (exec.finish)(Ok(()));
            return;
        }
        if self.shared.options.read_only {
            (exec.finish)(Err(SessionError::ReadOnlySession));
            return;
        }

        let batch = self.stage_immediate_commit(
            exec.decision,
            touched_deferred,
            now_ms,
            exec.finish,
            group.len(),
        );
        group.push(batch);
    }

    fn collect_touched_deferred_ids(
        &self,
        ids: &BTreeSet<DocumentId>,
        addrs: &BTreeSet<DocumentAddress>,
    ) -> Vec<DocumentId> {
        if self.ws.deferred.is_empty() {
            return Vec::new();
        }
        let mut out = BTreeSet::new();
        for &id in ids {
            if self.ws.deferred.contains_key(&id) {
                out.insert(id);
            }
        }
        for addr in addrs {
            if let Some(id) = self.ws.deferred_by_addr.get(addr)
                && self.ws.deferred.contains_key(id)
            {
                out.insert(*id);
            }
        }
        out.into_iter().collect()
    }

    fn apply_deferred_commit(&mut self, actions: Vec<StagedAction>, now_ms: u64, within_ms: u64) {
        let deadline_ms = now_ms.saturating_add(within_ms);
        let mut frames = Vec::new();
        for action in actions {
            let StagedAction::DocChange(change) = action else {
                continue;
            };
            let next_arc = Arc::clone(&change.next_value);
            let address = change.address.clone();
            let frame_ops = change.ops.clone();

            if let Some(existing) = self.ws.deferred.get_mut(&change.id) {
                existing.pending_ops.push(&change.ops);
                existing.current_value = Arc::clone(&next_arc);
                existing.deadline_ms = existing.deadline_ms.min(deadline_ms);
            } else {
                let mut pending_ops = PendingOps::new();
                pending_ops.push(&change.ops);
                self.ws.deferred_by_addr.insert(address.clone(), change.id);
                self.ws.deferred.insert(
                    change.id,
                    DeferredDoc {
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

            if let Some(hot) = self.ws.hot_docs.get_mut(&change.id) {
                hot.version = change.version;
                hot.value = Arc::clone(&next_arc);
                hot.last_accessed_ms = now_ms;
            } else {
                self.ws.insert_hot_doc(HotDoc {
                    id: change.id,
                    address: address.clone(),
                    scope: change.scope,
                    version: change.version,
                    value: Arc::clone(&next_arc),
                    deltas_since_base: change.deltas_since_base,
                    next_rev_idx: None,
                    created_at: None,
                    retired_at: None,
                    retired: false,
                    last_accessed_ms: now_ms,
                    rewind_history: Vec::new(),
                    rewind_history_complete: false,
                });
            }

            self.published_state
                .deferred_overlay
                .insert(address.clone(), Arc::clone(&next_arc));
            frames.push(DocWatchUpdate {
                address,
                frame: WatchFrame {
                    value: next_arc,
                    ops: frame_ops,
                    retired: false,
                },
            });
        }

        let watched = self
            .shared
            .watch_registry
            .lock()
            .map_or_else(|_| BTreeSet::new(), |g| g.watched_addresses());
        let evicted =
            self.ws
                .evict_idle_docs(now_ms, self.shared.options.document_retention_ms, &watched);
        if evicted > 0 {
            self.rebuild_published_hot_docs();
        }
        self.publish_snapshot_now();

        if let Ok(mut watches) = self.shared.watch_registry.lock() {
            for upd in frames {
                watches.notify(&upd.address, &upd.frame);
            }
        }
        self.sync_deferred_deadline_atomic();
        super::ensure_deferred_timer_from_shared(&self.shared, &self.actor_weak);
        self.shared.deferred_timer_notify.notify_one();
    }

    fn flush_touched_deferred_into_batch(
        &mut self,
        touched_deferred: Vec<DocumentId>,
        directly_mutated: &BTreeSet<DocumentId>,
        now_ms: u64,
        writes: &mut Vec<StorageWrite>,
        delta: &mut SnapshotDelta,
    ) {
        for doc_id in touched_deferred {
            if directly_mutated.contains(&doc_id) {
                continue;
            }
            if let Some(mut deferred) = self.ws.deferred.remove(&doc_id) {
                let _removed = self.ws.deferred_by_addr.remove(&deferred.address);
                let (content, next_deltas) = content_from_pending(
                    deferred.version,
                    &deferred.current_value,
                    &mut deferred.pending_ops,
                    deferred.disk_deltas_since_base,
                    &deferred.checkpoint_when,
                );
                let (rev_idx, prune_prior, next_rev) = self
                    .ws
                    .hot_docs
                    .get(&doc_id)
                    .map_or((None, false, None), |hot| {
                        compute_rev_and_prune(&hot.scope, &content, hot.next_rev_idx)
                    });
                if let Some(hot) = self.ws.hot_docs.get_mut(&doc_id) {
                    hot.deltas_since_base = next_deltas;
                    hot.next_rev_idx = next_rev;
                    hot.last_accessed_ms = now_ms;
                }
                delta.removed_deferred_addrs.push(deferred.address.clone());
                delta.doc_ops.push(PublishedDocOp::Upsert(
                    deferred.address,
                    PublishedDoc {
                        id: doc_id,
                        value: Arc::clone(&deferred.current_value),
                    },
                ));
                writes.push(StorageWrite::DocumentChange {
                    id: doc_id,
                    content,
                    rev_idx,
                    prune_prior_revisions: prune_prior,
                });
            }
        }
    }

    fn apply_doc_change_to_batch(
        &mut self,
        change: StagedDocChange,
        speculative_seq: Seq,
        now_ms: u64,
        writes: &mut Vec<StorageWrite>,
        watch_updates: &mut Vec<DocWatchUpdate>,
        delta: &mut SnapshotDelta,
    ) {
        let deferred = self.ws.deferred.remove(&change.id);
        if let Some(ref def) = deferred {
            let _removed = self.ws.deferred_by_addr.remove(&def.address);
            delta.removed_deferred_addrs.push(def.address.clone());
        }
        let (content, next_deltas) = doc_change_content(&change, deferred.as_ref());
        let cur_next_rev = self
            .ws
            .hot_docs
            .get(&change.id)
            .and_then(|hot| hot.next_rev_idx);
        let (rev_idx, prune_prior, next_rev) =
            compute_rev_and_prune(&change.scope, &content, cur_next_rev);

        let is_rewindable = matches!(
            change.scope,
            DocumentScope::Conversation { policy, .. } if policy.is_rewindable()
        );
        if let Some(hot) = self.ws.hot_docs.get_mut(&change.id) {
            hot.version = change.version;
            hot.value = Arc::clone(&change.next_value);
            hot.deltas_since_base = next_deltas;
            hot.next_rev_idx = next_rev;
            hot.last_accessed_ms = now_ms;
            if is_rewindable {
                hot.rewind_history.push((
                    speculative_seq,
                    change.version,
                    Arc::clone(&change.next_value),
                ));
            }
        } else {
            let mut rewind_history = Vec::new();
            if is_rewindable {
                rewind_history.push((
                    speculative_seq,
                    change.version,
                    Arc::clone(&change.next_value),
                ));
            }
            self.ws.insert_hot_doc(HotDoc {
                id: change.id,
                address: change.address.clone(),
                scope: change.scope,
                version: change.version,
                value: Arc::clone(&change.next_value),
                deltas_since_base: next_deltas,
                next_rev_idx: next_rev,
                created_at: Some(speculative_seq),
                retired_at: None,
                retired: false,
                last_accessed_ms: now_ms,
                rewind_history,
                rewind_history_complete: false,
            });
        }

        delta.doc_ops.push(PublishedDocOp::Upsert(
            change.address.clone(),
            PublishedDoc {
                id: change.id,
                value: Arc::clone(&change.next_value),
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
            rev_idx,
            prune_prior_revisions: prune_prior,
        });
    }

    fn stage_immediate_commit(
        &mut self,
        decision: CommitDecision<()>,
        touched_deferred: Vec<DocumentId>,
        now_ms: u64,
        finish: FinishFn,
        batch_offset: usize,
    ) -> PreparedBatch {
        let speculative_seq_raw = self
            .ws
            .counters
            .last_seq
            .saturating_add(u64::try_from(batch_offset).unwrap_or(0))
            .saturating_add(1);
        let speculative_seq =
            Seq::new(speculative_seq_raw).unwrap_or_else(|| Seq::from(std::num::NonZeroU64::MIN));

        let directly_mutated: BTreeSet<DocumentId> = decision
            .actions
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

        let mut writes = Vec::with_capacity(
            touched_deferred
                .len()
                .saturating_add(decision.actions.len()),
        );
        let mut watch_updates = Vec::new();
        let mut delta = SnapshotDelta::default();

        self.flush_touched_deferred_into_batch(
            touched_deferred,
            &directly_mutated,
            now_ms,
            &mut writes,
            &mut delta,
        );

        for action in decision.actions {
            match action {
                StagedAction::Direct {
                    write,
                    cache_insert,
                    watch_update,
                } => {
                    if let StorageWrite::DocumentRetire { id } = write.as_ref()
                        && let Some(deferred) = self.ws.deferred.remove(id)
                    {
                        let _removed = self.ws.deferred_by_addr.remove(&deferred.address);
                        delta.removed_deferred_addrs.push(deferred.address);
                    }
                    self.apply_direct_write_to_ws(
                        write.as_ref(),
                        cache_insert,
                        speculative_seq,
                        &mut delta,
                    );
                    if let Some(upd) = watch_update {
                        watch_updates.push(upd);
                    }
                    writes.push(*write);
                }
                StagedAction::DocChange(change) => {
                    self.apply_doc_change_to_batch(
                        change,
                        speculative_seq,
                        now_ms,
                        &mut writes,
                        &mut watch_updates,
                        &mut delta,
                    );
                }
            }
        }

        self.ws.counters = decision.next_counters;
        for tid in decision.extra_failed_terminal_wait_targets {
            if !self.ws.live_tasks.contains_key(&tid) {
                self.ws.failed_terminal_wait_targets.insert(tid);
            }
        }
        delta
            .failed_terminal_wait_targets
            .clone_from(&self.ws.failed_terminal_wait_targets);
        PreparedBatch {
            writes,
            watch_updates,
            delta,
            finish,
        }
    }

    fn apply_direct_write_to_ws(
        &mut self,
        write: &StorageWrite,
        cache_insert: Option<(DocumentId, HotDoc)>,
        speculative_seq: Seq,
        delta: &mut SnapshotDelta,
    ) {
        match write {
            StorageWrite::Conversation { value } => {
                self.ws.conversations.insert(value.id, value.clone());
                self.ws.conv_latest_head.entry(value.id).or_insert(None);
                delta.conversations.push(value.clone());
            }
            StorageWrite::Entry { value } => {
                self.ws
                    .entry_meta
                    .insert(value.id, (value.conversation_id, speculative_seq));
                if let Some(head) = value.head {
                    self.ws
                        .conv_latest_head
                        .insert(value.conversation_id, Some(head));
                    delta.entry_heads.push((value.conversation_id, head));
                }
            }
            StorageWrite::Task { value } => {
                self.ws.upsert_task(value.clone());
                delta.tasks.push(value.clone());
            }
            StorageWrite::Submission { value } => {
                self.ws.upsert_submission(value.clone());
            }
            StorageWrite::DocumentCreate { .. } | StorageWrite::DocumentCopy { .. } => {
                if let Some((_id, mut hot)) = cache_insert {
                    hot.created_at = Some(speculative_seq);
                    if matches!(
                        hot.scope,
                        DocumentScope::Conversation { policy, .. } if policy.is_rewindable()
                    ) {
                        hot.rewind_history.push((
                            speculative_seq,
                            hot.version,
                            Arc::clone(&hot.value),
                        ));
                    }
                    delta.doc_ops.push(PublishedDocOp::Upsert(
                        hot.address.clone(),
                        PublishedDoc {
                            id: hot.id,
                            value: Arc::clone(&hot.value),
                        },
                    ));
                    self.ws.insert_hot_doc(hot);
                }
            }
            StorageWrite::DocumentRetire { id } => {
                if let Some((_doc_id, mut hot)) = cache_insert {
                    hot.retired = true;
                    hot.retired_at = Some(speculative_seq);
                    delta
                        .doc_ops
                        .push(PublishedDocOp::Retire(hot.address.clone(), *id));
                    self.ws.insert_hot_doc(hot);
                } else if let Some(hot) = self.ws.hot_docs.get_mut(id) {
                    hot.retired = true;
                    hot.retired_at = Some(speculative_seq);
                    let addr = hot.address.clone();
                    if self.ws.addr_index.get(&addr) == Some(&Some(*id)) {
                        self.ws.addr_index.insert(addr.clone(), None);
                    }
                    delta.doc_ops.push(PublishedDocOp::Retire(addr, *id));
                }
            }
            StorageWrite::DocumentChange { .. } => {}
        }
    }

    fn stage_deferred_flush(
        &mut self,
        due_at_ms: Option<u64>,
        reply: oneshot::Sender<Result<(), SessionError>>,
    ) -> Option<PreparedBatch> {
        if self.ws.deferred.is_empty() {
            let _sent = reply.send(Ok(()));
            return None;
        }
        let ids: Vec<DocumentId> = match due_at_ms {
            None => self.ws.deferred.keys().copied().collect(),
            Some(now_ms) => self
                .ws
                .deferred
                .iter()
                .filter_map(|(id, doc)| (doc.deadline_ms <= now_ms).then_some(*id))
                .collect(),
        };
        if ids.is_empty() {
            let _sent = reply.send(Ok(()));
            return None;
        }

        let now_ms = self.shared.options.clock.now_ms();
        let mut writes = Vec::with_capacity(ids.len());
        let mut delta = SnapshotDelta::default();
        for id in ids {
            if let Some(mut deferred) = self.ws.deferred.remove(&id) {
                let _removed = self.ws.deferred_by_addr.remove(&deferred.address);
                let (content, next_deltas) = content_from_pending(
                    deferred.version,
                    &deferred.current_value,
                    &mut deferred.pending_ops,
                    deferred.disk_deltas_since_base,
                    &deferred.checkpoint_when,
                );
                let (rev_idx, prune_prior, next_rev) = self
                    .ws
                    .hot_docs
                    .get(&id)
                    .map_or((None, false, None), |hot| {
                        compute_rev_and_prune(&hot.scope, &content, hot.next_rev_idx)
                    });
                if let Some(hot) = self.ws.hot_docs.get_mut(&id) {
                    hot.deltas_since_base = next_deltas;
                    hot.next_rev_idx = next_rev;
                    hot.last_accessed_ms = now_ms;
                }
                delta.removed_deferred_addrs.push(deferred.address.clone());
                delta.doc_ops.push(PublishedDocOp::Upsert(
                    deferred.address,
                    PublishedDoc {
                        id,
                        value: Arc::clone(&deferred.current_value),
                    },
                ));
                writes.push(StorageWrite::DocumentChange {
                    id,
                    content,
                    rev_idx,
                    prune_prior_revisions: prune_prior,
                });
            }
        }

        delta
            .failed_terminal_wait_targets
            .clone_from(&self.ws.failed_terminal_wait_targets);
        Some(PreparedBatch {
            writes,
            watch_updates: Vec::new(),
            delta,
            finish: Box::new(move |res| {
                let _sent = reply.send(res);
            }),
        })
    }

    fn flush_group(&mut self, group: &mut Vec<PreparedBatch>) {
        if group.is_empty() {
            return;
        }
        let batches = std::mem::take(group);
        let raw_batches: Vec<Vec<StorageWrite>> =
            batches.iter().map(|item| item.writes.clone()).collect();
        let mut receipts: Vec<(usize, Seq)> = Vec::with_capacity(raw_batches.len());
        let storage_res = self.shared.storage.commit(&raw_batches, &mut |idx, seq| {
            receipts.push((idx, seq));
        });

        match storage_res {
            Ok(CommitOutcome::Stored { stored }) => {
                self.finish_stored_group(batches, &receipts, stored);
            }
            Ok(CommitOutcome::Refused { stored, refused }) => {
                self.finish_refused_group(batches, &receipts, stored, &refused);
            }
            Err(storage_err) => {
                self.finish_fatal_group(batches, &receipts, &storage_err);
            }
        }
    }

    fn finish_stored_group(
        &mut self,
        batches: Vec<PreparedBatch>,
        receipts: &[(usize, Seq)],
        stored: usize,
    ) {
        let mut prefix_finishes = Vec::new();
        let mut failed_finishes = Vec::new();
        let mut poison_detail = None;

        for (idx, batch) in batches.into_iter().enumerate() {
            if poison_detail.is_none()
                && idx < stored
                && let Some(seq) = receipt_for(receipts, idx)
            {
                let finish = self.publish_batch_prefix(batch, seq);
                prefix_finishes.push(finish);
            } else {
                if poison_detail.is_none() {
                    poison_detail = Some(format!(
                        "storage reported stored={stored} but batch {idx} lacked a receipt"
                    ));
                }
                failed_finishes.push((batch.finish, SessionError::SessionFailed));
            }
        }

        if let Some(detail) = poison_detail {
            self.poison_and_notify(detail, prefix_finishes, failed_finishes);
        } else {
            let now_ms = self.shared.options.clock.now_ms();
            let watched = self
                .shared
                .watch_registry
                .lock()
                .map_or_else(|_| BTreeSet::new(), |g| g.watched_addresses());
            let evicted = self.ws.evict_idle_docs(
                now_ms,
                self.shared.options.document_retention_ms,
                &watched,
            );
            if evicted > 0 {
                self.rebuild_published_hot_docs();
            }
            self.publish_snapshot_now();
            self.sync_deferred_deadline_atomic();
            for finish in prefix_finishes {
                finish(Ok(()));
            }
        }
    }

    fn finish_refused_group(
        &mut self,
        batches: Vec<PreparedBatch>,
        receipts: &[(usize, Seq)],
        stored: usize,
        refused: &crate::StorageRefusal,
    ) {
        let mut prefix_finishes = Vec::new();
        let mut failed_finishes = Vec::new();
        let mut prefix_ok = true;

        for (idx, batch) in batches.into_iter().enumerate() {
            if prefix_ok
                && idx < stored
                && let Some(seq) = receipt_for(receipts, idx)
            {
                let finish = self.publish_batch_prefix(batch, seq);
                prefix_finishes.push(finish);
            } else if idx == stored {
                prefix_ok = false;
                failed_finishes.push((batch.finish, SessionError::Refused(refused.clone())));
            } else {
                prefix_ok = false;
                failed_finishes.push((batch.finish, SessionError::SessionFailed));
            }
        }

        self.poison_and_notify(
            format!("storage refused commit: {refused}"),
            prefix_finishes,
            failed_finishes,
        );
    }

    fn finish_fatal_group(
        &mut self,
        batches: Vec<PreparedBatch>,
        receipts: &[(usize, Seq)],
        storage_err: &StorageError,
    ) {
        let mut prefix_finishes = Vec::new();
        let mut failed_finishes = Vec::new();
        let mut prefix_ok = true;

        for (idx, batch) in batches.into_iter().enumerate() {
            if prefix_ok && let Some(seq) = receipt_for(receipts, idx) {
                let finish = self.publish_batch_prefix(batch, seq);
                prefix_finishes.push(finish);
            } else {
                prefix_ok = false;
                failed_finishes.push((batch.finish, SessionError::Storage(storage_err.clone())));
            }
        }

        self.poison_and_notify(storage_err.to_string(), prefix_finishes, failed_finishes);
    }

    fn publish_batch_prefix(&mut self, batch: PreparedBatch, seq: Seq) -> FinishFn {
        self.ws.counters.last_seq = seq.get();
        self.apply_delta_to_published(seq, batch.delta);
        self.publish_snapshot_now();

        if let Ok(mut watches) = self.shared.watch_registry.lock() {
            for upd in batch.watch_updates {
                watches.notify(&upd.address, &upd.frame);
            }
        }
        if let Ok(mut observers) = self.shared.observer_registry.lock() {
            observers.notify(seq, batch.writes);
        }
        batch.finish
    }

    fn poison_and_notify(
        &mut self,
        detail: String,
        prefix_finishes: Vec<FinishFn>,
        failed_finishes: Vec<(FinishFn, SessionError)>,
    ) {
        self.shared.mark_poisoned();
        self.ws.clear_on_poison();
        self.shared.cached_doc_count.store(0, Ordering::Release);
        self.shared
            .deferred_earliest_ms
            .store(u64::MAX, Ordering::Release);
        self.shared.deferred_timer_notify.notify_waiters();

        let end = WatchEnd::Failed { detail };
        if let Ok(mut watches) = self.shared.watch_registry.lock() {
            watches.end_all(&end);
        }
        if let Ok(mut observers) = self.shared.observer_registry.lock() {
            observers.end_all(&end);
        }
        self.shared.fire_close_listeners();

        for finish in prefix_finishes {
            finish(Ok(()));
        }
        for (finish, err) in failed_finishes {
            finish(Err(err));
        }
        while let Some(msg) = self.pending.pop_front() {
            self.handle_non_open_msg(msg, SessionError::SessionFailed);
        }
        while let Ok(msg) = self.rx.try_recv() {
            self.handle_non_open_msg(msg, SessionError::SessionFailed);
        }
    }

    fn apply_delta_to_published(&mut self, seq: Seq, delta: SnapshotDelta) {
        self.published_state.last_seq = seq.get();
        for conv in delta.conversations {
            self.published_state
                .conv_latest_head
                .entry(conv.id)
                .or_insert(None);
            self.published_state.conversations.insert(conv.id, conv);
        }
        for (cid, head) in delta.entry_heads {
            self.published_state
                .conv_latest_head
                .insert(cid, Some(head));
        }
        for task in delta.tasks {
            let tid = task.id;
            if task.status == TaskStatus::Terminal {
                let non_completed = TaskEnvelopeData::from_record(&task)
                    .ok()
                    .and_then(|e| e.state.outcome().cloned())
                    .is_some_and(|o| !o.is_completed());
                drop(self.published_state.active_tasks.remove(&tid));
                if non_completed && self.ws.failed_terminal_wait_targets.contains(&tid) {
                    self.published_state
                        .failed_terminal_wait_targets
                        .insert(tid);
                }
            } else {
                self.published_state.active_tasks.insert(tid, task);
                let _removed = self
                    .published_state
                    .failed_terminal_wait_targets
                    .remove(&tid);
            }
        }
        self.published_state.failed_terminal_wait_targets = delta.failed_terminal_wait_targets;

        for addr in delta.removed_deferred_addrs {
            drop(self.published_state.deferred_overlay.remove(&addr));
        }
        for op in delta.doc_ops {
            match op {
                PublishedDocOp::Upsert(addr, doc) => {
                    self.published_state.hot_docs_by_addr.insert(addr, doc);
                }
                PublishedDocOp::Retire(addr, id) => {
                    if self
                        .published_state
                        .hot_docs_by_addr
                        .get(&addr)
                        .is_some_and(|cur| cur.id == id)
                    {
                        drop(self.published_state.hot_docs_by_addr.remove(&addr));
                    }
                }
            }
        }
    }

    fn rebuild_published_hot_docs(&mut self) {
        let mut next = BTreeMap::new();
        for doc in self.ws.hot_docs.values() {
            if !doc.retired {
                next.insert(
                    doc.address.clone(),
                    PublishedDoc {
                        id: doc.id,
                        value: Arc::clone(&doc.value),
                    },
                );
            }
        }
        self.published_state.hot_docs_by_addr = next;
    }

    fn publish_snapshot_now(&self) {
        self.shared
            .published
            .store(Arc::new(self.published_state.clone()));
        self.shared
            .cached_doc_count
            .store(self.ws.hot_docs.len(), Ordering::Release);
    }

    fn sync_deferred_deadline_atomic(&self) {
        let earliest = self.ws.earliest_deferred_deadline();
        self.shared
            .deferred_earliest_ms
            .store(earliest, Ordering::Release);
    }

    fn handle_watch_doc(
        &mut self,
        address: DocumentAddress,
        reply: oneshot::Sender<Result<Option<DocumentWatch>, SessionError>>,
    ) {
        let now_ms = self.shared.options.clock.now_ms();
        let initial_opt: Result<Option<Arc<JsonObject>>, SessionError> =
            if self.shared.options.read_only {
                match self
                    .shared
                    .storage
                    .find_document_by_address(&address, DocumentPoint::Current)
                {
                    Ok(Some(stored)) => Ok(Some(Arc::new(stored.value))),
                    Ok(None) => Ok(None),
                    Err(err) => Err(SessionError::from(err)),
                }
            } else if let Some(doc_id) = self.ws.deferred_by_addr.get(&address)
                && let Some(deferred) = self.ws.deferred.get(doc_id)
            {
                Ok(Some(Arc::clone(&deferred.current_value)))
            } else if let Some(Some(doc_id)) = self.ws.addr_index.get(&address)
                && let Some(hot) = self.ws.hot_docs.get_mut(doc_id)
                && !hot.retired
            {
                hot.last_accessed_ms = now_ms;
                Ok(Some(Arc::clone(&hot.value)))
            } else {
                match self
                    .shared
                    .storage
                    .find_document_by_address(&address, DocumentPoint::Current)
                {
                    Ok(Some(stored)) => {
                        let hot = HotDoc::from_stored(stored, now_ms);
                        let val = Arc::clone(&hot.value);
                        self.published_state.hot_docs_by_addr.insert(
                            address.clone(),
                            PublishedDoc {
                                id: hot.id,
                                value: Arc::clone(&val),
                            },
                        );
                        self.ws.insert_hot_doc(hot);
                        self.publish_snapshot_now();
                        Ok(Some(val))
                    }
                    Ok(None) => Ok(None),
                    Err(err) => Err(SessionError::from(err)),
                }
            };

        let result = match initial_opt {
            Ok(Some(initial_arc)) => {
                let (tx, watch) = DocumentWatch::channel(initial_arc);
                match self.shared.lock_watches() {
                    Ok(mut watches) => {
                        watches.register(address, tx);
                        Ok(Some(watch))
                    }
                    Err(err) => Err(err),
                }
            }
            Ok(None) => Ok(None),
            Err(err) => Err(err),
        };
        let _sent = reply.send(result);
    }

    fn handle_snapshot_active_and_observe(
        &self,
        reply: oneshot::Sender<Result<(ActiveTaskGraph, CommitObservation), SessionError>>,
    ) {
        let result = self.shared.lock_observers().map(|mut observers| {
            let (tx, rx) = mpsc::unbounded_channel();
            observers.register(tx);
            let graph = self.published_state.to_active_graph();
            (graph, CommitObservation::new(rx))
        });
        let _sent = reply.send(result);
    }

    fn handle_evict_idle_docs(&mut self, now_ms: u64) -> Result<usize, SessionError> {
        let watched = self.shared.lock_watches()?.watched_addresses();
        let evicted =
            self.ws
                .evict_idle_docs(now_ms, self.shared.options.document_retention_ms, &watched);
        if evicted > 0 {
            self.rebuild_published_hot_docs();
            self.publish_snapshot_now();
        }
        Ok(evicted)
    }

    fn handle_close(
        &mut self,
        group: &mut Vec<PreparedBatch>,
        reply: oneshot::Sender<Result<(), SessionError>>,
    ) {
        self.flush_group(group);
        if !self.shared.options.read_only && self.shared.is_open() && !self.ws.deferred.is_empty() {
            let (flush_tx, mut flush_rx) = oneshot::channel();
            if let Some(batch) = self.stage_deferred_flush(None, flush_tx) {
                group.push(batch);
                self.flush_group(group);
            }
            if let Ok(Err(err)) = flush_rx.try_recv() {
                let _sent = reply.send(Err(err));
                return;
            }
        }

        if self.shared.is_failed() {
            self.shared.mark_closed();
            self.shared.fire_close_listeners();
            let _sent = reply.send(Ok(()));
            return;
        }
        if self.shared.is_closed() {
            let _sent = reply.send(Ok(()));
            return;
        }

        self.shared.mark_closed();
        self.shared
            .deferred_earliest_ms
            .store(u64::MAX, Ordering::Release);
        self.shared.deferred_timer_notify.notify_waiters();

        if let Ok(mut watches) = self.shared.watch_registry.lock() {
            watches.end_all(&WatchEnd::Ended);
        }
        if let Ok(mut observers) = self.shared.observer_registry.lock() {
            observers.end_all(&WatchEnd::Ended);
        }
        self.shared.fire_close_listeners();
        let _sent = reply.send(Ok(()));
    }
}
