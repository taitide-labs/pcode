mod deferred;
mod group_commit;
mod publish;

use std::collections::{BTreeSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use tokio::sync::{mpsc, oneshot};

use crate::{
    ActiveTaskGraph, ConversationId, ConversationRecord, DocumentAddress, DocumentId,
    DocumentWatch, EntryId, SessionError, Storage, StorageError, StorageWrite, TaskRecord,
    WatchEnd,
};

use super::CommitOptions;
use super::state::{DocWatchUpdate, PublishedDoc, PublishedSnapshot, SessionShared, WorkingSet};
use super::tx::{CommitDecision, ReadTx};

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

fn finish_commit_decision<R: Send + 'static>(
    options: CommitOptions,
    result: Result<CommitDecision<R>, SessionError>,
    reply: oneshot::Sender<Result<R, SessionError>>,
) -> CommitJobOutcome {
    match result {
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
        finish_commit_decision(options, callback(read_tx), reply)
    }

    fn fail(self: Box<Self>, err: SessionError) {
        let _sent = self.reply.send(Err(err));
    }
}

pub(super) struct CheckedCommitJob<R, F> {
    pub(super) options: CommitOptions,
    pub(super) callback: F,
    pub(super) reply: oneshot::Sender<Result<R, SessionError>>,
}

impl<R, F> CommitJob for CheckedCommitJob<R, F>
where
    R: Send + 'static,
    F: FnOnce(ReadTx<'_>, &dyn Storage) -> Result<CommitDecision<R>, SessionError> + Send + 'static,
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
        finish_commit_decision(options, callback(read_tx, storage), reply)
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
    pub(super) reply: oneshot::Sender<Result<(R, crate::CommitObservation), SessionError>>,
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
            Ok((baseline, crate::CommitObservation::new(rx)))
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
        reply: oneshot::Sender<Result<(ActiveTaskGraph, crate::CommitObservation), SessionError>>,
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
            .store(u64::MAX, Ordering::SeqCst);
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
