use pcode_backend_core::{MonotonicCounter, WatchCancelHandle};
use pcode_delta::{JsonObject, JsonValue};
use pcode_durable_core::{
    ActiveTaskGraph, BoxFuture, CancelToken, ConversationId, DocumentAddress, JoinPolicy,
    NextTaskState, SessionError, SignalKey, SignalMemoEntry, SignalSpec, SignalState, StorageError,
    TaskEnvelopeData, TaskEnvelopeState, TaskId, TaskOutcome, TaskRecord, TaskStatus, WakeReason,
    detect_wait_cycle,
};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};
use tokio::sync::Notify;

use crate::scheduler::drain_completing_ancestors;
use crate::{CommitOptions, Persistence, ReadTx, Session, TerminalCleanupFn, WriteTx};

pub trait TaskHandler: Send + Sync {
    fn kind(&self) -> &str;

    fn version(&self) -> u32;

    fn initial_checkpoint(&self, input: &JsonValue) -> Result<JsonValue, SessionError>;

    fn migrate(
        &self,
        input: JsonValue,
        checkpoint: JsonValue,
        from_version: u32,
    ) -> Result<(JsonValue, JsonValue), SessionError> {
        drop((input, checkpoint));
        Err(SessionError::InvalidTaskState {
            detail: format!(
                "task `{}` has no migrator from version {from_version} to {}",
                self.kind(),
                self.version()
            ),
        })
    }

    fn run_phase<'a>(
        &'a self,
        task: &'a TaskRecord,
        checkpoint: &'a JsonValue,
        wake: Option<&'a WakeReason>,
        runtime: &'a TaskRuntime,
    ) -> BoxFuture<'a, Result<(), SessionError>>;

    fn run_abort<'a>(
        &'a self,
        task: &'a TaskRecord,
        checkpoint: &'a JsonValue,
        runtime: &'a TaskRuntime,
    ) -> BoxFuture<'a, Result<(), SessionError>>;
}

#[derive(Default)]
struct RegistryInner {
    generation: MonotonicCounter,
    handlers: BTreeMap<String, (u64, Arc<dyn TaskHandler>)>,
}

#[derive(Clone, Default)]
pub struct TaskRegistry {
    inner: Arc<RwLock<RegistryInner>>,
    changed: Arc<Notify>,
}

impl std::fmt::Debug for TaskRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let count = self.inner.read().map_or(0, |g| g.handlers.len());
        f.debug_struct("TaskRegistry")
            .field("handler_count", &count)
            .finish_non_exhaustive()
    }
}

impl TaskRegistry {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(&self, handler: Arc<dyn TaskHandler>) -> Result<u64, SessionError> {
        let generation = {
            let mut guard = self.inner.write().map_err(|err| {
                SessionError::Storage(StorageError::Backend {
                    detail: format!("task registry lock poisoned: {err}"),
                })
            })?;
            let generation =
                guard
                    .generation
                    .next_id()
                    .map_err(|err| SessionError::CounterOverflow {
                        detail: format!("task registry generation overflow: {err}"),
                    })?;
            guard
                .handlers
                .insert(handler.kind().to_owned(), (generation, handler));
            generation
        };
        self.changed.notify_waiters();
        Ok(generation)
    }

    pub fn unregister(&self, kind: &str) -> Result<u64, SessionError> {
        let generation = {
            let mut guard = self.inner.write().map_err(|err| {
                SessionError::Storage(StorageError::Backend {
                    detail: format!("task registry lock poisoned: {err}"),
                })
            })?;
            let generation =
                guard
                    .generation
                    .next_id()
                    .map_err(|err| SessionError::CounterOverflow {
                        detail: format!("task registry generation overflow: {err}"),
                    })?;
            let _removed = guard.handlers.remove(kind);
            generation
        };
        self.changed.notify_waiters();
        Ok(generation)
    }

    #[must_use]
    pub fn resolve(&self, kind: &str) -> Option<(u64, Arc<dyn TaskHandler>)> {
        let guard = self.inner.read().ok()?;
        guard
            .handlers
            .get(kind)
            .map(|(def_gen, handler)| (*def_gen, Arc::clone(handler)))
    }

    #[must_use]
    pub fn generation(&self) -> u64 {
        self.inner.read().map_or(0, |g| g.generation.current())
    }

    pub(crate) fn change_notify(&self) -> Arc<Notify> {
        Arc::clone(&self.changed)
    }
}

pub struct TaskRuntime {
    session: Session,
    task_id: TaskId,
    conversation_id: ConversationId,
    abort_mode: bool,
    ended: Arc<AtomicBool>,
    cancel_handle: WatchCancelHandle,
    cancel_token: CancelToken,
    on_terminal_cleanup: Option<TerminalCleanupFn>,
}

impl std::fmt::Debug for TaskRuntime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TaskRuntime")
            .field("task_id", &self.task_id)
            .field("conversation_id", &self.conversation_id)
            .field("abort_mode", &self.abort_mode)
            .finish_non_exhaustive()
    }
}

fn validate_waiting_state(
    w: &WriteTx<'_>,
    task_id: TaskId,
    abort_mode: bool,
    on: &[TaskId],
    policy: JoinPolicy,
) -> Result<(), SessionError> {
    if abort_mode {
        return Err(SessionError::InvalidTaskState {
            detail: "abort handler cannot enter waiting state".to_owned(),
        });
    }
    let all_tasks = w.collect_candidate_tasks()?;
    let all_convs = w.collect_candidate_conversations()?;
    let by_id: BTreeMap<TaskId, &TaskRecord> = all_tasks.iter().map(|t| (t.id, t)).collect();
    for &target_id in on {
        if let Some(target) = by_id.get(&target_id)
            && policy == JoinPolicy::FailFast
            && target.owner_task_id != Some(task_id)
        {
            return Err(SessionError::InvalidTaskState {
                detail: "failFast wait requires owning every target task".to_owned(),
            });
        }
    }
    if let Some(cycle) = detect_wait_cycle(task_id, on, &all_tasks, &all_convs) {
        return Err(SessionError::WaitCycle { cycle });
    }
    Ok(())
}

fn validate_sleeping_state(
    env: &TaskEnvelopeData,
    abort_mode: bool,
    until: Option<u64>,
    signals: &[SignalKey],
) -> Result<(), SessionError> {
    if abort_mode {
        return Err(SessionError::InvalidTaskState {
            detail: "abort handler cannot enter sleeping state".to_owned(),
        });
    }
    if until.is_none() && signals.is_empty() {
        return Err(SessionError::InvalidTaskState {
            detail: "sleep requires an `until` deadline or non-empty `signals`".to_owned(),
        });
    }
    for sig in signals {
        match env.get_signal_memo(sig.signal(), sig.key())? {
            Some(SignalMemoEntry::Value { consumed: true, .. }) => {
                return Err(SessionError::InvalidTaskState {
                    detail: format!(
                        "signal key `{}/{}` was already consumed",
                        sig.signal(),
                        sig.key()
                    ),
                });
            }
            Some(SignalMemoEntry::Expired) => {
                return Err(SessionError::InvalidTaskState {
                    detail: format!(
                        "signal key `{}/{}` already expired",
                        sig.signal(),
                        sig.key()
                    ),
                });
            }
            Some(SignalMemoEntry::Value {
                consumed: false, ..
            })
            | None => {}
        }
    }
    Ok(())
}

fn apply_next_task_state(
    w: &mut WriteTx<'_>,
    task_id: TaskId,
    abort_mode: bool,
    now_ms: u64,
    next: NextTaskState,
    on_cleanup: Option<&TerminalCleanupFn>,
) -> Result<(), SessionError> {
    let Some(mut record) = w.candidate_task(task_id)? else {
        return Err(SessionError::TaskNotFound { id: task_id });
    };
    let mut env = TaskEnvelopeData::from_record(&record)?;
    let prev_state = env.state.clone();
    let prev_wake = prev_state.wake().cloned();
    let mut reached_terminal = false;

    match next {
        NextTaskState::Running { checkpoint } => {
            let same_checkpoint = prev_state
                .checkpoint()
                .is_some_and(|existing| existing == &checkpoint);
            let wake = if same_checkpoint { prev_wake } else { None };
            env.state = TaskEnvelopeState::Running { checkpoint, wake };
            if !prev_state.eq_ignoring_wake(&env.state) {
                record.restarts = 0;
            }
        }
        NextTaskState::Waiting {
            checkpoint,
            on,
            policy,
        } => {
            validate_waiting_state(w, task_id, abort_mode, &on, policy)?;
            env.state = TaskEnvelopeState::Waiting {
                checkpoint,
                on,
                policy,
            };
            record.restarts = 0;
        }
        NextTaskState::Sleeping {
            checkpoint,
            until,
            signals,
        } => {
            validate_sleeping_state(&env, abort_mode, until, &signals)?;
            env.state = TaskEnvelopeState::Sleeping {
                checkpoint,
                until,
                signals,
            };
            record.restarts = 0;
        }
        NextTaskState::Terminal { outcome } => {
            env.memos.clear();
            record.restarts = 0;
            let graph = ActiveTaskGraph::from_records(
                w.collect_candidate_tasks()?,
                w.collect_candidate_conversations()?,
            );
            if graph.has_live_ordinary_owned_work(task_id) {
                env.state = TaskEnvelopeState::Completing { outcome };
            } else {
                env.state = TaskEnvelopeState::Terminal { outcome };
                record.ended_at = Some(now_ms);
                let _retired = w.retire_task_docs(task_id)?;
                reached_terminal = true;
            }
        }
    }

    env.write_into(&mut record)?;
    w.upsert_task(record)?;
    if reached_terminal {
        let _drained = drain_completing_ancestors(w, now_ms, on_cleanup)?;
    }
    Ok(())
}

impl TaskRuntime {
    pub(crate) fn new(
        session: Session,
        task_id: TaskId,
        conversation_id: ConversationId,
        abort_mode: bool,
        cancel_handle: WatchCancelHandle,
        on_terminal_cleanup: Option<TerminalCleanupFn>,
    ) -> Self {
        let cancel_token = cancel_handle.token();
        Self {
            session,
            task_id,
            conversation_id,
            abort_mode,
            ended: Arc::new(AtomicBool::new(false)),
            cancel_handle,
            cancel_token,
            on_terminal_cleanup,
        }
    }

    pub(crate) fn mark_ended(&self) {
        self.ended.store(true, Ordering::SeqCst);
        self.cancel_handle.cancel();
    }

    fn ensure_live(&self) -> Result<(), SessionError> {
        if self.ended.load(Ordering::SeqCst) {
            return Err(SessionError::InvocationEnded);
        }
        Ok(())
    }

    #[must_use]
    pub const fn task_id(&self) -> TaskId {
        self.task_id
    }

    #[must_use]
    pub const fn conversation_id(&self) -> ConversationId {
        self.conversation_id
    }

    #[must_use]
    pub const fn is_abort_mode(&self) -> bool {
        self.abort_mode
    }

    #[must_use]
    pub fn now_ms(&self) -> u64 {
        self.session.clock().now_ms()
    }

    #[must_use]
    pub fn cancel_token(&self) -> CancelToken {
        self.cancel_token.clone()
    }

    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.cancel_token.is_cancelled() || self.ended.load(Ordering::SeqCst)
    }

    pub async fn commit_with_read<P, R, RF, WF>(
        &self,
        options: CommitOptions,
        read: RF,
        write: WF,
    ) -> Result<R, SessionError>
    where
        P: Send + 'static,
        R: Send + 'static,
        RF: FnOnce(&ReadTx<'_>, &TaskRecord) -> Result<P, SessionError> + Send + 'static,
        WF: FnOnce(
                &mut WriteTx<'_>,
                &TaskRecord,
                P,
            ) -> Result<(R, Option<NextTaskState>), SessionError>
            + Send
            + 'static,
    {
        self.ensure_live()?;
        let task_id = self.task_id;
        let abort_mode = self.abort_mode;
        let ended = Arc::clone(&self.ended);
        let now_ms = self.now_ms();
        let on_cleanup = self.on_terminal_cleanup.clone();

        let effective_opts = CommitOptions {
            persistence: match options.persistence {
                Persistence::Immediate => Persistence::Immediate,
                Persistence::Deferred { within_ms } => Persistence::Deferred { within_ms },
            },
        };

        self.session
            .commit_with_storage_check(effective_opts, move |tx, storage| {
                if ended.load(Ordering::SeqCst) {
                    return Err(SessionError::InvocationEnded);
                }
                let Some(current) = tx.task(task_id)? else {
                    return Err(SessionError::TaskNotFound { id: task_id });
                };
                if matches!(
                    current.status,
                    TaskStatus::Completing | TaskStatus::Terminal
                ) {
                    return Err(SessionError::InvocationEnded);
                }
                if !abort_mode && current.abort_requested {
                    return Err(SessionError::InvocationEnded);
                }
                let prepared = read(&tx, &current)?;
                let mut writer = tx.into_write_tx();
                let (output, next_opt) = write(&mut writer, &current, prepared)?;
                if let Some(next_state) = next_opt {
                    if let NextTaskState::Waiting { ref on, policy, .. } = next_state {
                        for &target_id in on {
                            if writer.candidate_task(target_id)?.is_none() {
                                let Some(cold) = storage.get_task(target_id)? else {
                                    return Err(SessionError::TaskNotFound { id: target_id });
                                };
                                if policy == JoinPolicy::FailFast
                                    && cold.owner_task_id != Some(task_id)
                                {
                                    return Err(SessionError::InvalidTaskState {
                                        detail: "failFast wait requires owning every target task"
                                            .to_owned(),
                                    });
                                }
                                if policy == JoinPolicy::FailFast
                                    && cold.status == TaskStatus::Terminal
                                    && TaskEnvelopeData::from_record(&cold)
                                        .ok()
                                        .and_then(|e| e.state.outcome().cloned())
                                        .is_some_and(|o| !o.is_completed())
                                {
                                    writer.record_failed_terminal_wait_target(target_id);
                                }
                            }
                        }
                    }
                    apply_next_task_state(
                        &mut writer,
                        task_id,
                        abort_mode,
                        now_ms,
                        next_state,
                        on_cleanup.as_ref(),
                    )?;
                }
                Ok(writer.finish(output))
            })
            .await
    }

    pub async fn commit<F>(&self, options: CommitOptions, change: F) -> Result<(), SessionError>
    where
        F: FnOnce(&mut WriteTx<'_>, &TaskRecord) -> Result<Option<NextTaskState>, SessionError>
            + Send
            + 'static,
    {
        self.commit_with_read(
            options,
            |_tx, _cur| Ok(()),
            move |w, cur, ()| {
                let next = change(w, cur)?;
                Ok(((), next))
            },
        )
        .await
    }

    pub async fn memo_get(&self, name: &str) -> Result<Option<JsonValue>, SessionError> {
        self.ensure_live()?;
        let Some(record) = self.session.get_task_published(self.task_id).await? else {
            return Err(SessionError::TaskNotFound { id: self.task_id });
        };
        let env = TaskEnvelopeData::from_record(&record)?;
        Ok(env.memos.get(name).cloned())
    }

    pub async fn memo_put(
        &self,
        name: &str,
        candidate: JsonValue,
    ) -> Result<JsonValue, SessionError> {
        self.ensure_live()?;
        let task_id = self.task_id;
        let abort_mode = self.abort_mode;
        let ended = Arc::clone(&self.ended);
        let key = name.to_owned();

        self.session
            .commit(CommitOptions::default(), move |tx| {
                if ended.load(Ordering::SeqCst) {
                    return Err(SessionError::InvocationEnded);
                }
                let Some(mut record) = tx.task(task_id)? else {
                    return Err(SessionError::TaskNotFound { id: task_id });
                };
                if matches!(record.status, TaskStatus::Completing | TaskStatus::Terminal)
                    || (!abort_mode && record.abort_requested)
                {
                    return Err(SessionError::InvocationEnded);
                }
                let mut env = TaskEnvelopeData::from_record(&record)?;
                if let Some(existing) = env.memos.get(&key) {
                    return Ok(tx.read_only(existing.clone()));
                }
                env.memos.insert(key, candidate.clone());
                tx.write(move |w| {
                    env.write_into(&mut record)?;
                    w.upsert_task(record)?;
                    Ok(candidate)
                })
            })
            .await
    }

    pub async fn read_signal(
        &self,
        spec: &SignalSpec,
        key: &str,
    ) -> Result<Option<SignalState>, SessionError> {
        self.ensure_live()?;
        let Some(record) = self.session.get_task_published(self.task_id).await? else {
            return Err(SessionError::TaskNotFound { id: self.task_id });
        };
        let env = TaskEnvelopeData::from_record(&record)?;
        match env.get_signal_memo(spec.name(), key)? {
            None => Ok(None),
            Some(SignalMemoEntry::Expired) => Ok(Some(SignalState::Expired)),
            Some(SignalMemoEntry::Value { version, value, .. }) => {
                let migrated = spec.migrate_value(value, version)?;
                Ok(Some(SignalState::Value { value: migrated }))
            }
        }
    }

    pub async fn commit_deferred<F>(&self, within_ms: u64, change: F) -> Result<(), SessionError>
    where
        F: FnOnce(&mut WriteTx<'_>, &TaskRecord) -> Result<(), SessionError> + Send + 'static,
    {
        self.commit(
            CommitOptions {
                persistence: Persistence::Deferred { within_ms },
            },
            move |w, cur| {
                change(w, cur)?;
                Ok(None)
            },
        )
        .await
    }

    pub async fn sleep_until(&self, until: u64, checkpoint: JsonValue) -> Result<(), SessionError> {
        self.commit(CommitOptions::default(), move |_tx, _cur| {
            Ok(Some(NextTaskState::Sleeping {
                checkpoint,
                until: Some(until),
                signals: Vec::new(),
            }))
        })
        .await
    }

    pub async fn get_task(&self, id: TaskId) -> Result<Option<TaskRecord>, SessionError> {
        self.ensure_live()?;
        self.session.get_task_published(id).await
    }

    pub async fn outcomes(&self, ids: &[TaskId]) -> Result<Vec<TaskOutcome>, SessionError> {
        self.ensure_live()?;
        let mut out = Vec::with_capacity(ids.len());
        for &id in ids {
            let Some(record) = self.session.get_task_published(id).await? else {
                return Err(SessionError::TaskNotFound { id });
            };
            let env = TaskEnvelopeData::from_record(&record)?;
            match env.state {
                TaskEnvelopeState::Terminal { outcome } => out.push(outcome),
                TaskEnvelopeState::Pending { .. }
                | TaskEnvelopeState::Running { .. }
                | TaskEnvelopeState::Waiting { .. }
                | TaskEnvelopeState::Sleeping { .. }
                | TaskEnvelopeState::Completing { .. } => {
                    return Err(SessionError::TaskNotTerminal { id });
                }
            }
        }
        Ok(out)
    }

    pub async fn owned_tasks(&self) -> Result<Vec<TaskRecord>, SessionError> {
        self.ensure_live()?;
        let active = self.session.scan_active_tasks().await?;
        Ok(active
            .into_iter()
            .filter(|t| t.owner_task_id == Some(self.task_id) && t.status != TaskStatus::Terminal)
            .collect())
    }

    pub async fn snapshot_doc(
        &self,
        address: &DocumentAddress,
    ) -> Result<Option<Arc<JsonObject>>, SessionError> {
        self.ensure_live()?;
        self.session.snapshot_doc(address).await
    }
}

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<TaskRegistry>();
    assert_send_sync::<TaskRuntime>();
};
