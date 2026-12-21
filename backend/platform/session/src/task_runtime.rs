//! Business-agnostic task handler contract, hot-reloadable registry, cleanup hook, and [`TaskRuntime`].

use pcode_delta::{JsonObject, JsonValue};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};

use crate::{
    CommitOptions, ConversationId, DocumentAddress, JoinPolicy, NextTaskState, Persistence,
    Session, SessionError, SignalMemoEntry, SignalSpec, SignalState, TaskEnvelopeData,
    TaskEnvelopeState, TaskId, TaskOutcome, TaskRecord, TaskStatus, WakeReason, WriteTx,
    detect_wait_cycle, has_live_ordinary_owned_work,
};

pub use pcode_contracts_core::BoxFuture;

/// Business-agnostic durable task state-machine definition (`spec.md §5.1`).
pub trait TaskHandler: Send + Sync {
    /// Stable persisted task kind name (e.g., `pi.generation`, `app.ask-person`).
    fn kind(&self) -> &str;

    /// Positive definition schema version.
    fn version(&self) -> u32;

    /// Computes the initial checkpoint JSON from durable task `input`.
    fn initial_checkpoint(&self, input: &JsonValue) -> Result<JsonValue, SessionError>;

    /// Migrates an older task `(input, checkpoint)` from `from_version` to [`Self::version`].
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

    /// Runs one phase handler off the Session commit line.
    fn run_phase<'a>(
        &'a self,
        task: &'a TaskRecord,
        checkpoint: &'a JsonValue,
        wake: Option<&'a WakeReason>,
        runtime: &'a TaskRuntime,
    ) -> BoxFuture<'a, Result<(), SessionError>>;

    /// Runs the task's durable abort handler once its ordinary owned work has drained.
    fn run_abort<'a>(
        &'a self,
        task: &'a TaskRecord,
        checkpoint: &'a JsonValue,
        runtime: &'a TaskRuntime,
    ) -> BoxFuture<'a, Result<(), SessionError>>;
}

/// Optional domain cleanup hook invoked inside the final terminal commit for scheduler-written
/// `Faulted` or `Orphaned` outcomes (`spec.md §5.4`).
pub trait TaskCleanupHook: Send + Sync {
    /// Runs synchronously inside [`WriteTx`] when the scheduler finalizes a faulted/orphaned task.
    fn on_scheduler_terminal(
        &self,
        tx: &mut WriteTx<'_>,
        task: &TaskRecord,
        outcome: &TaskOutcome,
    ) -> Result<(), SessionError>;
}

#[derive(Default)]
struct RegistryInner {
    generation: u64,
    handlers: BTreeMap<String, (u64, Arc<dyn TaskHandler>)>,
}

/// Thread-safe, hot-reloadable registry mapping task `kind` names to [`TaskHandler`] implementations.
#[derive(Clone, Default)]
pub struct TaskRegistry {
    inner: Arc<RwLock<RegistryInner>>,
}

impl std::fmt::Debug for TaskRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let count = self.inner.read().map_or(0, |g| g.handlers.len());
        f.debug_struct("TaskRegistry")
            .field("handler_count", &count)
            .finish()
    }
}

impl TaskRegistry {
    /// Creates an empty task registry.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers or replaces a handler by `handler.kind()`, advancing the registry generation.
    pub fn register(&self, handler: Arc<dyn TaskHandler>) {
        if let Ok(mut guard) = self.inner.write() {
            guard.generation = guard.generation.saturating_add(1);
            let generation = guard.generation;
            guard
                .handlers
                .insert(handler.kind().to_owned(), (generation, handler));
        }
    }

    /// Removes a handler by `kind`, advancing the registry generation.
    pub fn unregister(&self, kind: &str) {
        if let Ok(mut guard) = self.inner.write() {
            guard.generation = guard.generation.saturating_add(1);
            let _removed = guard.handlers.remove(kind);
        }
    }

    /// Resolves `(definition_generation, handler)` for `kind`, if registered.
    #[must_use]
    pub fn resolve(&self, kind: &str) -> Option<(u64, Arc<dyn TaskHandler>)> {
        let guard = self.inner.read().ok()?;
        guard
            .handlers
            .get(kind)
            .map(|(def_gen, handler)| (*def_gen, Arc::clone(handler)))
    }

    /// Returns the monotonic publication generation counter.
    #[must_use]
    pub fn generation(&self) -> u64 {
        self.inner.read().map_or(0, |g| g.generation)
    }
}

/// Scoped Effect-Sandwich runtime passed to a running or aborting [`TaskHandler`] (`spec.md §5.1–§5.2`).
pub struct TaskRuntime {
    session: Arc<Session>,
    task_id: TaskId,
    conversation_id: ConversationId,
    abort_mode: bool,
    ended: Arc<AtomicBool>,
    cancelled: Arc<AtomicBool>,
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
        let Some(target) = by_id.get(&target_id) else {
            return Err(SessionError::TaskNotFound { id: target_id });
        };
        if policy == JoinPolicy::FailFast && target.owner_task_id != Some(task_id) {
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
    signals: &[crate::SignalKey],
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
        match env.get_signal_memo(&sig.signal, &sig.key)? {
            Some(SignalMemoEntry::Value { consumed: true, .. }) => {
                return Err(SessionError::InvalidTaskState {
                    detail: format!(
                        "signal key `{}/{}` was already consumed",
                        sig.signal, sig.key
                    ),
                });
            }
            Some(SignalMemoEntry::Expired { .. }) => {
                return Err(SessionError::InvalidTaskState {
                    detail: format!("signal key `{}/{}` already expired", sig.signal, sig.key),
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
) -> Result<(), SessionError> {
    let Some(mut record) = w.candidate_task(task_id)? else {
        return Err(SessionError::TaskNotFound { id: task_id });
    };
    let mut env = TaskEnvelopeData::from_record(&record)?;
    let prev_state = env.state.clone();
    let prev_wake = prev_state.wake().cloned();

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
            let all_tasks = w.collect_candidate_tasks()?;
            let all_convs = w.collect_candidate_conversations()?;
            if has_live_ordinary_owned_work(task_id, &all_tasks, &all_convs) {
                env.state = TaskEnvelopeState::Completing { outcome };
            } else {
                env.state = TaskEnvelopeState::Terminal { outcome };
                record.ended_at = Some(now_ms);
                let _retired = w.retire_task_docs(task_id)?;
            }
        }
    }

    env.write_into(&mut record)?;
    w.upsert_task(record)
}

impl TaskRuntime {
    pub(crate) fn new(
        session: Arc<Session>,
        task_id: TaskId,
        conversation_id: ConversationId,
        abort_mode: bool,
    ) -> Self {
        Self {
            session,
            task_id,
            conversation_id,
            abort_mode,
            ended: Arc::new(AtomicBool::new(false)),
            cancelled: Arc::new(AtomicBool::new(false)),
        }
    }

    pub(crate) fn mark_ended(&self) {
        self.ended.store(true, Ordering::SeqCst);
        self.cancelled.store(true, Ordering::SeqCst);
    }

    fn ensure_live(&self) -> Result<(), SessionError> {
        if self.ended.load(Ordering::SeqCst) {
            return Err(SessionError::InvocationEnded);
        }
        Ok(())
    }

    /// Returns this task's identifier.
    #[must_use]
    pub const fn task_id(&self) -> TaskId {
        self.task_id
    }

    /// Returns the conversation this task is attached to.
    #[must_use]
    pub const fn conversation_id(&self) -> ConversationId {
        self.conversation_id
    }

    /// Returns true if this invocation is running the task's abort handler.
    #[must_use]
    pub const fn is_abort_mode(&self) -> bool {
        self.abort_mode
    }

    /// Returns the current clock timestamp in epoch milliseconds.
    #[must_use]
    pub fn now_ms(&self) -> u64 {
        self.session.clock().now_ms()
    }

    /// Returns true if this invocation has been cancelled or ended.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst) || self.ended.load(Ordering::SeqCst)
    }

    /// Executes a gated atomic commit for this task (`spec.md §5.1`).
    pub async fn commit<F>(&self, options: CommitOptions, change: F) -> Result<(), SessionError>
    where
        F: FnOnce(&mut WriteTx<'_>, &TaskRecord) -> Result<Option<NextTaskState>, SessionError>
            + Send
            + 'static,
    {
        self.ensure_live()?;
        let task_id = self.task_id;
        let abort_mode = self.abort_mode;
        let ended = Arc::clone(&self.ended);
        let now_ms = self.now_ms();

        let effective_opts = CommitOptions {
            persistence: match options.persistence {
                Persistence::Immediate => Persistence::Immediate,
                Persistence::Deferred { within_ms } => Persistence::Deferred { within_ms },
            },
        };

        self.session
            .commit(effective_opts, async move |tx| {
                if ended.load(Ordering::SeqCst) {
                    return Err(SessionError::InvocationEnded);
                }
                let Some(current) = tx.task(task_id).await? else {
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
                tx.write(move |w| {
                    let next_opt = change(w, &current)?;
                    if let Some(next_state) = next_opt {
                        apply_next_task_state(w, task_id, abort_mode, now_ms, next_state)?;
                    }
                    Ok(())
                })
            })
            .await
    }

    /// Reads a committed memo value by `name` without writing.
    pub async fn memo_get(&self, name: &str) -> Result<Option<JsonValue>, SessionError> {
        self.ensure_live()?;
        let Some(record) = self.session.get_task_published(self.task_id).await? else {
            return Err(SessionError::TaskNotFound { id: self.task_id });
        };
        let env = TaskEnvelopeData::from_record(&record)?;
        Ok(env.memos.get(name).cloned())
    }

    /// Atomically inserts `candidate` under `name` if absent and returns the durable winner (`spec.md §5.2`).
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
            .commit(CommitOptions::default(), async move |tx| {
                if ended.load(Ordering::SeqCst) {
                    return Err(SessionError::InvocationEnded);
                }
                let Some(mut record) = tx.task(task_id).await? else {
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

    /// Reads and migrates the committed state of signal `(spec, key)` in this task (`spec.md §5.7`).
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
            Some(SignalMemoEntry::Expired { .. }) => Ok(Some(SignalState::Expired)),
            Some(SignalMemoEntry::Value { version, value, .. }) => {
                let migrated = spec.migrate_value(value, version)?;
                Ok(Some(SignalState::Value { value: migrated }))
            }
        }
    }

    /// Executes a deferred progress commit eligible for memory-buffered group commit (`spec.md §4.1`).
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

    /// Commits a durable time-only sleep until `until` epoch ms (`spec.md §5.6`).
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

    /// Reads a committed task record by ID.
    pub async fn get_task(&self, id: TaskId) -> Result<Option<TaskRecord>, SessionError> {
        self.ensure_live()?;
        self.session.get_task_published(id).await
    }

    /// Reads terminal outcomes for `ids` in order; fails with [`SessionError::TaskNotTerminal`] if any is live.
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

    /// Lists live tasks directly owned by this task in ID order.
    pub async fn owned_tasks(&self) -> Result<Vec<TaskRecord>, SessionError> {
        self.ensure_live()?;
        let all = self.session.scan_all_tasks().await?;
        Ok(all
            .into_iter()
            .filter(|t| t.owner_task_id == Some(self.task_id) && t.status != TaskStatus::Terminal)
            .collect())
    }

    /// Reads an immutable committed snapshot of a live document.
    pub async fn snapshot_doc(
        &self,
        address: &DocumentAddress,
    ) -> Result<Option<Arc<JsonObject>>, SessionError> {
        self.ensure_live()?;
        self.session.snapshot_doc(address).await
    }
}
