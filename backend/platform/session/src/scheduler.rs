//! Durable task scheduler orchestrating Effect Sandwich execution, structured concurrency,
//! restart reconciliation, cascade abort, signals, and host [`Wake`] notifications.

mod invoke;
mod reconcile;

use pcode_delta::JsonValue;
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use crate::{
    CommitOptions, ConversationId, Session, SessionError, SignalDeliveryResult, SignalSpec,
    TaskCleanupHook, TaskEnvelopeData, TaskEnvelopeState, TaskId, TaskOutcome, TaskRecord,
    TaskRegistry, TaskStatus, Wake, compute_wake, evaluate_sleep_wakeup, evaluate_wait_wakeup,
    has_live_ordinary_owned_work, ordinary_conversation_live_tasks,
};

use self::reconcile::{ResolvedHandler, resolve_handler_for_task, write_scheduler_outcome};

/// Callback invoked when the Session's [`Wake`] state changes.
pub type OnWakeFn = Arc<dyn Fn(Wake) + Send + Sync>;

/// Configuration for [`TaskScheduler`].
#[derive(Clone)]
pub struct SchedulerOptions {
    /// Maximum consecutive host-crash restarts without progress (`None` = unlimited; default `Some(5)`).
    pub restart_limit: Option<u32>,
    /// Optional callback notified whenever [`Wake`] changes.
    pub on_wake: Option<OnWakeFn>,
    /// Optional upper-layer cleanup hook invoked when scheduler finalizes `Faulted` or `Orphaned`.
    pub cleanup_hook: Option<Arc<dyn TaskCleanupHook>>,
}

impl Default for SchedulerOptions {
    fn default() -> Self {
        Self {
            restart_limit: Some(5),
            on_wake: None,
            cleanup_hook: None,
        }
    }
}

impl std::fmt::Debug for SchedulerOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SchedulerOptions")
            .field("restart_limit", &self.restart_limit)
            .finish_non_exhaustive()
    }
}

/// Result returned by [`TaskScheduler::abort_task`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AbortTaskResult {
    /// Task received a durable abort mark (or was already marked).
    Marked,
    /// Task was already terminal.
    AlreadyTerminal,
    /// Blocked task with no owned work was settled directly as `Orphaned`.
    Orphaned,
    /// Task ID does not exist.
    NotFound,
}

/// Durable structured-concurrency task scheduler running atop a [`Session`].
pub struct TaskScheduler {
    session: Arc<Session>,
    registry: TaskRegistry,
    options: SchedulerOptions,
    last_wake: Mutex<Option<Wake>>,
    abandon_pass_pending: AtomicBool,
}

impl std::fmt::Debug for TaskScheduler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TaskScheduler")
            .field("registry", &self.registry)
            .field("options", &self.options)
            .finish_non_exhaustive()
    }
}

impl TaskScheduler {
    /// Constructs a [`TaskScheduler`] bound to `session` and `registry`.
    #[must_use]
    pub fn new(session: Arc<Session>, registry: TaskRegistry, options: SchedulerOptions) -> Self {
        Self {
            session,
            registry,
            options,
            last_wake: Mutex::new(None),
            abandon_pass_pending: AtomicBool::new(false),
        }
    }

    /// Returns a reference to the underlying [`Session`].
    #[must_use]
    pub fn session(&self) -> &Arc<Session> {
        &self.session
    }

    /// Returns a reference to the task definition [`TaskRegistry`].
    #[must_use]
    pub fn registry(&self) -> &TaskRegistry {
        &self.registry
    }

    fn compute_blocked_set(&self, tasks: &[TaskRecord]) -> BTreeSet<TaskId> {
        let mut blocked = BTreeSet::new();
        for task in tasks {
            if matches!(task.status, TaskStatus::Completing | TaskStatus::Terminal) {
                continue;
            }
            if matches!(
                resolve_handler_for_task(&self.registry, task),
                ResolvedHandler::Blocked(_)
            ) {
                blocked.insert(task.id);
            }
        }
        blocked
    }

    async fn emit_wake_update(&self) -> Result<Wake, SessionError> {
        let current = self.wake().await?;
        let changed = self.last_wake.lock().is_ok_and(|mut slot| {
            if *slot == Some(current) {
                false
            } else {
                *slot = Some(current);
                true
            }
        });
        if changed && let Some(ref cb) = self.options.on_wake {
            cb(current);
        }
        Ok(current)
    }

    /// Reconciles surviving `Running` tasks (incrementing `restarts`), evaluates `Completing` holds,
    /// and derives cascade/fail-fast abort marks after reopening storage.
    pub async fn reconcile_on_open(&self) -> Result<(), SessionError> {
        reconcile::reconcile_on_open(&self.session, self.options.cleanup_hook.as_ref()).await?;
        self.abandon_pass_pending.store(true, Ordering::SeqCst);
        let _wake = self.emit_wake_update().await?;
        Ok(())
    }

    /// Performs one deterministic scheduling/reconciliation pass (reconcile + reserve & run ready work).
    /// Returns `true` if any durable state transition or handler step occurred.
    pub async fn step_once(&self) -> Result<bool, SessionError> {
        if self.abandon_pass_pending.swap(false, Ordering::SeqCst)
            && reconcile::mark_abandon_on_restart_tasks(&self.session).await?
        {
            let _reconciled =
                reconcile::reconcile_graph(&self.session, self.options.cleanup_hook.as_ref())
                    .await?;
            let _wake = self.emit_wake_update().await?;
            return Ok(true);
        }
        if reconcile::reconcile_graph(&self.session, self.options.cleanup_hook.as_ref()).await? {
            let _wake = self.emit_wake_update().await?;
            return Ok(true);
        }

        let tasks = self.session.scan_all_tasks().await?;
        let convs = self.session.scan_all_conversations().await?;
        let now_ms = self.session.clock().now_ms();

        for task in &tasks {
            if matches!(task.status, TaskStatus::Completing | TaskStatus::Terminal) {
                continue;
            }
            if task.abort_requested {
                if has_live_ordinary_owned_work(task.id, &tasks, &convs) {
                    continue;
                }
                invoke::run_abort_invocation(&self.session, &self.registry, &self.options, task)
                    .await?;
                let _reconciled =
                    reconcile::reconcile_graph(&self.session, self.options.cleanup_hook.as_ref())
                        .await?;
                let _wake = self.emit_wake_update().await?;
                return Ok(true);
            }
        }

        for task in &tasks {
            if matches!(
                task.status,
                TaskStatus::Running | TaskStatus::Completing | TaskStatus::Terminal
            ) || task.abort_requested
            {
                continue;
            }
            let Ok(env) = TaskEnvelopeData::from_record(task) else {
                continue;
            };
            let (wake_override, sleep_wakeup) = match &env.state {
                TaskEnvelopeState::Pending { wake, .. } => (wake.clone(), None),
                TaskEnvelopeState::Sleeping { .. } => {
                    let Some(sw) = evaluate_sleep_wakeup(&env, now_ms) else {
                        continue;
                    };
                    (Some(sw.reason.clone()), Some(sw))
                }
                TaskEnvelopeState::Waiting { on, policy, .. } => {
                    let Some(wr) = evaluate_wait_wakeup(on, *policy, &tasks) else {
                        continue;
                    };
                    (Some(wr), None)
                }
                TaskEnvelopeState::Running { .. }
                | TaskEnvelopeState::Completing { .. }
                | TaskEnvelopeState::Terminal { .. } => continue,
            };

            let progressed = invoke::run_normal_invocation(
                &self.session,
                &self.registry,
                &self.options,
                task,
                wake_override,
                sleep_wakeup,
            )
            .await?;
            if progressed {
                let _reconciled =
                    reconcile::reconcile_graph(&self.session, self.options.cleanup_hook.as_ref())
                        .await?;
                let _wake = self.emit_wake_update().await?;
                return Ok(true);
            }
        }

        let _wake = self.emit_wake_update().await?;
        Ok(false)
    }

    /// Drives scheduling passes until no task can make progress at the current clock time.
    pub async fn run_until_idle(&self) -> Result<(), SessionError> {
        while self.step_once().await? {}
        Ok(())
    }

    /// Delivers a typed signal to a live task in its own commit.
    pub async fn deliver_signal(
        &self,
        task_id: TaskId,
        spec: &SignalSpec,
        key: &str,
        value: JsonValue,
    ) -> Result<SignalDeliveryResult, SessionError> {
        let spec_owned = spec.clone();
        let key_owned = key.to_owned();
        let now_ms = self.session.clock().now_ms();
        let result = self
            .session()
            .commit(CommitOptions::default(), async move |tx| {
                let _prefetched = tx.task(task_id).await?;
                tx.write(move |w| w.deliver_signal(task_id, &spec_owned, &key_owned, value, now_ms))
            })
            .await?;
        let _wake = self.emit_wake_update().await?;
        Ok(result)
    }

    /// Durably marks a live task (or directly orphans a blocked leaf task) for cancellation.
    pub async fn abort_task(&self, task_id: TaskId) -> Result<AbortTaskResult, SessionError> {
        let registry = self.registry.clone();
        let cleanup_hook = self.options.cleanup_hook.clone();
        let now_ms = self.session.clock().now_ms();

        let result = self
            .session()
            .commit(CommitOptions::default(), async move |tx| {
                let Some(record) = tx.task(task_id).await? else {
                    return Ok(tx.read_only(AbortTaskResult::NotFound));
                };
                if record.status == TaskStatus::Terminal {
                    return Ok(tx.read_only(AbortTaskResult::AlreadyTerminal));
                }
                tx.write(move |w| {
                    let tasks = w.collect_candidate_tasks()?;
                    let convs = w.collect_candidate_conversations()?;
                    let has_children = has_live_ordinary_owned_work(task_id, &tasks, &convs);
                    let mut target = record;
                    let mut env = TaskEnvelopeData::from_record(&target)?;
                    let upgrading_from_restart = target.abort_requested
                        && env.abort_reason == Some(crate::AbortReason::Restart);
                    if !target.abort_requested || upgrading_from_restart {
                        target.abort_requested = true;
                        target.restarts = 0;
                        env.abort_reason = None;
                    }

                    if !has_children
                        && target.status != TaskStatus::Completing
                        && let ResolvedHandler::Blocked(reason) =
                            resolve_handler_for_task(&registry, &target)
                    {
                        env.write_into(&mut target)?;
                        w.upsert_task(target.clone())?;
                        write_scheduler_outcome(
                            w,
                            target,
                            TaskOutcome::Orphaned {
                                reason: reason.as_str().to_owned(),
                            },
                            now_ms,
                            cleanup_hook.as_ref(),
                        )?;
                        return Ok(AbortTaskResult::Orphaned);
                    }

                    env.write_into(&mut target)?;
                    w.upsert_task(target)?;
                    Ok(AbortTaskResult::Marked)
                })
            })
            .await?;

        let _reconciled =
            reconcile::reconcile_graph(&self.session, self.options.cleanup_hook.as_ref()).await?;
        let _wake = self.emit_wake_update().await?;
        Ok(result)
    }

    /// Marks all live tasks reachable from `conversation_id` (optionally crossing background boundaries).
    pub async fn abort_conversation(
        &self,
        conversation_id: ConversationId,
        include_background: bool,
    ) -> Result<Vec<TaskId>, SessionError> {
        let tasks = self.session.scan_all_tasks().await?;
        let convs = self.session.scan_all_conversations().await?;
        let target_ids =
            ordinary_conversation_live_tasks(conversation_id, include_background, &tasks, &convs);
        let mut marked = Vec::new();
        for tid in target_ids {
            let res = self.abort_task(tid).await?;
            if matches!(res, AbortTaskResult::Marked | AbortTaskResult::Orphaned) {
                marked.push(tid);
            }
        }
        Ok(marked)
    }

    /// Computes current host [`Wake`] (`{ active, at }`) without starting invocations.
    pub async fn wake(&self) -> Result<Wake, SessionError> {
        let tasks = self.session.scan_all_tasks().await?;
        let convs = self.session.scan_all_conversations().await?;
        let blocked = self.compute_blocked_set(&tasks);
        let now_ms = self.session.clock().now_ms();
        Ok(compute_wake(&tasks, &convs, &blocked, now_ms, false))
    }

    /// Drives scheduling until `task_id` reaches `Terminal` and returns its final [`TaskOutcome`].
    pub async fn wait_for_task(&self, task_id: TaskId) -> Result<TaskOutcome, SessionError> {
        loop {
            let Some(record) = self.session.get_task_published(task_id).await? else {
                return Err(SessionError::TaskNotFound { id: task_id });
            };
            let env = TaskEnvelopeData::from_record(&record)?;
            if let TaskEnvelopeState::Terminal { outcome } = env.state {
                return Ok(outcome);
            }
            if !self.step_once().await? {
                return Err(SessionError::TaskNotTerminal { id: task_id });
            }
        }
    }

    /// Wakes `Sleeping` tasks matching `predicate` back to `Pending` (e.g., on registry reload or reopen,
    /// ). Tasks whose `until` deadline already elapsed follow the expiry path.
    pub async fn wake_sleeping_tasks<F>(&self, predicate: F) -> Result<usize, SessionError>
    where
        F: Fn(&TaskRecord, &JsonValue) -> bool + Send + 'static,
    {
        let now_ms = self.session.clock().now_ms();
        let woken = self
            .session()
            .commit(CommitOptions::default(), async move |tx| {
                tx.write(move |w| {
                    let tasks = w.collect_candidate_tasks()?;
                    let mut count = 0usize;
                    for mut rec in tasks {
                        if rec.status != TaskStatus::Sleeping || rec.abort_requested {
                            continue;
                        }
                        let mut env = TaskEnvelopeData::from_record(&rec)?;
                        let TaskEnvelopeState::Sleeping {
                            checkpoint,
                            until,
                            signals,
                        } = env.state.clone()
                        else {
                            continue;
                        };
                        if !predicate(&rec, &checkpoint) {
                            continue;
                        }
                        let wake = if until.is_some_and(|u| now_ms >= u) {
                            if signals.is_empty() {
                                Some(crate::WakeReason::Time)
                            } else {
                                for sig in &signals {
                                    if !matches!(
                                        env.get_signal_memo(&sig.signal, &sig.key)?,
                                        Some(crate::SignalMemoEntry::Value { .. })
                                    ) {
                                        env.set_signal_memo(
                                            &sig.signal,
                                            &sig.key,
                                            &crate::SignalMemoEntry::Expired { expired: true },
                                        )?;
                                    }
                                }
                                Some(crate::WakeReason::Expired)
                            }
                        } else {
                            None
                        };
                        env.state = TaskEnvelopeState::Pending { checkpoint, wake };
                        env.write_into(&mut rec)?;
                        w.upsert_task(rec)?;
                        count = count.saturating_add(1);
                    }
                    Ok(count)
                })
            })
            .await?;
        if woken > 0 {
            let _wake = self.emit_wake_update().await?;
        }
        Ok(woken)
    }

    /// Gracefully closes the scheduler, writing stopped running tasks back as `Pending` without
    /// incrementing `restarts`.
    pub async fn close(&self) -> Result<(), SessionError> {
        reconcile::close_running_tasks(&self.session).await
    }
}
