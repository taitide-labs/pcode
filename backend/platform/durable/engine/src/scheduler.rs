mod invoke;
mod reconcile;

use pcode_delta::JsonValue;
use pcode_durable_core::{
    AbortReason, ConversationId, SessionError, SignalDeliveryResult, SignalSpec, TaskEnvelopeData,
    TaskEnvelopeState, TaskId, TaskOutcome, TaskRecord, TaskStatus, Wake, compute_wake,
    evaluate_sleep_wakeup, evaluate_wait_wakeup, has_live_ordinary_owned_work,
    ordinary_conversation_live_tasks,
};
use std::collections::BTreeMap;

use crate::{CommitOptions, Session, WriteTx};
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use crate::TaskRegistry;

use self::reconcile::{ResolvedHandler, resolve_handler_for_task, write_scheduler_outcome};

pub type OnWakeFn = Arc<dyn Fn(Wake) + Send + Sync>;

pub type TerminalCleanupFn = Arc<
    dyn Fn(&mut WriteTx<'_>, &TaskRecord, &TaskOutcome) -> Result<(), SessionError> + Send + Sync,
>;

pub type AbandonExemptFn =
    Arc<dyn Fn(&TaskRecord, &BTreeMap<TaskId, TaskRecord>) -> bool + Send + Sync>;

#[derive(Clone)]
pub struct SchedulerOptions {
    pub restart_limit: Option<u32>,
    pub on_wake: Option<OnWakeFn>,
    pub on_terminal_cleanup: Option<TerminalCleanupFn>,
    pub is_abandon_exempt: Option<AbandonExemptFn>,
}

impl Default for SchedulerOptions {
    fn default() -> Self {
        Self {
            restart_limit: Some(5),
            on_wake: None,
            on_terminal_cleanup: None,
            is_abandon_exempt: None,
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AbortTaskResult {
    Marked,
    AlreadyTerminal,
    Orphaned,
    NotFound,
}

#[derive(Clone)]
pub struct TaskScheduler {
    session: Session,
    registry: TaskRegistry,
    options: SchedulerOptions,
    last_wake: Arc<Mutex<Option<Wake>>>,
    abandon_pass_pending: Arc<AtomicBool>,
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
    #[must_use]
    pub fn new(session: Session, registry: TaskRegistry, options: SchedulerOptions) -> Self {
        Self {
            session,
            registry,
            options,
            last_wake: Arc::new(Mutex::new(None)),
            abandon_pass_pending: Arc::new(AtomicBool::new(false)),
        }
    }

    #[must_use]
    pub const fn session(&self) -> &Session {
        &self.session
    }

    #[must_use]
    pub const fn registry(&self) -> &TaskRegistry {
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

    pub async fn reconcile_on_open(&self) -> Result<(), SessionError> {
        reconcile::reconcile_on_open(&self.session, self.options.on_terminal_cleanup.clone())
            .await?;
        self.abandon_pass_pending.store(true, Ordering::SeqCst);
        let _wake = self.emit_wake_update().await?;
        Ok(())
    }

    pub async fn step_once(&self) -> Result<bool, SessionError> {
        if self.abandon_pass_pending.swap(false, Ordering::SeqCst)
            && reconcile::mark_abandon_on_restart_tasks(
                &self.session,
                self.options.is_abandon_exempt.clone(),
            )
            .await?
        {
            let _reconciled =
                reconcile::reconcile_graph(&self.session, self.options.on_terminal_cleanup.clone())
                    .await?;
            let _wake = self.emit_wake_update().await?;
            return Ok(true);
        }
        if reconcile::reconcile_graph(&self.session, self.options.on_terminal_cleanup.clone())
            .await?
        {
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
                let _reconciled = reconcile::reconcile_graph(
                    &self.session,
                    self.options.on_terminal_cleanup.clone(),
                )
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
                let _reconciled = reconcile::reconcile_graph(
                    &self.session,
                    self.options.on_terminal_cleanup.clone(),
                )
                .await?;
                let _wake = self.emit_wake_update().await?;
                return Ok(true);
            }
        }

        let _wake = self.emit_wake_update().await?;
        Ok(false)
    }

    pub async fn run_until_idle(&self) -> Result<(), SessionError> {
        while self.step_once().await? {}
        Ok(())
    }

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

    pub async fn abort_task(&self, task_id: TaskId) -> Result<AbortTaskResult, SessionError> {
        let registry = self.registry.clone();
        let on_cleanup = self.options.on_terminal_cleanup.clone();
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
                    let upgrading_from_restart =
                        target.abort_requested && env.abort_reason == Some(AbortReason::Restart);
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
                            on_cleanup.as_ref(),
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
            reconcile::reconcile_graph(&self.session, self.options.on_terminal_cleanup.clone())
                .await?;
        let _wake = self.emit_wake_update().await?;
        Ok(result)
    }

    pub async fn reconcile(&self) -> Result<bool, SessionError> {
        let changed =
            reconcile::reconcile_graph(&self.session, self.options.on_terminal_cleanup.clone())
                .await?;
        let _wake = self.emit_wake_update().await?;
        Ok(changed)
    }

    pub async fn abort_conversation(
        &self,
        conversation_id: ConversationId,
        include_background: bool,
    ) -> Result<Vec<TaskId>, SessionError> {
        let marked = self
            .session
            .commit(CommitOptions::default(), async move |tx| {
                let Some(_conv) = tx.conversation(conversation_id).await? else {
                    return Err(SessionError::ConversationNotFound {
                        id: conversation_id,
                    });
                };
                tx.write(move |w| {
                    let tasks = w.collect_candidate_tasks()?;
                    let convs = w.collect_candidate_conversations()?;
                    let target_ids = ordinary_conversation_live_tasks(
                        conversation_id,
                        include_background,
                        &tasks,
                        &convs,
                    );
                    let mut marked = Vec::new();
                    for tid in target_ids {
                        let Some(mut rec) = w.candidate_task(tid)? else {
                            continue;
                        };
                        if rec.status == TaskStatus::Terminal {
                            continue;
                        }
                        let mut env = TaskEnvelopeData::from_record(&rec)?;
                        let upgrading =
                            rec.abort_requested && env.abort_reason == Some(AbortReason::Restart);
                        if !rec.abort_requested || upgrading {
                            rec.abort_requested = true;
                            rec.restarts = 0;
                            env.abort_reason = None;
                            env.write_into(&mut rec)?;
                            w.upsert_task(rec)?;
                            marked.push(tid);
                        }
                    }
                    Ok(marked)
                })
            })
            .await?;

        let _reconciled = self.reconcile().await?;
        Ok(marked)
    }

    pub async fn wake(&self) -> Result<Wake, SessionError> {
        let tasks = self.session.scan_all_tasks().await?;
        let convs = self.session.scan_all_conversations().await?;
        let blocked = self.compute_blocked_set(&tasks);
        let now_ms = self.session.clock().now_ms();
        Ok(compute_wake(&tasks, &convs, &blocked, now_ms, false))
    }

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

    pub async fn wake_sleeping_tasks<F>(&self, predicate: F) -> Result<usize, SessionError>
    where
        F: Fn(&TaskRecord, &JsonValue) -> bool + Send + 'static,
    {
        let woken = self
            .session
            .commit(CommitOptions::default(), async move |tx| {
                tx.write(move |w| {
                    let tasks = w.collect_candidate_tasks()?;
                    let mut count = 0usize;
                    for mut rec in tasks {
                        if rec.status != TaskStatus::Sleeping || rec.abort_requested {
                            continue;
                        }
                        let mut env = TaskEnvelopeData::from_record(&rec)?;
                        if let TaskEnvelopeState::Sleeping { checkpoint, .. } = env.state
                            && predicate(&rec, &checkpoint)
                        {
                            env.state = TaskEnvelopeState::Pending {
                                checkpoint,
                                wake: None,
                            };
                            env.write_into(&mut rec)?;
                            w.upsert_task(rec)?;
                            count = count.saturating_add(1);
                        }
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

    pub async fn close(&self) -> Result<(), SessionError> {
        reconcile::close_running_tasks(&self.session).await?;
        self.session.close().await
    }
}

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<TaskScheduler>();
};
