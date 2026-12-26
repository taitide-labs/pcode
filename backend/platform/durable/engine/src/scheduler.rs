mod abort;
mod core;
mod reconcile;
mod state;
mod wake;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use pcode_delta::JsonValue;
use pcode_durable_core::{
    AbortScope, ActiveTaskGraph, ConversationId, SessionError, SignalDeliveryResult, SignalSpec,
    StorageWrite, TaskEnvelopeState, TaskId, TaskOutcome, TaskRecord, TaskStatus, Wake,
};

use crate::{CommitOptions, DurableEventSink, Session, TaskRegistry, WatchEnd, WriteTx};

pub(crate) use self::reconcile::drain_completing_ancestors_with_graph;
use self::state::{SchedulerInner, SchedulerLifecycle, StepGuard};

pub type OnWakeFn = Arc<dyn Fn(Wake) + Send + Sync>;

pub type LimitsRestartsFn = Arc<dyn Fn(&str) -> bool + Send + Sync>;

pub type TerminalCleanupFn = Arc<
    dyn Fn(&mut WriteTx<'_>, &TaskRecord, &TaskOutcome) -> Result<(), SessionError> + Send + Sync,
>;

pub type AbandonExemptFn =
    Arc<dyn Fn(&TaskRecord, &BTreeMap<TaskId, TaskRecord>) -> bool + Send + Sync>;

pub type TaskFaultedFn = Arc<dyn Fn(&TaskRecord, &TaskOutcome) + Send + Sync>;

pub type FatalErrorFn = Arc<dyn Fn(SessionError) + Send + Sync>;

const DEFAULT_MAX_CONCURRENCY: usize = 64;

#[derive(Clone)]
pub struct SchedulerOptions {
    pub restart_limit: Option<u32>,
    pub limits_restarts: Option<LimitsRestartsFn>,
    pub on_wake: Option<OnWakeFn>,
    pub on_terminal_cleanup: Option<TerminalCleanupFn>,
    pub is_abandon_exempt: Option<AbandonExemptFn>,
    pub on_task_faulted: Option<TaskFaultedFn>,
    pub on_fatal_error: Option<FatalErrorFn>,
    pub event_sink: Option<Arc<dyn DurableEventSink>>,
    pub fail_closed_on_migration_error: bool,
    pub max_concurrency: usize,
}

impl Default for SchedulerOptions {
    fn default() -> Self {
        Self {
            restart_limit: Some(5),
            limits_restarts: None,
            on_wake: None,
            on_terminal_cleanup: None,
            is_abandon_exempt: None,
            on_task_faulted: None,
            on_fatal_error: None,
            event_sink: None,
            fail_closed_on_migration_error: false,
            max_concurrency: DEFAULT_MAX_CONCURRENCY,
        }
    }
}

impl SchedulerOptions {
    pub(crate) fn enforces_restart_limit(&self, kind: &str) -> bool {
        self.limits_restarts.as_ref().is_none_or(|pred| pred(kind))
    }
}

impl std::fmt::Debug for SchedulerOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SchedulerOptions")
            .field("restart_limit", &self.restart_limit)
            .field(
                "fail_closed_on_migration_error",
                &self.fail_closed_on_migration_error,
            )
            .field("max_concurrency", &self.max_concurrency)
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
    inner: Arc<SchedulerInner>,
}

impl std::fmt::Debug for TaskScheduler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TaskScheduler")
            .field("registry", &self.inner.registry)
            .field("options", &self.inner.options)
            .finish_non_exhaustive()
    }
}

impl TaskScheduler {
    #[must_use]
    pub fn new(session: Session, registry: TaskRegistry, options: SchedulerOptions) -> Self {
        if let Some(ref sink) = options.event_sink {
            session.set_event_sink(Some(Arc::clone(sink)));
        }
        Self {
            inner: Arc::new(SchedulerInner::new(session, registry, options)),
        }
    }

    #[must_use]
    pub fn session(&self) -> &Session {
        &self.inner.session
    }

    #[must_use]
    pub fn registry(&self) -> &TaskRegistry {
        &self.inner.registry
    }

    #[must_use]
    pub fn is_running(&self) -> bool {
        self.inner.is_running()
    }

    #[must_use]
    pub fn last_fatal_error(&self) -> Option<SessionError> {
        self.inner.last_fatal_error()
    }

    pub async fn reconcile_on_open(&self) -> Result<(), SessionError> {
        if self.inner.session.is_read_only() {
            return Ok(());
        }
        let snapshot = reconcile::reconcile_on_open(
            &self.inner.session,
            self.inner.options.on_terminal_cleanup.clone(),
        )
        .await?;
        {
            let mut guard = self.inner.lock_state()?;
            guard.open_watermark_task_id = snapshot.open_watermark_task_id;
            guard.abandon_candidates = snapshot.abandon_candidates;
        }
        let _wake = self.inner.emit_wake_update().await?;
        Ok(())
    }

    pub fn resume(&self) -> Result<(), SessionError> {
        if self.inner.session.is_read_only() {
            return Err(SessionError::ReadOnlySession);
        }
        if self.inner.session.is_failed() {
            return Err(SessionError::SessionFailed);
        }
        let mut guard = self.inner.lock_state()?;
        match guard.lifecycle {
            SchedulerLifecycle::Closing | SchedulerLifecycle::Closed => {
                return Err(SessionError::SessionClosed);
            }
            SchedulerLifecycle::Running => {
                drop(guard);
                self.inner.driver_wake.notify_one();
                return Ok(());
            }
            SchedulerLifecycle::Paused => {}
        }
        if guard.active_steps > 0 {
            return Err(SessionError::SchedulerModeConflict {
                detail: "cannot resume concurrent driver while step_once is in progress".to_owned(),
            });
        }
        guard.lifecycle = SchedulerLifecycle::Running;
        guard.last_fatal_error = None;
        let runner = Arc::clone(&self.inner);
        guard.driver_handle = Some(tokio::spawn(core::run_driver(runner)));
        drop(guard);
        self.inner.driver_wake.notify_one();
        Ok(())
    }

    async fn run_reconcile_and_cancel(&self) -> Result<bool, SessionError> {
        let (reconciled, cascaded) = reconcile::reconcile_graph(
            &self.inner.session,
            self.inner.options.on_terminal_cleanup.clone(),
        )
        .await?;
        if !cascaded.is_empty() {
            self.inner.cancel_in_flight_normal(&cascaded);
        }
        Ok(reconciled)
    }

    async fn step_once_with_graph(
        &self,
        graph: Option<ActiveTaskGraph>,
    ) -> Result<(bool, Option<ActiveTaskGraph>), SessionError> {
        if self.inner.session.is_read_only() {
            return Err(SessionError::ReadOnlySession);
        }
        {
            let mut guard = self.inner.lock_state()?;
            match guard.lifecycle {
                SchedulerLifecycle::Closing | SchedulerLifecycle::Closed => {
                    return Err(SessionError::SessionClosed);
                }
                SchedulerLifecycle::Running => {
                    return Err(SessionError::SchedulerModeConflict {
                        detail: "cannot call step_once while concurrent driver is running"
                            .to_owned(),
                    });
                }
                SchedulerLifecycle::Paused => {
                    guard.active_steps = guard.active_steps.saturating_add(1);
                }
            }
        }
        let _step_guard = StepGuard { inner: &self.inner };

        let graph = match graph {
            Some(existing) => existing,
            None => self.inner.session.snapshot_active_graph().await?,
        };
        let in_flight = BTreeSet::new();
        let (progressed, next_graph) =
            match core::step_up_to(&self.inner, &graph, &in_flight, 1, false).await? {
                core::StepBatch::ProgressedOnly => {
                    let post_graph = self.inner.session.snapshot_active_graph().await?;
                    if post_graph.needs_reconcile() {
                        let _reconciled = self.run_reconcile_and_cancel().await?;
                        (true, None)
                    } else {
                        (true, Some(post_graph))
                    }
                }
                core::StepBatch::Reserved(reserved) => {
                    core::execute_single_step_invocations(&self.inner, reserved).await;
                    let post_graph = self.inner.session.snapshot_active_graph().await?;
                    if post_graph.needs_reconcile() {
                        let _reconciled = self.run_reconcile_and_cancel().await?;
                        (true, None)
                    } else {
                        (true, Some(post_graph))
                    }
                }
                core::StepBatch::Idle => (false, None),
            };
        if self.inner.options.on_wake.is_some() {
            let _wake = self.inner.emit_wake_update().await?;
        }
        Ok((progressed, next_graph))
    }

    pub async fn step_once(&self) -> Result<bool, SessionError> {
        let (progressed, _next_graph) = self.step_once_with_graph(None).await?;
        Ok(progressed)
    }

    pub async fn run_until_idle(&self) -> Result<(), SessionError> {
        let mut next_graph = None;
        loop {
            let (progressed, cached) = self.step_once_with_graph(next_graph).await?;
            if !progressed {
                return Ok(());
            }
            next_graph = cached;
        }
    }

    pub async fn deliver_signal(
        &self,
        task_id: TaskId,
        spec: &SignalSpec,
        key: &str,
        value: JsonValue,
    ) -> Result<SignalDeliveryResult, SessionError> {
        if self.inner.session.is_read_only() {
            return Err(SessionError::ReadOnlySession);
        }
        let spec_owned = spec.clone();
        let key_owned = key.to_owned();
        let now_ms = self.inner.session.clock().now_ms();
        let result = self
            .inner
            .session
            .commit(CommitOptions::default(), move |tx| {
                let _prefetched = tx.task(task_id)?;
                tx.write(move |w| w.deliver_signal(task_id, &spec_owned, &key_owned, value, now_ms))
            })
            .await?;
        self.inner.driver_wake.notify_one();
        let _wake = self.inner.emit_wake_update().await?;
        Ok(result)
    }

    pub async fn abort_task(&self, task_id: TaskId) -> Result<AbortTaskResult, SessionError> {
        abort::abort_task(&self.inner, task_id).await
    }

    pub async fn reconcile(&self) -> Result<bool, SessionError> {
        if self.inner.session.is_read_only() {
            return Err(SessionError::ReadOnlySession);
        }
        let (changed, cascaded) = reconcile::reconcile_graph(
            &self.inner.session,
            self.inner.options.on_terminal_cleanup.clone(),
        )
        .await?;
        if !cascaded.is_empty() {
            self.inner.cancel_in_flight_normal(&cascaded);
        }
        self.inner.driver_wake.notify_one();
        let _wake = self.inner.emit_wake_update().await?;
        Ok(changed)
    }

    pub async fn abort_conversation(
        &self,
        conversation_id: ConversationId,
        scope: AbortScope,
    ) -> Result<Vec<TaskId>, SessionError> {
        abort::abort_conversation(&self.inner, conversation_id, scope).await
    }

    pub async fn wake(&self) -> Result<Wake, SessionError> {
        self.inner.compute_current_wake().await
    }

    pub async fn wait_for_task(&self, task_id: TaskId) -> Result<TaskOutcome, SessionError> {
        let mut commits = self.inner.session.observe_commits()?;
        let Some(record) = self.inner.session.get_task_published(task_id).await? else {
            return Err(SessionError::TaskNotFound { id: task_id });
        };
        if let TaskEnvelopeState::Terminal { outcome } = record.envelope {
            return Ok(outcome);
        }

        let should_resume = {
            let guard = self.inner.lock_state()?;
            !self.inner.session.is_read_only() && guard.lifecycle == SchedulerLifecycle::Paused
        };
        if should_resume {
            self.resume()?;
        }

        loop {
            match commits.next_commit().await {
                Ok(publication) => {
                    for write in &publication.writes {
                        if let StorageWrite::Task { value } = write
                            && value.id == task_id
                            && let TaskEnvelopeState::Terminal { outcome } = &value.envelope
                        {
                            return Ok(outcome.clone());
                        }
                    }
                }
                Err(WatchEnd::Lagged) => {
                    commits = self.inner.session.observe_commits()?;
                    let Some(record) = self.inner.session.get_task_published(task_id).await? else {
                        return Err(SessionError::TaskNotFound { id: task_id });
                    };
                    if let TaskEnvelopeState::Terminal { outcome } = record.envelope {
                        return Ok(outcome);
                    }
                }
                Err(WatchEnd::Ended | WatchEnd::Stopped) => {
                    return Err(SessionError::SessionClosed);
                }
                Err(WatchEnd::Failed { .. }) => {
                    return Err(SessionError::SessionFailed);
                }
            }
        }
    }

    pub async fn wake_sleeping_tasks<F>(&self, predicate: F) -> Result<usize, SessionError>
    where
        F: Fn(&TaskRecord, &JsonValue) -> bool + Send + 'static,
    {
        if self.inner.session.is_read_only() {
            return Err(SessionError::ReadOnlySession);
        }
        let woken = self
            .inner
            .session
            .commit(CommitOptions::default(), move |tx| {
                tx.write(move |w| {
                    let tasks = w.collect_candidate_tasks()?;
                    let mut count = 0usize;
                    for mut rec in tasks {
                        if rec.status() != TaskStatus::Sleeping || rec.abort_requested {
                            continue;
                        }
                        let should_wake = matches!(
                            &rec.envelope,
                            TaskEnvelopeState::Sleeping { checkpoint, .. } if predicate(&rec, checkpoint)
                        );
                        if should_wake
                            && let TaskEnvelopeState::Sleeping { checkpoint, .. } = rec.envelope
                        {
                            rec.envelope = TaskEnvelopeState::Pending {
                                checkpoint,
                                wake: None,
                            };
                            w.upsert_task(rec)?;
                            count = count.saturating_add(1);
                        }
                    }
                    Ok(count)
                })
            })
            .await?;
        if woken > 0 {
            self.inner.driver_wake.notify_one();
            let _wake = self.inner.emit_wake_update().await?;
        }
        Ok(woken)
    }

    pub async fn close(&self) -> Result<(), SessionError> {
        let (already_closed, driver_handle) = {
            let mut guard = self.inner.lock_state()?;
            if guard.lifecycle == SchedulerLifecycle::Closed {
                (true, None)
            } else {
                guard.lifecycle = SchedulerLifecycle::Closing;
                (false, guard.driver_handle.take())
            }
        };
        if already_closed {
            return self.inner.session.close().await;
        }

        self.inner.cancel_all_in_flight();
        self.inner.driver_wake.notify_waiters();

        if let Some(handle) = driver_handle {
            let _joined = handle.await;
        }
        self.inner.wait_for_active_steps_and_in_flight().await;

        if !self.inner.session.is_read_only() && !self.inner.session.is_failed() {
            match reconcile::close_running_tasks(&self.inner.session).await {
                Ok(()) | Err(SessionError::SessionClosed | SessionError::SessionFailed) => {}
                Err(err) => return Err(err),
            }
        }

        {
            let mut guard = self.inner.lock_state()?;
            guard.lifecycle = SchedulerLifecycle::Closed;
            guard.graph = None;
        }
        self.inner.session.close().await
    }
}

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<TaskScheduler>();
};
