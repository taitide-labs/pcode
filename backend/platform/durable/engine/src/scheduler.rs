mod abort;
mod driver;
mod invoke;
mod reconcile;
mod wake;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, MutexGuard};

use pcode_backend_core::WatchCancelHandle;
use pcode_delta::JsonValue;
use pcode_durable_core::{
    AbortScope, ConversationId, ConversationRecord, SessionError, SignalDeliveryResult, SignalSpec,
    StorageError, StorageWrite, TaskEnvelopeData, TaskEnvelopeState, TaskId, TaskOutcome,
    TaskRecord, TaskStatus, Wake, compute_wake, evaluate_sleep_wakeup, evaluate_wait_wakeup,
    has_live_ordinary_owned_work,
};
use tokio::sync::Notify;
use tokio::task::JoinHandle;

use crate::{CommitOptions, CommitPublication, Session, TaskRegistry, WatchEnd, WriteTx};

use self::driver::LiveMirror;
use self::reconcile::{ResolvedHandler, needs_graph_reconcile, resolve_handler_for_task};
use self::wake::WakeNotifier;

pub type OnWakeFn = Arc<dyn Fn(Wake) + Send + Sync>;

pub type LimitsRestartsFn = Arc<dyn Fn(&str) -> bool + Send + Sync>;

pub type TerminalCleanupFn = Arc<
    dyn Fn(&mut WriteTx<'_>, &TaskRecord, &TaskOutcome) -> Result<(), SessionError> + Send + Sync,
>;

pub type AbandonExemptFn =
    Arc<dyn Fn(&TaskRecord, &BTreeMap<TaskId, TaskRecord>) -> bool + Send + Sync>;

#[derive(Clone)]
pub struct SchedulerOptions {
    pub restart_limit: Option<u32>,
    pub limits_restarts: Option<LimitsRestartsFn>,
    pub on_wake: Option<OnWakeFn>,
    pub on_terminal_cleanup: Option<TerminalCleanupFn>,
    pub is_abandon_exempt: Option<AbandonExemptFn>,
}

impl Default for SchedulerOptions {
    fn default() -> Self {
        Self {
            restart_limit: Some(5),
            limits_restarts: None,
            on_wake: None,
            on_terminal_cleanup: None,
            is_abandon_exempt: None,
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SchedulerLifecycle {
    Paused,
    Running,
    Closing,
    Closed,
}

#[derive(Debug, Clone)]
struct InFlightInvocation {
    cancel: WatchCancelHandle,
    abort_mode: bool,
}

struct SchedulerState {
    lifecycle: SchedulerLifecycle,
    active_steps: usize,
    driver_handle: Option<JoinHandle<()>>,
    in_flight: BTreeMap<TaskId, InFlightInvocation>,
    open_watermark_task_id: Option<TaskId>,
    abandon_candidates: BTreeSet<TaskId>,
    mirror: LiveMirror,
}

pub(super) struct SchedulerInner {
    pub(super) session: Session,
    pub(super) registry: TaskRegistry,
    pub(super) options: SchedulerOptions,
    state: Mutex<SchedulerState>,
    pub(super) driver_wake: Arc<Notify>,
    in_flight_notify: Arc<Notify>,
    wake_notifier: WakeNotifier,
}

struct StepGuard<'a> {
    inner: &'a SchedulerInner,
}

impl Drop for StepGuard<'_> {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.inner.state.lock() {
            guard.active_steps = guard.active_steps.saturating_sub(1);
        }
        self.inner.in_flight_notify.notify_waiters();
    }
}

impl SchedulerInner {
    fn lock_state(&self) -> Result<MutexGuard<'_, SchedulerState>, SessionError> {
        self.state.lock().map_err(|err| {
            SessionError::Storage(StorageError::Backend {
                detail: format!("task scheduler mutex poisoned: {err}"),
            })
        })
    }

    pub(super) fn is_running(&self) -> bool {
        self.state
            .lock()
            .is_ok_and(|guard| guard.lifecycle == SchedulerLifecycle::Running)
    }

    pub(super) fn is_closing(&self) -> bool {
        self.state.lock().is_ok_and(|guard| {
            matches!(
                guard.lifecycle,
                SchedulerLifecycle::Closing | SchedulerLifecycle::Closed
            )
        })
    }

    pub(super) fn is_in_flight(&self, task_id: TaskId) -> bool {
        self.state
            .lock()
            .is_ok_and(|guard| guard.in_flight.contains_key(&task_id))
    }

    pub(super) fn register_in_flight(
        &self,
        task_id: TaskId,
        cancel: WatchCancelHandle,
        abort_mode: bool,
    ) -> bool {
        let Ok(mut guard) = self.state.lock() else {
            return false;
        };
        if matches!(
            guard.lifecycle,
            SchedulerLifecycle::Closing | SchedulerLifecycle::Closed
        ) {
            return false;
        }
        if guard.in_flight.contains_key(&task_id) {
            return false;
        }
        guard
            .in_flight
            .insert(task_id, InFlightInvocation { cancel, abort_mode });
        true
    }

    pub(super) fn remove_in_flight(&self, task_id: TaskId) {
        if let Ok(mut guard) = self.state.lock() {
            let _removed = guard.in_flight.remove(&task_id);
        }
        self.in_flight_notify.notify_waiters();
    }

    pub(super) fn cancel_in_flight_normal(&self, task_ids: &[TaskId]) {
        let handles: Vec<WatchCancelHandle> = {
            let Ok(guard) = self.state.lock() else {
                return;
            };
            task_ids
                .iter()
                .filter_map(|id| guard.in_flight.get(id))
                .filter(|entry| !entry.abort_mode)
                .map(|entry| entry.cancel.clone())
                .collect()
        };
        for handle in handles {
            handle.cancel();
        }
    }

    pub(super) fn cancel_all_in_flight(&self) {
        let handles: Vec<WatchCancelHandle> = {
            let Ok(guard) = self.state.lock() else {
                return;
            };
            guard
                .in_flight
                .values()
                .map(|entry| entry.cancel.clone())
                .collect()
        };
        for handle in handles {
            handle.cancel();
        }
    }

    pub(super) fn install_mirror(
        &self,
        tasks: Vec<TaskRecord>,
        conversations: Vec<ConversationRecord>,
    ) {
        if let Ok(mut guard) = self.state.lock() {
            guard.mirror.reset(tasks, conversations);
        }
    }

    pub(super) fn apply_publication_to_mirror(&self, publication: CommitPublication) {
        let abort_marked = {
            let Ok(mut guard) = self.state.lock() else {
                return;
            };
            guard.mirror.apply_publication(publication)
        };
        if !abort_marked.is_empty() {
            self.cancel_in_flight_normal(&abort_marked);
        }
    }

    pub(super) fn snapshot_mirror_for_pass(
        &self,
    ) -> (Vec<TaskRecord>, Vec<ConversationRecord>, BTreeSet<TaskId>) {
        let Ok(guard) = self.state.lock() else {
            return (Vec::new(), Vec::new(), BTreeSet::new());
        };
        (
            guard.mirror.tasks.values().cloned().collect(),
            guard.mirror.conversations.values().cloned().collect(),
            guard.in_flight.keys().copied().collect(),
        )
    }

    pub(super) fn clear_driver_state(&self) {
        if let Ok(mut guard) = self.state.lock() {
            guard.in_flight.clear();
            guard.mirror.clear();
            if guard.lifecycle == SchedulerLifecycle::Running {
                guard.lifecycle = SchedulerLifecycle::Paused;
            }
        }
        self.in_flight_notify.notify_waiters();
    }

    pub(super) fn take_abandon_candidates(&self) -> Option<(BTreeSet<TaskId>, Option<TaskId>)> {
        let Ok(mut guard) = self.state.lock() else {
            return None;
        };
        if guard.abandon_candidates.is_empty() {
            return None;
        }
        let candidates = std::mem::take(&mut guard.abandon_candidates);
        Some((candidates, guard.open_watermark_task_id))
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

    pub(super) async fn compute_current_wake(&self) -> Result<Wake, SessionError> {
        if self.session.is_read_only() {
            return Ok(Wake {
                active: false,
                at: None,
            });
        }
        let (mirror_snapshot, abandon_pending, has_in_flight) = {
            let guard = self.lock_state()?;
            let snapshot = if guard.mirror.active {
                Some((
                    guard.mirror.tasks.values().cloned().collect::<Vec<_>>(),
                    guard
                        .mirror
                        .conversations
                        .values()
                        .cloned()
                        .collect::<Vec<_>>(),
                ))
            } else {
                None
            };
            (
                snapshot,
                !guard.abandon_candidates.is_empty(),
                !guard.in_flight.is_empty(),
            )
        };
        let (tasks, convs) = match mirror_snapshot {
            Some(pair) => pair,
            None => (
                self.session.scan_all_tasks().await?,
                self.session.scan_all_conversations().await?,
            ),
        };
        let blocked = self.compute_blocked_set(&tasks);
        let now_ms = self.session.clock().now_ms();
        let reconcile_pending =
            abandon_pending || has_in_flight || needs_graph_reconcile(&tasks, &convs);
        Ok(compute_wake(
            &tasks,
            &convs,
            &blocked,
            now_ms,
            reconcile_pending,
        ))
    }

    pub(super) async fn emit_wake_update(&self) -> Result<Wake, SessionError> {
        if self.session.is_read_only() {
            return Ok(Wake {
                active: false,
                at: None,
            });
        }
        let ticket = self.wake_notifier.next_ticket()?;
        let current = self.compute_current_wake().await?;
        self.wake_notifier
            .publish(ticket, current, self.options.on_wake.as_ref())?;
        Ok(current)
    }

    async fn wait_for_active_steps_and_in_flight(&self) {
        loop {
            let notified = self.in_flight_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let Ok(guard) = self.state.lock() else {
                    return;
                };
                if guard.active_steps == 0 && guard.in_flight.is_empty() {
                    return;
                }
            }
            notified.await;
        }
    }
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
        Self {
            inner: Arc::new(SchedulerInner {
                session,
                registry,
                options,
                state: Mutex::new(SchedulerState {
                    lifecycle: SchedulerLifecycle::Paused,
                    active_steps: 0,
                    driver_handle: None,
                    in_flight: BTreeMap::new(),
                    open_watermark_task_id: None,
                    abandon_candidates: BTreeSet::new(),
                    mirror: LiveMirror::default(),
                }),
                driver_wake: Arc::new(Notify::new()),
                in_flight_notify: Arc::new(Notify::new()),
                wake_notifier: WakeNotifier::new(),
            }),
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
        let runner = Arc::clone(&self.inner);
        guard.driver_handle = Some(tokio::spawn(driver::run_driver(runner)));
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

    async fn step_abandon_pass(&self) -> Result<bool, SessionError> {
        let Some((candidates, watermark)) = self.inner.take_abandon_candidates() else {
            return Ok(false);
        };
        let (changed, marked) = reconcile::mark_abandon_on_restart_tasks(
            &self.inner.session,
            candidates,
            watermark,
            self.inner.options.is_abandon_exempt.clone(),
        )
        .await?;
        if !marked.is_empty() {
            self.inner.cancel_in_flight_normal(&marked);
        }
        if !changed {
            return Ok(false);
        }
        let _reconciled = self.run_reconcile_and_cancel().await?;
        let _wake = self.inner.emit_wake_update().await?;
        Ok(true)
    }

    async fn step_first_ready_abort(
        &self,
        tasks: &[TaskRecord],
        convs: &[ConversationRecord],
    ) -> Result<bool, SessionError> {
        for task in tasks {
            if matches!(task.status, TaskStatus::Completing | TaskStatus::Terminal)
                || !task.abort_requested
                || has_live_ordinary_owned_work(task.id, tasks, convs)
            {
                continue;
            }
            let progressed = invoke::run_abort_invocation(&self.inner, task).await?;
            if progressed {
                let _reconciled = self.run_reconcile_and_cancel().await?;
                let _wake = self.inner.emit_wake_update().await?;
                return Ok(true);
            }
        }
        Ok(false)
    }

    async fn step_first_ready_normal(
        &self,
        tasks: &[TaskRecord],
        now_ms: u64,
    ) -> Result<bool, SessionError> {
        for task in tasks {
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
                    let Some(wr) = evaluate_wait_wakeup(on, *policy, tasks) else {
                        continue;
                    };
                    (Some(wr), None)
                }
                TaskEnvelopeState::Running { .. }
                | TaskEnvelopeState::Completing { .. }
                | TaskEnvelopeState::Terminal { .. } => continue,
            };

            let progressed =
                invoke::run_normal_invocation(&self.inner, task, wake_override, sleep_wakeup)
                    .await?;
            if progressed {
                let _reconciled = self.run_reconcile_and_cancel().await?;
                let _wake = self.inner.emit_wake_update().await?;
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub async fn step_once(&self) -> Result<bool, SessionError> {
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

        if self.step_abandon_pass().await? {
            return Ok(true);
        }
        if self.run_reconcile_and_cancel().await? {
            let _wake = self.inner.emit_wake_update().await?;
            return Ok(true);
        }

        let tasks = self.inner.session.scan_all_tasks().await?;
        let convs = self.inner.session.scan_all_conversations().await?;
        if self.step_first_ready_abort(&tasks, &convs).await? {
            return Ok(true);
        }

        let now_ms = self.inner.session.clock().now_ms();
        if self.step_first_ready_normal(&tasks, now_ms).await? {
            return Ok(true);
        }

        let _wake = self.inner.emit_wake_update().await?;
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
        if self.inner.session.is_read_only() {
            return Err(SessionError::ReadOnlySession);
        }
        let spec_owned = spec.clone();
        let key_owned = key.to_owned();
        let now_ms = self.inner.session.clock().now_ms();
        let result = self
            .inner
            .session
            .commit(CommitOptions::default(), async move |tx| {
                let _prefetched = tx.task(task_id).await?;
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
        let env = TaskEnvelopeData::from_record(&record)?;
        if let TaskEnvelopeState::Terminal { outcome } = env.state {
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
                    for write in publication.writes {
                        if let StorageWrite::Task { value } = write
                            && value.id == task_id
                            && value.status == TaskStatus::Terminal
                        {
                            let env = TaskEnvelopeData::from_record(&value)?;
                            if let TaskEnvelopeState::Terminal { outcome } = env.state {
                                return Ok(outcome);
                            }
                        }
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
            guard.mirror.clear();
        }
        self.inner.session.close().await
    }
}

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<TaskScheduler>();
};
