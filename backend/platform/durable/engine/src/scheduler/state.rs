use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, MutexGuard};

use pcode_backend_core::WatchCancelHandle;
use pcode_durable_core::{
    ActiveTaskGraph, SessionError, StorageError, StorageWrite, TaskId, TaskStatus, Wake,
};
use tokio::sync::Notify;
use tokio::task::JoinHandle;

use crate::events::{DurableEvent, emit_durable_event};
use crate::{CommitPublication, Session, TaskRegistry};

use super::SchedulerOptions;
use super::reconcile::{HandlerCheck, check_handler_for_task};
use super::wake::WakeNotifier;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SchedulerLifecycle {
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

pub(super) struct SchedulerState {
    pub(super) lifecycle: SchedulerLifecycle,
    pub(super) active_steps: usize,
    pub(super) driver_handle: Option<JoinHandle<()>>,
    in_flight: BTreeMap<TaskId, InFlightInvocation>,
    pub(super) open_watermark_task_id: Option<TaskId>,
    pub(super) abandon_candidates: BTreeSet<TaskId>,
    pub(super) graph: Option<ActiveTaskGraph>,
    pub(super) last_fatal_error: Option<SessionError>,
    failed_migrations: BTreeMap<TaskId, (u32, u64)>,
    outdated_reported: BTreeMap<TaskId, (u32, u64)>,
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

pub(super) struct StepGuard<'a> {
    pub(super) inner: &'a SchedulerInner,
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
    pub(super) fn new(session: Session, registry: TaskRegistry, options: SchedulerOptions) -> Self {
        Self {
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
                graph: None,
                last_fatal_error: None,
                failed_migrations: BTreeMap::new(),
                outdated_reported: BTreeMap::new(),
            }),
            driver_wake: Arc::new(Notify::new()),
            in_flight_notify: Arc::new(Notify::new()),
            wake_notifier: WakeNotifier::new(),
        }
    }

    pub(super) fn lock_state(&self) -> Result<MutexGuard<'_, SchedulerState>, SessionError> {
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

    pub(super) fn install_graph(&self, graph: ActiveTaskGraph) {
        if let Ok(mut guard) = self.state.lock() {
            guard.graph = Some(graph);
        }
    }

    pub(super) fn last_fatal_error(&self) -> Option<SessionError> {
        self.state
            .lock()
            .ok()
            .and_then(|guard| guard.last_fatal_error.clone())
    }

    pub(super) fn emit_event(&self, event: DurableEvent) {
        emit_durable_event(self.options.event_sink.as_ref(), event);
    }

    pub(super) fn is_migration_failed(
        &self,
        task_id: TaskId,
        task_version: u32,
        def_gen: u64,
    ) -> bool {
        self.state.lock().is_ok_and(|guard| {
            guard.failed_migrations.get(&task_id) == Some(&(task_version, def_gen))
        })
    }

    pub(super) fn record_migration_failure(
        &self,
        task_id: TaskId,
        task_version: u32,
        def_gen: u64,
    ) -> bool {
        let Ok(mut guard) = self.state.lock() else {
            return false;
        };
        let entry = (task_version, def_gen);
        if guard.failed_migrations.get(&task_id) == Some(&entry) {
            return false;
        }
        guard.failed_migrations.insert(task_id, entry);
        true
    }

    pub(super) fn record_task_outdated(
        &self,
        task_id: TaskId,
        task_version: u32,
        def_gen: u64,
    ) -> bool {
        let Ok(mut guard) = self.state.lock() else {
            return false;
        };
        let entry = (task_version, def_gen);
        if guard.outdated_reported.get(&task_id) == Some(&entry) {
            return false;
        }
        guard.outdated_reported.insert(task_id, entry);
        true
    }

    pub(super) fn apply_publication_to_graph(&self, publication: &CommitPublication) {
        let abort_marked = {
            let Ok(mut guard) = self.state.lock() else {
                return;
            };
            let mut marked = Vec::new();
            for write in &publication.writes {
                match write {
                    StorageWrite::Conversation { value } => {
                        if let Some(graph) = guard.graph.as_mut() {
                            graph.upsert_conversation(value.clone());
                        }
                    }
                    StorageWrite::Task { value } => {
                        if value.status() == TaskStatus::Terminal {
                            let _removed = guard.failed_migrations.remove(&value.id);
                            let _removed_out = guard.outdated_reported.remove(&value.id);
                        }
                        if let Some(graph) = guard.graph.as_mut() {
                            if value.abort_requested {
                                marked.push(value.id);
                            }
                            graph.upsert_task(value.clone());
                        }
                    }
                    StorageWrite::Entry { .. }
                    | StorageWrite::Submission { .. }
                    | StorageWrite::DocumentCreate { .. }
                    | StorageWrite::DocumentCopy { .. }
                    | StorageWrite::DocumentChange { .. }
                    | StorageWrite::DocumentRetire { .. } => {}
                }
            }
            marked
        };
        if !abort_marked.is_empty() {
            self.cancel_in_flight_normal(&abort_marked);
        }
    }

    pub(super) fn snapshot_graph_for_pass(&self) -> (ActiveTaskGraph, BTreeSet<TaskId>) {
        let Ok(guard) = self.state.lock() else {
            return (ActiveTaskGraph::default(), BTreeSet::new());
        };
        (
            guard.graph.clone().unwrap_or_default(),
            guard.in_flight.keys().copied().collect(),
        )
    }

    pub(super) fn finish_driver(&self, fatal_error: Option<SessionError>) {
        if let Ok(mut guard) = self.state.lock() {
            guard.in_flight.clear();
            guard.graph = None;
            if guard.lifecycle == SchedulerLifecycle::Running {
                guard.lifecycle = SchedulerLifecycle::Paused;
            }
            if let Some(ref err) = fatal_error {
                guard.last_fatal_error = Some(err.clone());
            }
        }
        self.in_flight_notify.notify_waiters();
        if let Some(err) = fatal_error
            && let Some(cb) = &self.options.on_fatal_error
        {
            cb(err);
        }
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

    fn compute_blocked_set(&self, graph: &ActiveTaskGraph) -> BTreeSet<TaskId> {
        let mut blocked = BTreeSet::new();
        for task in graph.active_tasks() {
            if matches!(task.status(), TaskStatus::Completing | TaskStatus::Terminal) {
                continue;
            }
            match check_handler_for_task(&self.registry, &task) {
                HandlerCheck::Ready { .. } => {}
                HandlerCheck::Blocked { .. } => {
                    blocked.insert(task.id);
                }
                HandlerCheck::NeedsMigration {
                    def_gen,
                    from_version,
                    ..
                } => {
                    if self.is_migration_failed(task.id, from_version, def_gen) {
                        blocked.insert(task.id);
                    }
                }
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
        let (graph_snapshot, abandon_pending, has_in_flight) = {
            let guard = self.lock_state()?;
            (
                guard.graph.clone(),
                !guard.abandon_candidates.is_empty(),
                !guard.in_flight.is_empty(),
            )
        };
        let graph = match graph_snapshot {
            Some(g) => g,
            None => self.session.snapshot_active_graph().await?,
        };
        let blocked = self.compute_blocked_set(&graph);
        let now_ms = self.session.clock().now_ms();
        let reconcile_pending = abandon_pending || has_in_flight || graph.needs_reconcile();
        Ok(graph.compute_wake(&blocked, now_ms, reconcile_pending))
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

    pub(super) async fn wait_for_active_steps_and_in_flight(&self) {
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
