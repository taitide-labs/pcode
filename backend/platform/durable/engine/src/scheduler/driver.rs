use std::collections::{BTreeMap, BTreeSet};
use std::future::pending;
use std::sync::Arc;

use pcode_backend_core::WatchCancelHandle;
use pcode_durable_core::{
    ConversationId, ConversationRecord, SessionError, SleepWakeup, StorageWrite, TaskEnvelopeData,
    TaskEnvelopeState, TaskId, TaskOutcome, TaskRecord, TaskStatus, Wake, WakeReason,
    evaluate_sleep_wakeup, evaluate_wait_wakeup, has_live_ordinary_owned_work,
};
use tokio::task::JoinSet;

use crate::{CommitObservation, CommitOptions, CommitPublication, Session};

use super::SchedulerInner;
use super::invoke::{
    ReservedAbort, ReservedInvocation, ReservedNormal, apply_sleep_wakeup_memos,
    execute_reserved_abort, execute_reserved_normal, restart_limit_outcome,
};
use super::reconcile::{
    ResolvedHandler, mark_abandon_on_restart_tasks, needs_graph_reconcile, reconcile_graph,
    resolve_handler_for_task, write_scheduler_outcome,
};

#[derive(Debug, Default)]
pub(super) struct LiveMirror {
    pub(super) active: bool,
    pub(super) tasks: BTreeMap<TaskId, TaskRecord>,
    pub(super) conversations: BTreeMap<ConversationId, ConversationRecord>,
}

impl LiveMirror {
    pub(super) fn reset(&mut self, tasks: Vec<TaskRecord>, conversations: Vec<ConversationRecord>) {
        self.tasks.clear();
        for task in tasks {
            self.tasks.insert(task.id, task);
        }
        self.conversations.clear();
        for conv in conversations {
            self.conversations.insert(conv.id, conv);
        }
        self.active = true;
    }

    pub(super) fn clear(&mut self) {
        self.active = false;
        self.tasks.clear();
        self.conversations.clear();
    }

    pub(super) fn apply_publication(&mut self, publication: CommitPublication) -> Vec<TaskId> {
        let mut abort_marked = Vec::new();
        for write in publication.writes {
            match write {
                StorageWrite::Conversation { value } => {
                    self.conversations.insert(value.id, value);
                }
                StorageWrite::Task { value } => {
                    if value.abort_requested {
                        abort_marked.push(value.id);
                    }
                    self.tasks.insert(value.id, value);
                }
                StorageWrite::Entry { .. }
                | StorageWrite::Submission { .. }
                | StorageWrite::DocumentCreate { .. }
                | StorageWrite::DocumentCopy { .. }
                | StorageWrite::DocumentChange { .. }
                | StorageWrite::DocumentRetire { .. } => {}
            }
        }
        abort_marked
    }
}

enum PlannedCandidate {
    Abort {
        task_id: TaskId,
    },
    Normal {
        task_id: TaskId,
        wake_override: Option<WakeReason>,
        sleep_wakeup: Option<SleepWakeup>,
    },
}

fn plan_ready_candidates(
    tasks: &[TaskRecord],
    convs: &[ConversationRecord],
    in_flight: &BTreeSet<TaskId>,
    now_ms: u64,
) -> Vec<PlannedCandidate> {
    let mut candidates = Vec::new();
    for task in tasks {
        if in_flight.contains(&task.id)
            || matches!(task.status, TaskStatus::Completing | TaskStatus::Terminal)
        {
            continue;
        }
        if task.abort_requested {
            if !has_live_ordinary_owned_work(task.id, tasks, convs) {
                candidates.push(PlannedCandidate::Abort { task_id: task.id });
            }
            continue;
        }
        if task.status == TaskStatus::Running {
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
        candidates.push(PlannedCandidate::Normal {
            task_id: task.id,
            wake_override,
            sleep_wakeup,
        });
    }
    candidates
}

fn reserve_abort_candidate(
    w: &mut crate::WriteTx<'_>,
    inner: &SchedulerInner,
    task_id: TaskId,
    now_ms: u64,
) -> Result<Option<ReservedInvocation>, SessionError> {
    let Some(mut rec) = w.candidate_task(task_id)? else {
        return Ok(None);
    };
    if !rec.abort_requested || matches!(rec.status, TaskStatus::Completing | TaskStatus::Terminal) {
        return Ok(None);
    }
    let all_tasks = w.collect_candidate_tasks()?;
    let all_convs = w.collect_candidate_conversations()?;
    if has_live_ordinary_owned_work(task_id, &all_tasks, &all_convs) {
        return Ok(None);
    }
    if inner
        .options
        .restart_limit
        .is_some_and(|limit| rec.restarts >= limit)
    {
        write_scheduler_outcome(
            w,
            rec,
            restart_limit_outcome(),
            now_ms,
            inner.options.on_terminal_cleanup.as_ref(),
        )?;
        return Ok(None);
    }
    let (handler, migrated) = match resolve_handler_for_task(&inner.registry, &rec) {
        ResolvedHandler::Ready {
            handler, migrated, ..
        } => (handler, migrated),
        ResolvedHandler::Blocked(reason) => {
            let env = TaskEnvelopeData::from_record(&rec)?;
            if env.abort_reason.is_none() {
                write_scheduler_outcome(
                    w,
                    rec,
                    TaskOutcome::Orphaned {
                        reason: reason.as_str().to_owned(),
                    },
                    now_ms,
                    inner.options.on_terminal_cleanup.as_ref(),
                )?;
            }
            return Ok(None);
        }
    };
    let mut env = TaskEnvelopeData::from_record(&rec)?;
    let mut checkpoint = env
        .state
        .checkpoint()
        .cloned()
        .unwrap_or(serde_json::Value::Null);
    if let Some((new_ver, new_input, new_cp)) = migrated {
        rec.version = new_ver;
        rec.input = new_input;
        checkpoint = new_cp;
    }
    env.state = TaskEnvelopeState::Running {
        checkpoint: checkpoint.clone(),
        wake: None,
    };
    if rec.started_at.is_none() {
        rec.started_at = Some(now_ms);
    }
    env.write_into(&mut rec)?;
    w.upsert_task(rec.clone())?;
    Ok(Some(ReservedInvocation::Abort(ReservedAbort {
        record: rec,
        checkpoint,
        handler,
    })))
}

fn reserve_normal_candidate(
    w: &mut crate::WriteTx<'_>,
    inner: &SchedulerInner,
    task_id: TaskId,
    wake_override: Option<WakeReason>,
    sleep_wakeup: Option<&SleepWakeup>,
    now_ms: u64,
) -> Result<Option<ReservedInvocation>, SessionError> {
    let Some(mut rec) = w.candidate_task(task_id)? else {
        return Ok(None);
    };
    if rec.abort_requested
        || matches!(
            rec.status,
            TaskStatus::Running | TaskStatus::Completing | TaskStatus::Terminal
        )
    {
        return Ok(None);
    }
    if inner.options.enforces_restart_limit(&rec.kind)
        && inner
            .options
            .restart_limit
            .is_some_and(|limit| rec.restarts >= limit)
    {
        write_scheduler_outcome(
            w,
            rec,
            restart_limit_outcome(),
            now_ms,
            inner.options.on_terminal_cleanup.as_ref(),
        )?;
        return Ok(None);
    }
    let (start_gen, handler, migrated) = match resolve_handler_for_task(&inner.registry, &rec) {
        ResolvedHandler::Ready {
            def_gen,
            handler,
            migrated,
        } => (def_gen, handler, migrated),
        ResolvedHandler::Blocked(_) => return Ok(None),
    };
    let mut env = TaskEnvelopeData::from_record(&rec)?;
    let mut checkpoint = env
        .state
        .checkpoint()
        .cloned()
        .unwrap_or(serde_json::Value::Null);
    if let Some((new_ver, new_input, new_cp)) = migrated {
        rec.version = new_ver;
        rec.input = new_input;
        checkpoint = new_cp;
    }
    apply_sleep_wakeup_memos(&mut env, sleep_wakeup)?;
    env.state = TaskEnvelopeState::Running {
        checkpoint,
        wake: wake_override,
    };
    if rec.started_at.is_none() {
        rec.started_at = Some(now_ms);
    }
    env.write_into(&mut rec)?;
    w.upsert_task(rec.clone())?;
    Ok(Some(ReservedInvocation::Normal(ReservedNormal {
        record: rec,
        state: env.state,
        start_gen,
        handler,
    })))
}

async fn batch_reserve(
    inner: &Arc<SchedulerInner>,
    candidates: Vec<PlannedCandidate>,
) -> Result<Vec<ReservedInvocation>, SessionError> {
    if candidates.is_empty() {
        return Ok(Vec::new());
    }
    let now_ms = inner.session.clock().now_ms();
    let inner_ref = Arc::clone(inner);
    inner
        .session
        .commit(CommitOptions::default(), async move |tx| {
            if !inner_ref.is_running() {
                return Ok(tx.read_only(Vec::new()));
            }
            tx.write(move |w| {
                let mut reserved = Vec::new();
                for candidate in candidates {
                    let task_id = match &candidate {
                        PlannedCandidate::Abort { task_id }
                        | PlannedCandidate::Normal { task_id, .. } => *task_id,
                    };
                    if inner_ref.is_in_flight(task_id) {
                        continue;
                    }
                    let maybe_res = match candidate {
                        PlannedCandidate::Abort { task_id } => {
                            reserve_abort_candidate(w, &inner_ref, task_id, now_ms)?
                        }
                        PlannedCandidate::Normal {
                            task_id,
                            wake_override,
                            sleep_wakeup,
                        } => reserve_normal_candidate(
                            w,
                            &inner_ref,
                            task_id,
                            wake_override,
                            sleep_wakeup.as_ref(),
                            now_ms,
                        )?,
                    };
                    if let Some(inv) = maybe_res {
                        reserved.push(inv);
                    }
                }
                Ok(reserved)
            })
        })
        .await
}

fn drain_commits_into_mirror(inner: &SchedulerInner, commits: &mut CommitObservation) -> bool {
    loop {
        match commits.try_next_commit() {
            Some(Ok(publication)) => {
                inner.apply_publication_to_mirror(publication);
            }
            Some(Err(_end)) => return false,
            None => return true,
        }
    }
}

struct InFlightGuard {
    inner: Arc<SchedulerInner>,
    task_id: TaskId,
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        self.inner.remove_in_flight(self.task_id);
    }
}

fn spawn_reserved_batch(
    inner: &Arc<SchedulerInner>,
    reserved_batch: Vec<ReservedInvocation>,
    join_set: &mut JoinSet<TaskId>,
) {
    for reserved in reserved_batch {
        let task_id = reserved.task_id();
        let abort_mode = reserved.is_abort_mode();
        let (cancel_handle, _) = WatchCancelHandle::pair();
        if !inner.register_in_flight(task_id, cancel_handle.clone(), abort_mode) {
            cancel_handle.cancel();
            continue;
        }
        let task_inner = Arc::clone(inner);
        let guard = InFlightGuard {
            inner: Arc::clone(inner),
            task_id,
        };
        join_set.spawn(async move {
            let _guard = guard;
            let _res = match reserved {
                ReservedInvocation::Abort(abort) => {
                    execute_reserved_abort(&task_inner, abort, cancel_handle).await
                }
                ReservedInvocation::Normal(normal) => {
                    execute_reserved_normal(&task_inner, normal, cancel_handle).await
                }
            };
            task_id
        });
    }
}

async fn wait_for_deadline(session: &Session, deadline_ms: Option<u64>) {
    match deadline_ms {
        Some(at) => session.clock().sleep_until(at).await,
        None => pending::<()>().await,
    }
}

async fn run_driver_pass(
    inner: &Arc<SchedulerInner>,
    commits: &mut CommitObservation,
    join_set: &mut JoinSet<TaskId>,
) -> Result<Option<Wake>, ()> {
    if !drain_commits_into_mirror(inner, commits) || !inner.is_running() {
        return Err(());
    }

    if let Some((candidates, watermark)) = inner.take_abandon_candidates() {
        let Ok((changed, marked)) = mark_abandon_on_restart_tasks(
            &inner.session,
            candidates,
            watermark,
            inner.options.is_abandon_exempt.clone(),
        )
        .await
        else {
            return Err(());
        };
        if !marked.is_empty() {
            inner.cancel_in_flight_normal(&marked);
        }
        if changed {
            return Ok(None);
        }
    }

    let (tasks, convs, in_flight) = inner.snapshot_mirror_for_pass();
    if needs_graph_reconcile(&tasks, &convs) {
        let Ok((changed, newly_marked)) =
            reconcile_graph(&inner.session, inner.options.on_terminal_cleanup.clone()).await
        else {
            return Err(());
        };
        if !newly_marked.is_empty() {
            inner.cancel_in_flight_normal(&newly_marked);
        }
        if changed {
            return Ok(None);
        }
    }

    let now_ms = inner.session.clock().now_ms();
    let planned = plan_ready_candidates(&tasks, &convs, &in_flight, now_ms);
    if !planned.is_empty() {
        let Ok(reserved_batch) = batch_reserve(inner, planned).await else {
            return Err(());
        };
        if !reserved_batch.is_empty() {
            spawn_reserved_batch(inner, reserved_batch, join_set);
            return Ok(None);
        }
    }

    let Ok(wake) = inner.emit_wake_update().await else {
        return Err(());
    };
    Ok(Some(wake))
}

pub(super) async fn run_driver(inner: Arc<SchedulerInner>) {
    let Ok((tasks, convs, mut commits)) = inner.session.snapshot_tasks_and_observe().await else {
        return;
    };
    inner.install_mirror(tasks, convs);

    let mut join_set: JoinSet<TaskId> = JoinSet::new();
    let registry_notify = inner.registry.change_notify();

    loop {
        let wake = match run_driver_pass(&inner, &mut commits, &mut join_set).await {
            Ok(Some(wake)) => wake,
            Ok(None) => continue,
            Err(()) => break,
        };

        let sleep_deadline = if inner.options.on_wake.is_none() && !wake.active {
            wake.at
        } else {
            None
        };

        let driver_notified = inner.driver_wake.notified();
        tokio::pin!(driver_notified);
        driver_notified.as_mut().enable();

        let reg_notified = registry_notify.notified();
        tokio::pin!(reg_notified);
        reg_notified.as_mut().enable();

        if !inner.is_running() {
            break;
        }

        tokio::select! {
            Some(join_res) = join_set.join_next(), if !join_set.is_empty() => {
                if let Ok(task_id) = join_res {
                    inner.remove_in_flight(task_id);
                }
            }
            commit_res = commits.next_commit() => {
                match commit_res {
                    Ok(publication) => {
                        inner.apply_publication_to_mirror(publication);
                    }
                    Err(_end) => break,
                }
            }
            () = driver_notified => {}
            () = reg_notified => {}
            () = wait_for_deadline(&inner.session, sleep_deadline) => {}
        }
    }

    inner.cancel_all_in_flight();
    while let Some(join_res) = join_set.join_next().await {
        if let Ok(task_id) = join_res {
            inner.remove_in_flight(task_id);
        }
    }
    inner.clear_driver_state();
}
