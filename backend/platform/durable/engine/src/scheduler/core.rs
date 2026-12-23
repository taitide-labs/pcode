use std::collections::BTreeSet;
use std::future::pending;
use std::sync::Arc;

use pcode_backend_core::WatchCancelHandle;
use pcode_delta::JsonValue;
use pcode_durable_core::{
    ActiveTaskGraph, SessionError, SignalMemoEntry, SleepWakeup, TaskEnvelopeData,
    TaskEnvelopeState, TaskId, TaskOutcome, TaskOutcomeError, TaskRecord, TaskStatus, Wake,
    WakeReason, evaluate_sleep_wakeup,
};
use serde_json::json;
use tokio::task::{Id as TokioTaskId, JoinError, JoinSet};

use crate::{
    CommitObservation, CommitOptions, Session, TaskHandler, TaskRuntime, TerminalCleanupFn,
};

use super::SchedulerInner;
use super::reconcile::{
    ResolvedHandler, mark_abandon_on_restart_tasks, reconcile_graph, resolve_handler_for_task,
    write_scheduler_outcome,
};

pub(super) struct ReservedNormal {
    pub(super) record: TaskRecord,
    pub(super) state: TaskEnvelopeState,
    pub(super) start_gen: u64,
    pub(super) handler: Arc<dyn TaskHandler>,
}

pub(super) struct ReservedAbort {
    pub(super) record: TaskRecord,
    pub(super) checkpoint: JsonValue,
    pub(super) handler: Arc<dyn TaskHandler>,
}

pub(super) enum ReservedInvocation {
    Normal(ReservedNormal),
    Abort(ReservedAbort),
}

impl ReservedInvocation {
    pub(super) const fn task_id(&self) -> TaskId {
        match self {
            Self::Normal(n) => n.record.id,
            Self::Abort(a) => a.record.id,
        }
    }

    pub(super) const fn is_abort_mode(&self) -> bool {
        matches!(self, Self::Abort(_))
    }
}

pub(super) enum StepBatch {
    ProgressedOnly,
    Reserved(Vec<ReservedInvocation>),
    Idle,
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

struct InFlightGuard {
    inner: Arc<SchedulerInner>,
    task_id: TaskId,
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        self.inner.remove_in_flight(self.task_id);
    }
}

fn restart_limit_outcome() -> TaskOutcome {
    TaskOutcome::Faulted {
        error: TaskOutcomeError {
            message: "task reached consecutive restart limit without durable progress".to_owned(),
            detail: Some(json!({"reason": "restart_limit"})),
        },
    }
}

fn faulted_outcome(message: impl Into<String>) -> TaskOutcome {
    TaskOutcome::Faulted {
        error: TaskOutcomeError {
            message: message.into(),
            detail: None,
        },
    }
}

fn extract_panic_message(join_err: JoinError) -> String {
    if !join_err.is_panic() {
        return format!("task execution cancelled: {join_err}");
    }
    let payload = join_err.into_panic();
    if let Some(msg) = payload.downcast_ref::<&str>() {
        (*msg).to_owned()
    } else if let Some(msg) = payload.downcast_ref::<String>() {
        msg.clone()
    } else {
        "task handler panicked".to_owned()
    }
}

fn apply_sleep_wakeup_memos(
    env: &mut TaskEnvelopeData,
    sleep_wakeup: Option<&SleepWakeup>,
) -> Result<(), SessionError> {
    let Some(sw) = sleep_wakeup else {
        return Ok(());
    };
    if let Some(ref sig) = sw.consume_key
        && let Some(SignalMemoEntry::Value { version, value, .. }) =
            env.get_signal_memo(sig.signal(), sig.key())?
    {
        env.set_signal_memo(
            sig.signal(),
            sig.key(),
            &SignalMemoEntry::Value {
                version,
                value,
                consumed: true,
            },
        )?;
    }
    for exp in &sw.expire_keys {
        env.set_signal_memo(exp.signal(), exp.key(), &SignalMemoEntry::Expired)?;
    }
    Ok(())
}

async fn commit_scheduler_outcome(
    session: &Session,
    task_id: TaskId,
    outcome: TaskOutcome,
    on_cleanup: Option<TerminalCleanupFn>,
) -> Result<Option<TaskRecord>, SessionError> {
    let now_ms = session.clock().now_ms();
    session
        .commit(CommitOptions::default(), move |tx| {
            let Some(record) = tx.task(task_id)? else {
                return Ok(tx.read_only(None));
            };
            if matches!(record.status, TaskStatus::Completing | TaskStatus::Terminal) {
                return Ok(tx.read_only(None));
            }
            tx.write(move |w| {
                let settled =
                    write_scheduler_outcome(w, record, outcome, now_ms, on_cleanup.as_ref())?;
                Ok(Some(settled))
            })
        })
        .await
}

async fn reset_running_to_pending(session: &Session, task_id: TaskId) -> Result<(), SessionError> {
    session
        .commit(CommitOptions::default(), move |tx| {
            let Some(mut rec) = tx.task(task_id)? else {
                return Ok(tx.read_only(()));
            };
            let mut env = TaskEnvelopeData::from_record(&rec)?;
            if let TaskEnvelopeState::Running { checkpoint, wake } = env.state {
                env.state = TaskEnvelopeState::Pending { checkpoint, wake };
                tx.write(move |w| {
                    env.write_into(&mut rec)?;
                    w.upsert_task(rec)
                })
            } else {
                Ok(tx.read_only(()))
            }
        })
        .await
}

fn is_abort_candidate_runnable(inner: &SchedulerInner, task: &TaskRecord) -> bool {
    if inner
        .options
        .restart_limit
        .is_some_and(|limit| task.restarts >= limit)
    {
        return true;
    }
    match resolve_handler_for_task(&inner.registry, task) {
        ResolvedHandler::Ready { .. } => true,
        ResolvedHandler::Blocked(_) => {
            TaskEnvelopeData::from_record(task).is_ok_and(|env| env.abort_reason.is_none())
        }
    }
}

fn is_normal_candidate_runnable(inner: &SchedulerInner, task: &TaskRecord) -> bool {
    if inner.options.enforces_restart_limit(&task.kind)
        && inner
            .options
            .restart_limit
            .is_some_and(|limit| task.restarts >= limit)
    {
        return true;
    }
    matches!(
        resolve_handler_for_task(&inner.registry, task),
        ResolvedHandler::Ready { .. }
    )
}

fn plan_ready_candidates(
    inner: &SchedulerInner,
    graph: &ActiveTaskGraph,
    in_flight: &BTreeSet<TaskId>,
    now_ms: u64,
    limit: usize,
) -> Vec<PlannedCandidate> {
    if limit == 0 {
        return Vec::new();
    }
    let active_tasks = graph.active_tasks();
    let mut candidates = Vec::new();

    for task in &active_tasks {
        if candidates.len() >= limit {
            return candidates;
        }
        if in_flight.contains(&task.id)
            || matches!(task.status, TaskStatus::Completing | TaskStatus::Terminal)
            || !task.abort_requested
        {
            continue;
        }
        if !graph.has_live_ordinary_owned_work(task.id) && is_abort_candidate_runnable(inner, task)
        {
            candidates.push(PlannedCandidate::Abort { task_id: task.id });
        }
    }

    for task in &active_tasks {
        if candidates.len() >= limit {
            return candidates;
        }
        if in_flight.contains(&task.id)
            || task.abort_requested
            || matches!(
                task.status,
                TaskStatus::Running | TaskStatus::Completing | TaskStatus::Terminal
            )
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
                let Some(wr) = graph.evaluate_wait_wakeup(on, *policy) else {
                    continue;
                };
                (Some(wr), None)
            }
            TaskEnvelopeState::Running { .. }
            | TaskEnvelopeState::Completing { .. }
            | TaskEnvelopeState::Terminal { .. } => continue,
        };
        if is_normal_candidate_runnable(inner, task) {
            candidates.push(PlannedCandidate::Normal {
                task_id: task.id,
                wake_override,
                sleep_wakeup,
            });
        }
    }
    candidates
}

enum ReserveResult {
    Reserved(Box<ReservedInvocation>),
    SettledDirectly,
    Skipped,
}

fn reserve_abort_candidate(
    w: &mut crate::WriteTx<'_>,
    inner: &SchedulerInner,
    task_id: TaskId,
    now_ms: u64,
) -> Result<ReserveResult, SessionError> {
    let Some(mut rec) = w.candidate_task(task_id)? else {
        return Ok(ReserveResult::Skipped);
    };
    if !rec.abort_requested || matches!(rec.status, TaskStatus::Completing | TaskStatus::Terminal) {
        return Ok(ReserveResult::Skipped);
    }
    let graph = ActiveTaskGraph::from_records(
        w.collect_candidate_tasks()?,
        w.collect_candidate_conversations()?,
    );
    if graph.has_live_ordinary_owned_work(task_id) {
        return Ok(ReserveResult::Skipped);
    }
    if inner
        .options
        .restart_limit
        .is_some_and(|limit| rec.restarts >= limit)
    {
        let _settled = write_scheduler_outcome(
            w,
            rec,
            restart_limit_outcome(),
            now_ms,
            inner.options.on_terminal_cleanup.as_ref(),
        )?;
        return Ok(ReserveResult::SettledDirectly);
    }
    let (handler, migrated) = match resolve_handler_for_task(&inner.registry, &rec) {
        ResolvedHandler::Ready {
            handler, migrated, ..
        } => (handler, migrated),
        ResolvedHandler::Blocked(reason) => {
            let env = TaskEnvelopeData::from_record(&rec)?;
            if env.abort_reason.is_none() {
                let _settled = write_scheduler_outcome(
                    w,
                    rec,
                    TaskOutcome::Orphaned {
                        reason: reason.as_str().to_owned(),
                    },
                    now_ms,
                    inner.options.on_terminal_cleanup.as_ref(),
                )?;
                return Ok(ReserveResult::SettledDirectly);
            }
            return Ok(ReserveResult::Skipped);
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
    Ok(ReserveResult::Reserved(Box::new(
        ReservedInvocation::Abort(ReservedAbort {
            record: rec,
            checkpoint,
            handler,
        }),
    )))
}

fn reserve_normal_candidate(
    w: &mut crate::WriteTx<'_>,
    inner: &SchedulerInner,
    task_id: TaskId,
    wake_override: Option<WakeReason>,
    sleep_wakeup: Option<&SleepWakeup>,
    now_ms: u64,
) -> Result<ReserveResult, SessionError> {
    let Some(mut rec) = w.candidate_task(task_id)? else {
        return Ok(ReserveResult::Skipped);
    };
    if rec.abort_requested
        || matches!(
            rec.status,
            TaskStatus::Running | TaskStatus::Completing | TaskStatus::Terminal
        )
    {
        return Ok(ReserveResult::Skipped);
    }
    if inner.options.enforces_restart_limit(&rec.kind)
        && inner
            .options
            .restart_limit
            .is_some_and(|limit| rec.restarts >= limit)
    {
        let _settled = write_scheduler_outcome(
            w,
            rec,
            restart_limit_outcome(),
            now_ms,
            inner.options.on_terminal_cleanup.as_ref(),
        )?;
        return Ok(ReserveResult::SettledDirectly);
    }
    let (start_gen, handler, migrated) = match resolve_handler_for_task(&inner.registry, &rec) {
        ResolvedHandler::Ready {
            def_gen,
            handler,
            migrated,
        } => (def_gen, handler, migrated),
        ResolvedHandler::Blocked(_) => return Ok(ReserveResult::Skipped),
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
    Ok(ReserveResult::Reserved(Box::new(
        ReservedInvocation::Normal(ReservedNormal {
            record: rec,
            state: env.state,
            start_gen,
            handler,
        }),
    )))
}

async fn batch_reserve(
    inner: &Arc<SchedulerInner>,
    candidates: Vec<PlannedCandidate>,
    require_running_mode: bool,
) -> Result<(Vec<ReservedInvocation>, bool), SessionError> {
    if candidates.is_empty() {
        return Ok((Vec::new(), false));
    }
    let now_ms = inner.session.clock().now_ms();
    let inner_ref = Arc::clone(inner);
    inner
        .session
        .commit(CommitOptions::default(), move |tx| {
            if require_running_mode && !inner_ref.is_running() {
                return Ok(tx.read_only((Vec::new(), false)));
            }
            if !require_running_mode && inner_ref.is_closing() {
                return Ok(tx.read_only((Vec::new(), false)));
            }
            tx.write(move |w| {
                let mut reserved = Vec::new();
                let mut settled_any = false;
                for candidate in candidates {
                    let task_id = match &candidate {
                        PlannedCandidate::Abort { task_id }
                        | PlannedCandidate::Normal { task_id, .. } => *task_id,
                    };
                    if inner_ref.is_in_flight(task_id) {
                        continue;
                    }
                    let res = match candidate {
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
                    match res {
                        ReserveResult::Reserved(inv) => reserved.push(*inv),
                        ReserveResult::SettledDirectly => settled_any = true,
                        ReserveResult::Skipped => {}
                    }
                }
                Ok((reserved, settled_any))
            })
        })
        .await
}

pub(super) async fn step_up_to(
    inner: &Arc<SchedulerInner>,
    graph: &ActiveTaskGraph,
    in_flight: &BTreeSet<TaskId>,
    limit: usize,
    require_running_mode: bool,
) -> Result<StepBatch, SessionError> {
    if let Some((candidates, watermark)) = inner.take_abandon_candidates() {
        let (changed, marked) = mark_abandon_on_restart_tasks(
            &inner.session,
            candidates,
            watermark,
            inner.options.is_abandon_exempt.clone(),
        )
        .await?;
        if !marked.is_empty() {
            inner.cancel_in_flight_normal(&marked);
        }
        if changed {
            return Ok(StepBatch::ProgressedOnly);
        }
    }

    if graph.needs_reconcile() {
        let (changed, newly_marked) =
            reconcile_graph(&inner.session, inner.options.on_terminal_cleanup.clone()).await?;
        if !newly_marked.is_empty() {
            inner.cancel_in_flight_normal(&newly_marked);
        }
        if changed {
            return Ok(StepBatch::ProgressedOnly);
        }
    }

    let now_ms = inner.session.clock().now_ms();
    let planned = plan_ready_candidates(inner, graph, in_flight, now_ms, limit);
    if planned.is_empty() {
        return Ok(StepBatch::Idle);
    }
    let (reserved, settled_any) = batch_reserve(inner, planned, require_running_mode).await?;
    if !reserved.is_empty() {
        return Ok(StepBatch::Reserved(reserved));
    }
    if settled_any {
        return Ok(StepBatch::ProgressedOnly);
    }
    Ok(StepBatch::Idle)
}

async fn execute_reserved_abort(
    inner: &SchedulerInner,
    reserved: ReservedAbort,
    cancel_handle: WatchCancelHandle,
) -> Result<(), SessionError> {
    let task_id = reserved.record.id;
    let runtime = TaskRuntime::new(
        inner.session.clone(),
        reserved.record.id,
        reserved.record.conversation_id,
        true,
        cancel_handle,
        inner.options.on_terminal_cleanup.clone(),
    );
    let abort_res = reserved
        .handler
        .run_abort(&reserved.record, &reserved.checkpoint, &runtime)
        .await;
    runtime.mark_ended();

    if inner.session.is_failed() || inner.is_closing() {
        return Ok(());
    }
    let after = match inner.session.get_active_task_published(task_id) {
        Ok(Some(rec)) => rec,
        Ok(None) | Err(SessionError::SessionClosed | SessionError::SessionFailed) => return Ok(()),
        Err(err) => return Err(err),
    };
    if matches!(after.status, TaskStatus::Completing | TaskStatus::Terminal) || inner.is_closing() {
        return Ok(());
    }
    let outcome = match abort_res {
        Err(err) => faulted_outcome(format!("abort handler failed: {err}")),
        Ok(()) => faulted_outcome("abort handler returned without committing a terminal outcome"),
    };
    let _settled = commit_scheduler_outcome(
        &inner.session,
        task_id,
        outcome,
        inner.options.on_terminal_cleanup.clone(),
    )
    .await?;
    Ok(())
}

async fn execute_reserved_normal(
    inner: &SchedulerInner,
    reserved: ReservedNormal,
    cancel_handle: WatchCancelHandle,
) -> Result<(), SessionError> {
    let task_id = reserved.record.id;
    let runtime = TaskRuntime::new(
        inner.session.clone(),
        reserved.record.id,
        reserved.record.conversation_id,
        false,
        cancel_handle,
        inner.options.on_terminal_cleanup.clone(),
    );

    let mut current_rec = reserved.record;
    let mut current_state = reserved.state;

    while let TaskEnvelopeState::Running { checkpoint, wake } = current_state.clone() {
        let phase_res = reserved
            .handler
            .run_phase(&current_rec, &checkpoint, wake.as_ref(), &runtime)
            .await;

        if inner.session.is_failed() {
            break;
        }
        let after = match inner.session.get_active_task_published(task_id) {
            Ok(Some(rec)) => rec,
            Ok(None) | Err(SessionError::SessionClosed | SessionError::SessionFailed) => break,
            Err(err) => {
                runtime.mark_ended();
                return Err(err);
            }
        };
        let after_env = TaskEnvelopeData::from_record(&after)?;

        if matches!(
            after.status,
            TaskStatus::Waiting
                | TaskStatus::Sleeping
                | TaskStatus::Completing
                | TaskStatus::Terminal
        ) {
            break;
        }
        if inner.is_closing() {
            break;
        }
        if after.abort_requested {
            reset_running_to_pending(&inner.session, task_id).await?;
            break;
        }
        if let Err(err) = phase_res {
            runtime.mark_ended();
            let _settled = commit_scheduler_outcome(
                &inner.session,
                task_id,
                faulted_outcome(format!("task phase failed: {err}")),
                inner.options.on_terminal_cleanup.clone(),
            )
            .await?;
            return Ok(());
        }
        if after_env.state.eq_ignoring_wake(&current_state) {
            runtime.mark_ended();
            let _settled = commit_scheduler_outcome(
                &inner.session,
                task_id,
                faulted_outcome("task phase returned without durable progress"),
                inner.options.on_terminal_cleanup.clone(),
            )
            .await?;
            return Ok(());
        }
        if let ResolvedHandler::Ready { def_gen, .. } =
            resolve_handler_for_task(&inner.registry, &after)
            && def_gen != reserved.start_gen
        {
            reset_running_to_pending(&inner.session, task_id).await?;
            break;
        }
        current_rec = after;
        current_state = after_env.state;
    }

    runtime.mark_ended();
    Ok(())
}

fn take_joined_task_id(
    join_task_ids: &mut Vec<(TokioTaskId, TaskId)>,
    tokio_id: TokioTaskId,
) -> Option<TaskId> {
    let pos = join_task_ids.iter().position(|(id, _)| *id == tokio_id)?;
    Some(join_task_ids.swap_remove(pos).1)
}

async fn handle_join_completion(
    inner: &Arc<SchedulerInner>,
    join_task_ids: &mut Vec<(TokioTaskId, TaskId)>,
    join_res: Result<(TokioTaskId, TaskId), JoinError>,
) {
    match join_res {
        Ok((tokio_id, task_id)) => {
            let _ = take_joined_task_id(join_task_ids, tokio_id);
            inner.remove_in_flight(task_id);
        }
        Err(join_err) => {
            let tokio_id = join_err.id();
            let is_panic = join_err.is_panic();
            let Some(task_id) = take_joined_task_id(join_task_ids, tokio_id) else {
                return;
            };
            inner.remove_in_flight(task_id);
            if !is_panic || inner.session.is_failed() || inner.is_closing() {
                return;
            }
            let message = extract_panic_message(join_err);
            let outcome = faulted_outcome(format!("task handler panicked: {message}"));
            if let Ok(Some(settled)) = commit_scheduler_outcome(
                &inner.session,
                task_id,
                outcome.clone(),
                inner.options.on_terminal_cleanup.clone(),
            )
            .await
                && let Some(on_faulted) = &inner.options.on_task_faulted
            {
                on_faulted(&settled, &outcome);
            }
            inner.driver_wake.notify_one();
        }
    }
}

fn spawn_reserved_batch(
    inner: &Arc<SchedulerInner>,
    reserved_batch: Vec<ReservedInvocation>,
    join_set: &mut JoinSet<(TokioTaskId, TaskId)>,
    join_task_ids: &mut Vec<(TokioTaskId, TaskId)>,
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
        let handle = join_set.spawn(async move {
            let _guard = guard;
            let _res = match reserved {
                ReservedInvocation::Abort(abort) => {
                    execute_reserved_abort(&task_inner, abort, cancel_handle).await
                }
                ReservedInvocation::Normal(normal) => {
                    execute_reserved_normal(&task_inner, normal, cancel_handle).await
                }
            };
            let current_id = tokio::task::id();
            (current_id, task_id)
        });
        join_task_ids.push((handle.id(), task_id));
    }
}

pub(super) async fn execute_single_step_invocations(
    inner: &Arc<SchedulerInner>,
    reserved_batch: Vec<ReservedInvocation>,
) {
    let mut join_set: JoinSet<(TokioTaskId, TaskId)> = JoinSet::new();
    let mut join_task_ids: Vec<(TokioTaskId, TaskId)> = Vec::with_capacity(reserved_batch.len());
    spawn_reserved_batch(inner, reserved_batch, &mut join_set, &mut join_task_ids);
    while let Some(join_res) = join_set.join_next().await {
        handle_join_completion(inner, &mut join_task_ids, join_res).await;
    }
}

fn drain_commits_into_graph(inner: &SchedulerInner, commits: &mut CommitObservation) -> bool {
    loop {
        match commits.try_next_commit() {
            Some(Ok(publication)) => {
                inner.apply_publication_to_graph(publication);
            }
            Some(Err(_end)) => return false,
            None => return true,
        }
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
    join_set: &mut JoinSet<(TokioTaskId, TaskId)>,
    join_task_ids: &mut Vec<(TokioTaskId, TaskId)>,
) -> Result<Option<Wake>, ()> {
    if !drain_commits_into_graph(inner, commits) || !inner.is_running() {
        return Err(());
    }

    let (graph, in_flight) = inner.snapshot_graph_for_pass();
    let limit = inner
        .options
        .max_concurrency
        .max(1)
        .saturating_sub(join_set.len());
    match step_up_to(inner, &graph, &in_flight, limit, true).await {
        Ok(StepBatch::ProgressedOnly) => return Ok(None),
        Ok(StepBatch::Reserved(reserved_batch)) => {
            spawn_reserved_batch(inner, reserved_batch, join_set, join_task_ids);
            return Ok(None);
        }
        Ok(StepBatch::Idle) => {}
        Err(_) => return Err(()),
    }

    let Ok(wake) = inner.emit_wake_update().await else {
        return Err(());
    };
    Ok(Some(wake))
}

pub(super) async fn run_driver(inner: Arc<SchedulerInner>) {
    let Ok((graph, mut commits)) = inner.session.snapshot_active_tasks_and_observe().await else {
        return;
    };
    inner.install_graph(graph);

    let mut join_set: JoinSet<(TokioTaskId, TaskId)> = JoinSet::new();
    let mut join_task_ids: Vec<(TokioTaskId, TaskId)> = Vec::new();
    let registry_notify = inner.registry.change_notify();

    loop {
        let wake =
            match run_driver_pass(&inner, &mut commits, &mut join_set, &mut join_task_ids).await {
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
                handle_join_completion(&inner, &mut join_task_ids, join_res).await;
            }
            commit_res = commits.next_commit() => {
                match commit_res {
                    Ok(publication) => {
                        inner.apply_publication_to_graph(publication);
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
        handle_join_completion(&inner, &mut join_task_ids, join_res).await;
    }
    inner.clear_driver_state();
}
