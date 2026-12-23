use std::collections::BTreeSet;
use std::sync::Arc;

use pcode_durable_core::{
    ActiveTaskGraph, SessionError, SignalMemoEntry, SleepWakeup, TaskEnvelopeData,
    TaskEnvelopeState, TaskId, TaskOutcome, TaskOutcomeError, TaskRecord, TaskStatus, WakeReason,
    evaluate_sleep_wakeup,
};
use serde_json::json;

use crate::CommitOptions;

use super::super::SchedulerInner;
use super::super::reconcile::{
    ResolvedHandler, mark_abandon_on_restart_tasks, reconcile_graph, resolve_handler_for_task,
    write_scheduler_outcome,
};
use super::{ReservedAbort, ReservedInvocation, ReservedNormal, StepBatch};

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

enum ReserveResult {
    Reserved(Box<ReservedInvocation>),
    SettledDirectly,
    Skipped,
}

fn restart_limit_outcome() -> TaskOutcome {
    TaskOutcome::Faulted {
        error: TaskOutcomeError {
            message: "task reached consecutive restart limit without durable progress".to_owned(),
            detail: Some(json!({"reason": "restart_limit"})),
        },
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

pub(in super::super) async fn step_up_to(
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
