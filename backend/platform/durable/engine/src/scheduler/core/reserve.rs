mod plan;

use std::collections::BTreeSet;
use std::sync::Arc;

use pcode_delta::JsonValue;
use pcode_durable_core::{
    ActiveTaskGraph, SessionError, SignalMemoEntry, SleepWakeup, TaskEnvelopeState, TaskId,
    TaskOutcome, TaskOutcomeError, TaskRecord, TaskStatus, WakeReason,
};
use serde_json::json;

use crate::{CommitOptions, TaskHandler};

use self::plan::{PlannedAbortResolution, PlannedCandidate, plan_ready_candidates};
use super::super::SchedulerInner;
use super::super::reconcile::{
    mark_abandon_on_restart_tasks, migration_failed_outcome, reconcile_graph,
    write_scheduler_outcome,
};
use super::{ReservedAbort, ReservedInvocation, ReservedNormal, StepBatch};

enum ReserveResult {
    Reserved(Box<ReservedInvocation>),
    SettledDirectly(Option<Box<(TaskRecord, TaskOutcome)>>),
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
    rec: &mut TaskRecord,
    sleep_wakeup: Option<&SleepWakeup>,
) -> Result<(), SessionError> {
    let Some(sw) = sleep_wakeup else {
        return Ok(());
    };
    if let Some(ref sig) = sw.consume_key
        && let Some(SignalMemoEntry::Value { version, value, .. }) =
            rec.get_signal_memo(sig.signal(), sig.key())?
    {
        rec.set_signal_memo(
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
        rec.set_signal_memo(exp.signal(), exp.key(), &SignalMemoEntry::Expired)?;
    }
    Ok(())
}

fn reserve_abort_candidate(
    w: &mut crate::WriteTx<'_>,
    inner: &SchedulerInner,
    task_id: TaskId,
    expected_version: u32,
    resolution: PlannedAbortResolution,
    now_ms: u64,
) -> Result<ReserveResult, SessionError> {
    let Some(mut rec) = w.candidate_task(task_id)? else {
        return Ok(ReserveResult::Skipped);
    };
    if !rec.abort_requested || matches!(rec.status(), TaskStatus::Completing | TaskStatus::Terminal)
    {
        return Ok(ReserveResult::Skipped);
    }
    let tasks = w.collect_candidate_tasks()?;
    let convs = w.collect_active_conversations_for_tasks(&tasks, Some(rec.conversation_id));
    let graph = ActiveTaskGraph::from_records(tasks, convs);
    if graph.has_live_ordinary_owned_work(task_id) {
        return Ok(ReserveResult::Skipped);
    }
    if matches!(resolution, PlannedAbortResolution::RestartLimit)
        || inner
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
        return Ok(ReserveResult::SettledDirectly(None));
    }
    if rec.version != expected_version {
        return Ok(ReserveResult::Skipped);
    }
    let (handler, migrated) = match resolution {
        PlannedAbortResolution::Ready { handler, migrated } => (handler, migrated),
        PlannedAbortResolution::Blocked { reason } => {
            if rec.abort_reason.is_none() {
                let _settled = write_scheduler_outcome(
                    w,
                    rec,
                    TaskOutcome::Orphaned {
                        reason: reason.as_str().to_owned(),
                    },
                    now_ms,
                    inner.options.on_terminal_cleanup.as_ref(),
                )?;
                return Ok(ReserveResult::SettledDirectly(None));
            }
            return Ok(ReserveResult::Skipped);
        }
        PlannedAbortResolution::RestartLimit => return Ok(ReserveResult::Skipped),
    };
    let mut checkpoint = rec
        .envelope
        .checkpoint()
        .cloned()
        .unwrap_or(serde_json::Value::Null);
    if let Some((new_ver, new_input, new_cp)) = migrated {
        rec.version = new_ver;
        rec.input = new_input;
        checkpoint = new_cp;
    }
    rec.envelope = TaskEnvelopeState::Running {
        checkpoint: checkpoint.clone(),
        wake: None,
    };
    if rec.started_at.is_none() {
        rec.started_at = Some(now_ms);
    }
    w.upsert_task(rec.clone())?;
    Ok(ReserveResult::Reserved(Box::new(
        ReservedInvocation::Abort(ReservedAbort {
            record: rec,
            checkpoint,
            handler,
        }),
    )))
}

struct NormalReserveSpec {
    task_id: TaskId,
    expected_version: u32,
    def_gen: u64,
    handler: Arc<dyn TaskHandler>,
    migrated: Option<(u32, JsonValue, JsonValue)>,
    wake_override: Option<WakeReason>,
    sleep_wakeup: Option<SleepWakeup>,
}

fn reserve_normal_candidate(
    w: &mut crate::WriteTx<'_>,
    inner: &SchedulerInner,
    spec: NormalReserveSpec,
    now_ms: u64,
) -> Result<ReserveResult, SessionError> {
    let Some(mut rec) = w.candidate_task(spec.task_id)? else {
        return Ok(ReserveResult::Skipped);
    };
    if rec.abort_requested
        || matches!(
            rec.status(),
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
        return Ok(ReserveResult::SettledDirectly(None));
    }
    if rec.version != spec.expected_version {
        return Ok(ReserveResult::Skipped);
    }
    let mut checkpoint = rec
        .envelope
        .checkpoint()
        .cloned()
        .unwrap_or(serde_json::Value::Null);
    if let Some((new_ver, new_input, new_cp)) = spec.migrated {
        rec.version = new_ver;
        rec.input = new_input;
        checkpoint = new_cp;
    }
    apply_sleep_wakeup_memos(&mut rec, spec.sleep_wakeup.as_ref())?;
    let state = TaskEnvelopeState::Running {
        checkpoint,
        wake: spec.wake_override,
    };
    rec.envelope = state.clone();
    if rec.started_at.is_none() {
        rec.started_at = Some(now_ms);
    }
    w.upsert_task(rec.clone())?;
    Ok(ReserveResult::Reserved(Box::new(
        ReservedInvocation::Normal(ReservedNormal {
            record: rec,
            state,
            start_gen: spec.def_gen,
            handler: spec.handler,
        }),
    )))
}

fn settle_restart_limit_candidate(
    w: &mut crate::WriteTx<'_>,
    inner: &SchedulerInner,
    task_id: TaskId,
    now_ms: u64,
) -> Result<ReserveResult, SessionError> {
    let Some(rec) = w.candidate_task(task_id)? else {
        return Ok(ReserveResult::Skipped);
    };
    if rec.abort_requested
        || matches!(
            rec.status(),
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
        return Ok(ReserveResult::SettledDirectly(None));
    }
    Ok(ReserveResult::Skipped)
}

struct FailMigrationSpec {
    task_id: TaskId,
    expected_version: u32,
    from_version: u32,
    to_version: u32,
    detail: String,
}

fn settle_fail_migration_candidate(
    w: &mut crate::WriteTx<'_>,
    inner: &SchedulerInner,
    spec: &FailMigrationSpec,
    now_ms: u64,
) -> Result<ReserveResult, SessionError> {
    let Some(rec) = w.candidate_task(spec.task_id)? else {
        return Ok(ReserveResult::Skipped);
    };
    if matches!(rec.status(), TaskStatus::Completing | TaskStatus::Terminal)
        || rec.version != spec.expected_version
    {
        return Ok(ReserveResult::Skipped);
    }
    let outcome = migration_failed_outcome(spec.from_version, spec.to_version, &spec.detail);
    let settled = write_scheduler_outcome(
        w,
        rec,
        outcome.clone(),
        now_ms,
        inner.options.on_terminal_cleanup.as_ref(),
    )?;
    Ok(ReserveResult::SettledDirectly(Some(Box::new((
        settled, outcome,
    )))))
}

fn apply_planned_candidate(
    w: &mut crate::WriteTx<'_>,
    inner: &SchedulerInner,
    candidate: PlannedCandidate,
    now_ms: u64,
) -> Result<ReserveResult, SessionError> {
    match candidate {
        PlannedCandidate::Abort {
            task_id,
            expected_version,
            resolution,
        } => reserve_abort_candidate(w, inner, task_id, expected_version, resolution, now_ms),
        PlannedCandidate::Normal {
            task_id,
            expected_version,
            def_gen,
            handler,
            migrated,
            wake_override,
            sleep_wakeup,
        } => reserve_normal_candidate(
            w,
            inner,
            NormalReserveSpec {
                task_id,
                expected_version,
                def_gen,
                handler,
                migrated,
                wake_override,
                sleep_wakeup,
            },
            now_ms,
        ),
        PlannedCandidate::RestartLimit { task_id } => {
            settle_restart_limit_candidate(w, inner, task_id, now_ms)
        }
        PlannedCandidate::FailMigration {
            task_id,
            expected_version,
            from_version,
            to_version,
            detail,
        } => settle_fail_migration_candidate(
            w,
            inner,
            &FailMigrationSpec {
                task_id,
                expected_version,
                from_version,
                to_version,
                detail,
            },
            now_ms,
        ),
    }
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
    let (reserved, settled_any, faulted_notices) = inner
        .session
        .commit(CommitOptions::default(), move |tx| {
            if require_running_mode && !inner_ref.is_running() {
                return Ok(tx.read_only((Vec::new(), false, Vec::new())));
            }
            if !require_running_mode && inner_ref.is_closing() {
                return Ok(tx.read_only((Vec::new(), false, Vec::new())));
            }
            tx.write(move |w| {
                let mut reserved = Vec::new();
                let mut settled_any = false;
                let mut faulted_notices = Vec::new();
                for candidate in candidates {
                    let task_id = match &candidate {
                        PlannedCandidate::Abort { task_id, .. }
                        | PlannedCandidate::Normal { task_id, .. }
                        | PlannedCandidate::RestartLimit { task_id }
                        | PlannedCandidate::FailMigration { task_id, .. } => *task_id,
                    };
                    if inner_ref.is_in_flight(task_id) {
                        continue;
                    }
                    match apply_planned_candidate(w, &inner_ref, candidate, now_ms)? {
                        ReserveResult::Reserved(inv) => reserved.push(*inv),
                        ReserveResult::SettledDirectly(notice) => {
                            settled_any = true;
                            if let Some(pair) = notice {
                                faulted_notices.push(*pair);
                            }
                        }
                        ReserveResult::Skipped => {}
                    }
                }
                Ok((reserved, settled_any, faulted_notices))
            })
        })
        .await?;
    if let Some(on_faulted) = &inner.options.on_task_faulted {
        for (settled, outcome) in faulted_notices {
            on_faulted(&settled, &outcome);
        }
    }
    Ok((reserved, settled_any))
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
