//! Crash recovery reconciliation, cascade/fail-fast graph maintenance, and handler resolution.

use pcode_delta::JsonValue;
use std::collections::BTreeMap;
use std::sync::Arc;

use crate::{
    CommitOptions, Session, SessionError, TaskBlockedReason, TaskCleanupHook, TaskEnvelopeData,
    TaskEnvelopeState, TaskHandler, TaskOutcome, TaskRecord, TaskRegistry, TaskStatus, WriteTx,
    derive_cascade_marks, derive_fail_fast_marks, has_live_ordinary_owned_work,
};

pub(super) enum ResolvedHandler {
    Ready {
        def_gen: u64,
        handler: Arc<dyn TaskHandler>,
        migrated: Option<(u32, JsonValue, JsonValue)>,
    },
    Blocked(TaskBlockedReason),
}

pub(super) fn resolve_handler_for_task(
    registry: &TaskRegistry,
    task: &TaskRecord,
) -> ResolvedHandler {
    let Some((def_gen, handler)) = registry.resolve(&task.kind) else {
        return ResolvedHandler::Blocked(TaskBlockedReason::MissingTask);
    };
    let handler_ver = handler.version();
    if handler_ver < task.version {
        return ResolvedHandler::Blocked(TaskBlockedReason::TaskTooOld);
    }
    if handler_ver == task.version {
        return ResolvedHandler::Ready {
            def_gen,
            handler,
            migrated: None,
        };
    }
    let Ok(env) = TaskEnvelopeData::from_record(task) else {
        return ResolvedHandler::Blocked(TaskBlockedReason::MigrationFailed);
    };
    let Some(checkpoint) = env.state.checkpoint().cloned() else {
        return ResolvedHandler::Blocked(TaskBlockedReason::MigrationFailed);
    };
    match handler.migrate(task.input.clone(), checkpoint, task.version) {
        Ok((new_input, new_checkpoint)) => ResolvedHandler::Ready {
            def_gen,
            handler,
            migrated: Some((handler_ver, new_input, new_checkpoint)),
        },
        Err(_) => ResolvedHandler::Blocked(TaskBlockedReason::MigrationFailed),
    }
}

pub(super) fn write_scheduler_outcome(
    w: &mut WriteTx<'_>,
    mut record: TaskRecord,
    outcome: TaskOutcome,
    now_ms: u64,
    cleanup_hook: Option<&Arc<dyn TaskCleanupHook>>,
) -> Result<(), SessionError> {
    let mut env = TaskEnvelopeData::from_record(&record)?;
    env.memos.clear();
    let tasks = w.collect_candidate_tasks()?;
    let convs = w.collect_candidate_conversations()?;
    if has_live_ordinary_owned_work(record.id, &tasks, &convs) {
        env.state = TaskEnvelopeState::Completing { outcome };
        env.write_into(&mut record)?;
        w.upsert_task(record)?;
    } else {
        let final_outcome = outcome.clone();
        env.state = TaskEnvelopeState::Terminal { outcome };
        record.ended_at = Some(now_ms);
        env.write_into(&mut record)?;
        w.upsert_task(record.clone())?;
        let _retired = w.retire_task_docs(record.id)?;
        if let Some(hook) = cleanup_hook
            && matches!(
                final_outcome,
                TaskOutcome::Faulted { .. } | TaskOutcome::Orphaned { .. }
            )
        {
            hook.on_scheduler_terminal(w, &record, &final_outcome)?;
        }
    }
    Ok(())
}

pub(super) async fn reconcile_on_open(
    session: &Session,
    cleanup_hook: Option<&Arc<dyn TaskCleanupHook>>,
) -> Result<(), SessionError> {
    let tasks = session.scan_all_tasks().await?;
    let live_tasks: Vec<TaskRecord> = tasks
        .into_iter()
        .filter(|t| !matches!(t.status, TaskStatus::Completing | TaskStatus::Terminal))
        .collect();

    if !live_tasks.is_empty() {
        session
            .commit(CommitOptions::default(), async move |tx| {
                tx.write(move |w| {
                    for mut rec in live_tasks {
                        let mut env = TaskEnvelopeData::from_record(&rec)?;
                        if let TaskEnvelopeState::Running { checkpoint, wake } = env.state {
                            env.state = TaskEnvelopeState::Pending { checkpoint, wake };
                            if !env.abandon_on_restart {
                                rec.restarts = rec.restarts.saturating_add(1);
                            }
                            env.write_into(&mut rec)?;
                            w.upsert_task(rec)?;
                        }
                    }
                    Ok(())
                })
            })
            .await?;
    }

    let _changed = reconcile_graph(session, cleanup_hook).await?;
    Ok(())
}

fn owner_tool_is_exempt_from_abandon(
    rec: &TaskRecord,
    by_id: &BTreeMap<crate::TaskId, TaskRecord>,
) -> bool {
    let Some(owner_id) = rec.owner_task_id else {
        return false;
    };
    let Some(owner) = by_id.get(&owner_id) else {
        return false;
    };
    if owner.kind != "pcode.tool" {
        return false;
    }
    let Ok(owner_env) = TaskEnvelopeData::from_record(owner) else {
        return false;
    };
    let phase = owner_env
        .state
        .checkpoint()
        .and_then(|cp| cp.get("phase"))
        .and_then(JsonValue::as_str);
    matches!(phase, Some("call" | "parked"))
}

pub(super) async fn mark_abandon_on_restart_tasks(session: &Session) -> Result<bool, SessionError> {
    session
        .commit(CommitOptions::default(), async move |tx| {
            tx.write(move |w| {
                let tasks = w.collect_candidate_tasks()?;
                let by_id: BTreeMap<_, _> = tasks.iter().map(|t| (t.id, t.clone())).collect();
                let mut changed = false;
                for mut rec in tasks {
                    if matches!(rec.status, TaskStatus::Completing | TaskStatus::Terminal)
                        || rec.abort_requested
                    {
                        continue;
                    }
                    let mut env = TaskEnvelopeData::from_record(&rec)?;
                    if !env.abandon_on_restart {
                        continue;
                    }
                    if owner_tool_is_exempt_from_abandon(&rec, &by_id) {
                        continue;
                    }
                    rec.abort_requested = true;
                    rec.restarts = 0;
                    env.abort_reason = Some(crate::AbortReason::Restart);
                    env.write_into(&mut rec)?;
                    w.upsert_task(rec)?;
                    changed = true;
                }
                Ok(changed)
            })
        })
        .await
}

pub(super) async fn close_running_tasks(session: &Session) -> Result<(), SessionError> {
    let tasks = session.scan_all_tasks().await?;
    let running_tasks: Vec<TaskRecord> = tasks
        .into_iter()
        .filter(|t| t.status == TaskStatus::Running)
        .collect();
    if running_tasks.is_empty() {
        return Ok(());
    }
    session
        .commit(CommitOptions::default(), async move |tx| {
            tx.write(move |w| {
                for mut rec in running_tasks {
                    let mut env = TaskEnvelopeData::from_record(&rec)?;
                    if let TaskEnvelopeState::Running { checkpoint, wake } = env.state {
                        env.state = TaskEnvelopeState::Pending { checkpoint, wake };
                        env.write_into(&mut rec)?;
                        w.upsert_task(rec)?;
                    }
                }
                Ok(())
            })
        })
        .await
}

pub(super) async fn reconcile_graph(
    session: &Session,
    cleanup_hook: Option<&Arc<dyn TaskCleanupHook>>,
) -> Result<bool, SessionError> {
    let hook = cleanup_hook.cloned();
    let now_ms = session.clock().now_ms();

    session
        .commit(CommitOptions::default(), async move |tx| {
            tx.write(move |w| {
                let tasks = w.collect_candidate_tasks()?;
                let convs = w.collect_candidate_conversations()?;
                let by_id: BTreeMap<_, _> = tasks.iter().map(|t| (t.id, t.clone())).collect();
                let mut changed = false;

                for (tid, reason) in derive_cascade_marks(&tasks, &convs) {
                    if let Some(mut rec) = by_id.get(&tid).cloned() {
                        rec.abort_requested = true;
                        let mut env = TaskEnvelopeData::from_record(&rec)?;
                        env.abort_reason = reason;
                        env.write_into(&mut rec)?;
                        w.upsert_task(rec)?;
                        changed = true;
                    }
                }

                for tid in derive_fail_fast_marks(&tasks) {
                    if let Some(mut rec) = w.candidate_task(tid)?
                        && !rec.abort_requested
                    {
                        rec.abort_requested = true;
                        let mut env = TaskEnvelopeData::from_record(&rec)?;
                        env.abort_reason = None;
                        env.write_into(&mut rec)?;
                        w.upsert_task(rec)?;
                        changed = true;
                    }
                }

                let updated_tasks = w.collect_candidate_tasks()?;
                for rec in &updated_tasks {
                    if rec.status != TaskStatus::Completing {
                        continue;
                    }
                    if has_live_ordinary_owned_work(rec.id, &updated_tasks, &convs) {
                        continue;
                    }
                    let env = TaskEnvelopeData::from_record(rec)?;
                    if let TaskEnvelopeState::Completing { outcome } = env.state {
                        write_scheduler_outcome(w, rec.clone(), outcome, now_ms, hook.as_ref())?;
                        changed = true;
                    }
                }

                Ok(changed)
            })
        })
        .await
}
