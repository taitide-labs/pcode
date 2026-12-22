use pcode_delta::JsonValue;
use pcode_durable_core::{
    AbortReason, SessionError, TaskBlockedReason, TaskEnvelopeData, TaskEnvelopeState, TaskOutcome,
    TaskRecord, TaskStatus, derive_cascade_marks, derive_fail_fast_marks,
    has_live_ordinary_owned_work,
};
use std::collections::BTreeMap;
use std::sync::Arc;

use crate::{
    AbandonExemptFn, CommitOptions, Session, TaskHandler, TaskRegistry, TerminalCleanupFn, WriteTx,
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
    on_cleanup: Option<&TerminalCleanupFn>,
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
        if matches!(
            final_outcome,
            TaskOutcome::Faulted { .. } | TaskOutcome::Orphaned { .. }
        ) && let Some(cleanup) = on_cleanup
        {
            cleanup(w, &record, &final_outcome)?;
        }
    }
    Ok(())
}

pub(super) async fn reconcile_on_open(
    session: &Session,
    on_cleanup: Option<TerminalCleanupFn>,
) -> Result<(), SessionError> {
    session
        .commit(CommitOptions::default(), async move |tx| {
            tx.write(move |w| {
                let tasks = w.collect_candidate_tasks()?;
                for mut rec in tasks {
                    if matches!(rec.status, TaskStatus::Completing | TaskStatus::Terminal) {
                        continue;
                    }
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

    let _changed = reconcile_graph(session, on_cleanup).await?;
    Ok(())
}

pub(super) async fn mark_abandon_on_restart_tasks(
    session: &Session,
    is_exempt: Option<AbandonExemptFn>,
) -> Result<bool, SessionError> {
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
                    if is_exempt.as_ref().is_some_and(|pred| pred(&rec, &by_id)) {
                        continue;
                    }
                    rec.abort_requested = true;
                    rec.restarts = 0;
                    env.abort_reason = Some(AbortReason::Restart);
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
    session
        .commit(CommitOptions::default(), async move |tx| {
            tx.write(move |w| {
                let tasks = w.collect_candidate_tasks()?;
                for mut rec in tasks {
                    if rec.status != TaskStatus::Running {
                        continue;
                    }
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
    on_cleanup: Option<TerminalCleanupFn>,
) -> Result<bool, SessionError> {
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
                        let mut env = TaskEnvelopeData::from_record(&rec)?;
                        let upgrading = rec.abort_requested
                            && env.abort_reason == Some(AbortReason::Restart)
                            && reason.is_none();
                        if !rec.abort_requested || upgrading {
                            rec.restarts = 0;
                        }
                        rec.abort_requested = true;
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
                        rec.restarts = 0;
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
                        write_scheduler_outcome(
                            w,
                            rec.clone(),
                            outcome,
                            now_ms,
                            on_cleanup.as_ref(),
                        )?;
                        changed = true;
                    }
                }

                Ok(changed)
            })
        })
        .await
}
