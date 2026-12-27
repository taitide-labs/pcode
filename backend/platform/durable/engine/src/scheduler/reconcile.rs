use pcode_delta::JsonValue;
use pcode_durable_core::{
    AbortReason, ActiveTaskGraph, SessionError, TaskBlockedReason, TaskEnvelopeState, TaskId,
    TaskOutcome, TaskOutcomeError, TaskRecord, TaskStatus,
};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use crate::{
    AbandonExemptFn, CommitOptions, Session, TaskHandler, TaskRegistry, TerminalCleanupFn, WriteTx,
};

pub(super) struct OpenReconcileSnapshot {
    pub(super) open_watermark_task_id: Option<TaskId>,
    pub(super) abandon_candidates: BTreeSet<TaskId>,
}

pub(super) enum HandlerCheck {
    Ready {
        def_gen: u64,
        handler: Arc<dyn TaskHandler>,
    },
    NeedsMigration {
        def_gen: u64,
        handler: Arc<dyn TaskHandler>,
        from_version: u32,
        to_version: u32,
    },
    Blocked {
        reason: TaskBlockedReason,
        def_gen: Option<u64>,
        handler_version: Option<u32>,
    },
}

pub(super) fn check_handler_for_task(registry: &TaskRegistry, task: &TaskRecord) -> HandlerCheck {
    let Some((def_gen, handler)) = registry.resolve(&task.kind) else {
        return HandlerCheck::Blocked {
            reason: TaskBlockedReason::MissingTask,
            def_gen: None,
            handler_version: None,
        };
    };
    let handler_ver = handler.version();
    if handler_ver < task.version {
        return HandlerCheck::Blocked {
            reason: TaskBlockedReason::TaskTooOld,
            def_gen: Some(def_gen),
            handler_version: Some(handler_ver),
        };
    }
    if handler_ver == task.version {
        return HandlerCheck::Ready { def_gen, handler };
    }
    HandlerCheck::NeedsMigration {
        def_gen,
        handler,
        from_version: task.version,
        to_version: handler_ver,
    }
}

pub(super) fn migrate_task_payload(
    handler: &dyn TaskHandler,
    task: &TaskRecord,
    from_version: u32,
    to_version: u32,
) -> Result<(u32, JsonValue, JsonValue), SessionError> {
    let Some(checkpoint) = task.envelope.checkpoint().cloned() else {
        return Err(SessionError::InvalidTaskState {
            detail: format!(
                "task `{}` is missing checkpoint required to migrate from v{from_version} to v{to_version}",
                task.kind
            ),
        });
    };
    let (new_input, new_checkpoint) =
        handler.migrate(task.input.clone(), checkpoint, from_version)?;
    Ok((to_version, new_input, new_checkpoint))
}

pub(super) fn migration_failed_outcome(
    from_version: u32,
    to_version: u32,
    detail: &str,
) -> TaskOutcome {
    TaskOutcome::Faulted {
        error: TaskOutcomeError {
            message: format!(
                "task migration failed from v{from_version} to v{to_version}: {detail}"
            ),
            detail: Some(json!({
                "reason": "migration_failed",
                "fromVersion": from_version,
                "toVersion": to_version,
                "error": detail,
            })),
        },
    }
}

fn finalize_drained_records(
    w: &mut WriteTx<'_>,
    drained: Vec<TaskRecord>,
    on_cleanup: Option<&TerminalCleanupFn>,
) -> Result<bool, SessionError> {
    if drained.is_empty() {
        return Ok(false);
    }
    for rec in drained {
        let final_outcome = rec.envelope.outcome().cloned();
        w.upsert_task(rec.clone())?;
        let _retired = w.retire_task_docs(rec.id)?;
        if let Some(outcome) = final_outcome
            && matches!(
                outcome,
                TaskOutcome::Faulted { .. } | TaskOutcome::Orphaned { .. }
            )
            && let Some(cleanup) = on_cleanup
        {
            cleanup(w, &rec, &outcome)?;
        }
    }
    Ok(true)
}

pub(crate) fn drain_completing_ancestors_with_graph(
    w: &mut WriteTx<'_>,
    graph: &mut ActiveTaskGraph,
    completed_task: &TaskRecord,
    now_ms: u64,
    on_cleanup: Option<&TerminalCleanupFn>,
) -> Result<bool, SessionError> {
    let drained = graph.drain_completing_ancestors(completed_task, now_ms);
    finalize_drained_records(w, drained, on_cleanup)
}

pub(super) fn write_scheduler_outcome(
    w: &mut WriteTx<'_>,
    record: TaskRecord,
    outcome: TaskOutcome,
    now_ms: u64,
    on_cleanup: Option<&TerminalCleanupFn>,
) -> Result<TaskRecord, SessionError> {
    let task_id = record.id;
    let tasks = w.collect_candidate_tasks()?;
    let convs = w.collect_active_conversations_for_tasks(&tasks, Some(record.conversation_id));
    let mut graph = ActiveTaskGraph::from_records(tasks, convs);
    if graph.get_task(task_id).is_none() {
        graph.upsert_task(record);
    }
    let Some(settled) = graph.apply_task_outcome(task_id, outcome, now_ms) else {
        return Err(SessionError::TaskNotFound { id: task_id });
    };
    w.upsert_task(settled.clone())?;
    if settled.status() == TaskStatus::Terminal {
        let _retired = w.retire_task_docs(settled.id)?;
        if let Some(final_outcome) = settled.envelope.outcome()
            && matches!(
                final_outcome,
                TaskOutcome::Faulted { .. } | TaskOutcome::Orphaned { .. }
            )
            && let Some(cleanup) = on_cleanup
        {
            cleanup(w, &settled, final_outcome)?;
        }
        let _drained =
            drain_completing_ancestors_with_graph(w, &mut graph, &settled, now_ms, on_cleanup)?;
    }
    Ok(settled)
}

pub(super) async fn reconcile_on_open(
    session: &Session,
    on_cleanup: Option<TerminalCleanupFn>,
) -> Result<OpenReconcileSnapshot, SessionError> {
    let snapshot = session
        .commit(CommitOptions::default(), move |tx| {
            tx.write(move |w| {
                let tasks = w.collect_candidate_tasks()?;
                let open_watermark_task_id = tasks.iter().map(|t| t.id).max();
                let mut abandon_candidates = BTreeSet::new();
                for mut rec in tasks {
                    if matches!(rec.status(), TaskStatus::Completing | TaskStatus::Terminal) {
                        continue;
                    }
                    if rec.abandon_on_restart && !rec.abort_requested {
                        abandon_candidates.insert(rec.id);
                    }
                    if let TaskEnvelopeState::Running { checkpoint, wake } = rec.envelope {
                        rec.envelope = TaskEnvelopeState::Pending { checkpoint, wake };
                        rec.restarts = rec.restarts.saturating_add(1);
                        w.upsert_task(rec)?;
                    }
                }
                Ok(OpenReconcileSnapshot {
                    open_watermark_task_id,
                    abandon_candidates,
                })
            })
        })
        .await?;

    let _reconciled = reconcile_graph(session, on_cleanup).await?;
    Ok(snapshot)
}

pub(super) async fn mark_abandon_on_restart_tasks(
    session: &Session,
    candidates: BTreeSet<TaskId>,
    watermark: Option<TaskId>,
    is_exempt: Option<AbandonExemptFn>,
) -> Result<(bool, Vec<TaskId>), SessionError> {
    if candidates.is_empty() {
        return Ok((false, Vec::new()));
    }
    session
        .commit(CommitOptions::default(), move |tx| {
            tx.write(move |w| {
                let tasks = w.collect_candidate_tasks()?;
                let by_id: BTreeMap<_, _> = tasks.iter().map(|t| (t.id, t.clone())).collect();
                let mut marked = Vec::new();
                for mut rec in tasks {
                    if !candidates.contains(&rec.id) {
                        continue;
                    }
                    if let Some(max_id) = watermark
                        && rec.id > max_id
                    {
                        continue;
                    }
                    if matches!(rec.status(), TaskStatus::Completing | TaskStatus::Terminal)
                        || rec.abort_requested
                        || !rec.abandon_on_restart
                    {
                        continue;
                    }
                    if is_exempt.as_ref().is_some_and(|pred| pred(&rec, &by_id)) {
                        continue;
                    }
                    rec.abort_requested = true;
                    rec.restarts = 0;
                    rec.abort_reason = Some(AbortReason::Restart);
                    marked.push(rec.id);
                    w.upsert_task(rec)?;
                }
                Ok((!marked.is_empty(), marked))
            })
        })
        .await
}

pub(super) async fn close_running_tasks(session: &Session) -> Result<(), SessionError> {
    session
        .commit(CommitOptions::default(), move |tx| {
            tx.write(move |w| {
                let tasks = w.collect_candidate_tasks()?;
                for mut rec in tasks {
                    if let TaskEnvelopeState::Running { checkpoint, wake } = rec.envelope {
                        rec.envelope = TaskEnvelopeState::Pending { checkpoint, wake };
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
) -> Result<(bool, Vec<TaskId>), SessionError> {
    let now_ms = session.clock().now_ms();

    session
        .commit(CommitOptions::default(), move |tx| {
            tx.write(move |w| {
                let tasks = w.collect_candidate_tasks()?;
                let convs = w.collect_active_conversations_for_tasks(&tasks, None);
                let mut graph = ActiveTaskGraph::from_records(tasks, convs);
                for &tid in w.failed_terminal_wait_targets() {
                    graph.mark_terminal_non_completed(tid);
                }

                let mut changed = false;
                let mut newly_marked = Vec::new();

                for (tid, reason) in graph.derive_cascade_marks() {
                    let Some(existing) = graph.get_task(tid) else {
                        continue;
                    };
                    let upgrading = existing.abort_requested
                        && existing.abort_reason == Some(AbortReason::Restart)
                        && reason.is_none();
                    let reset_restarts = !existing.abort_requested || upgrading;
                    if let Some(updated) = graph.mark_task_abort(tid, reason, reset_restarts) {
                        w.upsert_task(updated)?;
                        newly_marked.push(tid);
                        changed = true;
                    }
                }

                for tid in graph.derive_fail_fast_marks() {
                    if graph.get_task(tid).is_some_and(|rec| !rec.abort_requested)
                        && let Some(updated) = graph.mark_task_abort(tid, None, true)
                    {
                        w.upsert_task(updated)?;
                        newly_marked.push(tid);
                        changed = true;
                    }
                }

                let drained = graph.drain_completing_tasks(now_ms);
                if finalize_drained_records(w, drained, on_cleanup.as_ref())? {
                    changed = true;
                }

                Ok((changed, newly_marked))
            })
        })
        .await
}
