use pcode_durable_core::{
    AbortReason, AbortScope, ActiveTaskGraph, ConversationId, SessionError, TaskBlockedReason,
    TaskId, TaskOutcome, TaskStatus, ordinary_conversation_live_tasks,
};

use crate::CommitOptions;
use crate::events::DurableEvent;

use super::reconcile::{
    HandlerCheck, check_handler_for_task, migrate_task_payload, migration_failed_outcome,
    reconcile_graph, write_scheduler_outcome,
};
use super::{AbortTaskResult, SchedulerInner};

enum AbortBlockedOutcome {
    Orphan(TaskBlockedReason),
    FailMigration {
        from_version: u32,
        to_version: u32,
        detail: String,
    },
}

fn evaluate_abort_blocked(
    inner: &SchedulerInner,
    target: &pcode_durable_core::TaskRecord,
) -> Option<AbortBlockedOutcome> {
    match check_handler_for_task(&inner.registry, target) {
        HandlerCheck::Ready { .. } => None,
        HandlerCheck::Blocked {
            reason,
            def_gen,
            handler_version,
        } => {
            if reason == TaskBlockedReason::TaskTooOld
                && let (Some(dg), Some(hv)) = (def_gen, handler_version)
                && inner.record_task_outdated(target.id, target.version, dg)
            {
                inner.emit_event(DurableEvent::TaskOutdated {
                    task_id: target.id,
                    task_kind: target.kind.clone(),
                    task_version: target.version,
                    handler_version: hv,
                });
            }
            Some(AbortBlockedOutcome::Orphan(reason))
        }
        HandlerCheck::NeedsMigration {
            def_gen,
            handler,
            from_version,
            to_version,
        } => {
            if inner.is_migration_failed(target.id, from_version, def_gen) {
                return Some(AbortBlockedOutcome::Orphan(
                    TaskBlockedReason::MigrationFailed,
                ));
            }
            match migrate_task_payload(&*handler, target, from_version, to_version) {
                Ok(_) => None,
                Err(err) => {
                    let detail = err.to_string();
                    if inner.record_migration_failure(target.id, from_version, def_gen) {
                        inner.emit_event(DurableEvent::MigrationFailed {
                            task_id: target.id,
                            task_kind: target.kind.clone(),
                            from_version,
                            to_version,
                            detail: detail.clone(),
                        });
                    }
                    if inner.options.fail_closed_on_migration_error {
                        Some(AbortBlockedOutcome::FailMigration {
                            from_version,
                            to_version,
                            detail,
                        })
                    } else {
                        Some(AbortBlockedOutcome::Orphan(
                            TaskBlockedReason::MigrationFailed,
                        ))
                    }
                }
            }
        }
    }
}

pub(super) async fn abort_task(
    inner: &SchedulerInner,
    task_id: TaskId,
) -> Result<AbortTaskResult, SessionError> {
    if inner.session.is_read_only() {
        return Err(SessionError::ReadOnlySession);
    }
    let on_cleanup = inner.options.on_terminal_cleanup.clone();
    let now_ms = inner.session.clock().now_ms();
    let is_in_flight = inner.is_in_flight(task_id);
    let pre_snapshot = inner.session.get_active_task_published(task_id)?;
    let blocked_outcome = pre_snapshot
        .as_ref()
        .filter(|rec| {
            rec.status() != TaskStatus::Terminal && rec.status() != TaskStatus::Completing
        })
        .filter(|_| !is_in_flight)
        .and_then(|rec| evaluate_abort_blocked(inner, rec).map(|out| (rec.version, out)));

    let (result, faulted_notice) = inner
        .session
        .commit(CommitOptions::default(), move |tx| {
            let Some(record) = tx.task(task_id)? else {
                return Ok(tx.read_only((AbortTaskResult::NotFound, None)));
            };
            if record.status() == TaskStatus::Terminal {
                return Ok(tx.read_only((AbortTaskResult::AlreadyTerminal, None)));
            }
            tx.write(move |w| {
                let tasks = w.collect_candidate_tasks()?;
                let convs = w.collect_active_conversations_for_tasks(&tasks, None);
                let graph = ActiveTaskGraph::from_records(tasks, convs);
                let has_children = graph.has_live_ordinary_owned_work(task_id);
                let mut target = record;
                let upgrading_from_restart =
                    target.abort_requested && target.abort_reason == Some(AbortReason::Restart);
                if !target.abort_requested || upgrading_from_restart {
                    target.abort_requested = true;
                    target.restarts = 0;
                    target.abort_reason = None;
                }

                if !has_children
                    && !is_in_flight
                    && target.status() != TaskStatus::Completing
                    && let Some((expected_version, blocked)) = blocked_outcome
                    && target.version == expected_version
                {
                    w.upsert_task(target.clone())?;
                    return match blocked {
                        AbortBlockedOutcome::Orphan(reason) => {
                            let _settled = write_scheduler_outcome(
                                w,
                                target,
                                TaskOutcome::Orphaned {
                                    reason: reason.as_str().to_owned(),
                                },
                                now_ms,
                                on_cleanup.as_ref(),
                            )?;
                            Ok((AbortTaskResult::Orphaned, None))
                        }
                        AbortBlockedOutcome::FailMigration {
                            from_version,
                            to_version,
                            detail,
                        } => {
                            let outcome =
                                migration_failed_outcome(from_version, to_version, &detail);
                            let settled = write_scheduler_outcome(
                                w,
                                target,
                                outcome.clone(),
                                now_ms,
                                on_cleanup.as_ref(),
                            )?;
                            Ok((AbortTaskResult::Orphaned, Some((settled, outcome))))
                        }
                    };
                }

                w.upsert_task(target)?;
                Ok((AbortTaskResult::Marked, None))
            })
        })
        .await?;

    if let Some((settled, outcome)) = faulted_notice
        && let Some(on_faulted) = &inner.options.on_task_faulted
    {
        on_faulted(&settled, &outcome);
    }

    if matches!(result, AbortTaskResult::Marked) {
        inner.cancel_in_flight_normal(&[task_id]);
    }
    let (_reconciled, cascaded) =
        reconcile_graph(&inner.session, inner.options.on_terminal_cleanup.clone()).await?;
    if !cascaded.is_empty() {
        inner.cancel_in_flight_normal(&cascaded);
    }
    inner.driver_wake.notify_one();
    let _wake = inner.emit_wake_update().await?;
    Ok(result)
}

pub(super) async fn abort_conversation(
    inner: &SchedulerInner,
    conversation_id: ConversationId,
    scope: AbortScope,
) -> Result<Vec<TaskId>, SessionError> {
    if inner.session.is_read_only() {
        return Err(SessionError::ReadOnlySession);
    }
    let include_background = matches!(scope, AbortScope::IncludeBackground);
    let (marked, reached) = inner
        .session
        .commit(CommitOptions::default(), move |tx| {
            let Some(_conv) = tx.conversation(conversation_id)? else {
                return Err(SessionError::ConversationNotFound {
                    id: conversation_id,
                });
            };
            tx.write(move |w| {
                let tasks = w.collect_candidate_tasks()?;
                let convs = w.collect_active_conversations_for_tasks(&tasks, Some(conversation_id));
                let target_ids = ordinary_conversation_live_tasks(
                    conversation_id,
                    include_background,
                    &tasks,
                    &convs,
                );
                let mut marked = Vec::new();
                for &tid in &target_ids {
                    let Some(mut rec) = w.candidate_task(tid)? else {
                        continue;
                    };
                    if rec.status() == TaskStatus::Terminal {
                        continue;
                    }
                    let upgrading =
                        rec.abort_requested && rec.abort_reason == Some(AbortReason::Restart);
                    if !rec.abort_requested || upgrading {
                        rec.abort_requested = true;
                        rec.restarts = 0;
                        rec.abort_reason = None;
                        w.upsert_task(rec)?;
                        marked.push(tid);
                    }
                }
                Ok((marked, target_ids))
            })
        })
        .await?;

    if !reached.is_empty() {
        inner.cancel_in_flight_normal(&reached);
    }
    let (_reconciled, cascaded) =
        reconcile_graph(&inner.session, inner.options.on_terminal_cleanup.clone()).await?;
    if !cascaded.is_empty() {
        inner.cancel_in_flight_normal(&cascaded);
    }
    inner.driver_wake.notify_one();
    let _wake = inner.emit_wake_update().await?;
    Ok(marked)
}
