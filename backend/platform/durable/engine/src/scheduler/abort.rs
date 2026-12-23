use pcode_durable_core::{
    AbortReason, AbortScope, ActiveTaskGraph, ConversationId, SessionError, TaskEnvelopeData,
    TaskId, TaskOutcome, TaskStatus, ordinary_conversation_live_tasks,
};

use crate::CommitOptions;

use super::reconcile::{
    ResolvedHandler, reconcile_graph, resolve_handler_for_task, write_scheduler_outcome,
};
use super::{AbortTaskResult, SchedulerInner};

pub(super) async fn abort_task(
    inner: &SchedulerInner,
    task_id: TaskId,
) -> Result<AbortTaskResult, SessionError> {
    if inner.session.is_read_only() {
        return Err(SessionError::ReadOnlySession);
    }
    let registry = inner.registry.clone();
    let on_cleanup = inner.options.on_terminal_cleanup.clone();
    let now_ms = inner.session.clock().now_ms();
    let is_in_flight = inner.is_in_flight(task_id);

    let result = inner
        .session
        .commit(CommitOptions::default(), move |tx| {
            let Some(record) = tx.task(task_id)? else {
                return Ok(tx.read_only(AbortTaskResult::NotFound));
            };
            if record.status == TaskStatus::Terminal {
                return Ok(tx.read_only(AbortTaskResult::AlreadyTerminal));
            }
            tx.write(move |w| {
                let graph = ActiveTaskGraph::from_records(
                    w.collect_candidate_tasks()?,
                    w.collect_candidate_conversations()?,
                );
                let has_children = graph.has_live_ordinary_owned_work(task_id);
                let mut target = record;
                let mut env = TaskEnvelopeData::from_record(&target)?;
                let upgrading_from_restart =
                    target.abort_requested && env.abort_reason == Some(AbortReason::Restart);
                if !target.abort_requested || upgrading_from_restart {
                    target.abort_requested = true;
                    target.restarts = 0;
                    env.abort_reason = None;
                }

                if !has_children
                    && !is_in_flight
                    && target.status != TaskStatus::Completing
                    && let ResolvedHandler::Blocked(reason) =
                        resolve_handler_for_task(&registry, &target)
                {
                    env.write_into(&mut target)?;
                    w.upsert_task(target.clone())?;
                    let _settled = write_scheduler_outcome(
                        w,
                        target,
                        TaskOutcome::Orphaned {
                            reason: reason.as_str().to_owned(),
                        },
                        now_ms,
                        on_cleanup.as_ref(),
                    )?;
                    return Ok(AbortTaskResult::Orphaned);
                }

                env.write_into(&mut target)?;
                w.upsert_task(target)?;
                Ok(AbortTaskResult::Marked)
            })
        })
        .await?;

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
                let convs = w.collect_candidate_conversations()?;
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
                    if rec.status == TaskStatus::Terminal {
                        continue;
                    }
                    let mut env = TaskEnvelopeData::from_record(&rec)?;
                    let upgrading =
                        rec.abort_requested && env.abort_reason == Some(AbortReason::Restart);
                    if !rec.abort_requested || upgrading {
                        rec.abort_requested = true;
                        rec.restarts = 0;
                        env.abort_reason = None;
                        env.write_into(&mut rec)?;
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
