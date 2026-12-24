use std::sync::Arc;

use pcode_backend_core::WatchCancelHandle;
use pcode_durable_core::{
    SessionError, TaskEnvelopeData, TaskEnvelopeState, TaskId, TaskOutcome, TaskOutcomeError,
    TaskRecord, TaskStatus,
};
use tokio::task::{Id as TokioTaskId, JoinError, JoinSet};

use crate::{CommitOptions, Session, TaskRuntime, TerminalCleanupFn};

use super::super::SchedulerInner;
use super::super::reconcile::{ResolvedHandler, resolve_handler_for_task, write_scheduler_outcome};
use super::{ReservedAbort, ReservedInvocation, ReservedNormal};

struct InFlightGuard {
    inner: Arc<SchedulerInner>,
    task_id: TaskId,
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        self.inner.remove_in_flight(self.task_id);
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

pub(super) async fn handle_join_completion(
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

pub(super) fn spawn_reserved_batch(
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

pub(in super::super) async fn execute_single_step_invocations(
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
