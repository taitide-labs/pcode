use std::sync::Arc;

use pcode_backend_core::WatchCancelHandle;
use pcode_delta::JsonValue;
use pcode_durable_core::{
    SessionError, SignalMemoEntry, SleepWakeup, TaskEnvelopeData, TaskEnvelopeState, TaskId,
    TaskOutcome, TaskOutcomeError, TaskRecord, TaskStatus, WakeReason,
};
use serde_json::json;

use crate::{CommitOptions, Session, TaskHandler, TaskRuntime, TerminalCleanupFn};

use super::SchedulerInner;
use super::reconcile::{ResolvedHandler, resolve_handler_for_task, write_scheduler_outcome};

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

struct InFlightGuard<'a> {
    inner: &'a SchedulerInner,
    task_id: TaskId,
}

impl Drop for InFlightGuard<'_> {
    fn drop(&mut self) {
        self.inner.remove_in_flight(self.task_id);
    }
}

pub(super) fn restart_limit_outcome() -> TaskOutcome {
    TaskOutcome::Faulted {
        error: TaskOutcomeError {
            message: "task reached consecutive restart limit without durable progress".to_owned(),
            detail: Some(json!({"reason": "restart_limit"})),
        },
    }
}

pub(super) fn faulted_outcome(message: impl Into<String>) -> TaskOutcome {
    TaskOutcome::Faulted {
        error: TaskOutcomeError {
            message: message.into(),
            detail: None,
        },
    }
}

pub(super) async fn commit_scheduler_outcome(
    session: &Session,
    task_id: TaskId,
    outcome: TaskOutcome,
    on_cleanup: Option<TerminalCleanupFn>,
) -> Result<(), SessionError> {
    let now_ms = session.clock().now_ms();
    session
        .commit(CommitOptions::default(), async move |tx| {
            let Some(record) = tx.task(task_id).await? else {
                return Ok(tx.read_only(()));
            };
            if matches!(record.status, TaskStatus::Completing | TaskStatus::Terminal) {
                return Ok(tx.read_only(()));
            }
            tx.write(move |w| {
                write_scheduler_outcome(w, record, outcome, now_ms, on_cleanup.as_ref())
            })
        })
        .await
}

pub(super) fn apply_sleep_wakeup_memos(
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

pub(super) async fn execute_reserved_abort(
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
    );
    let abort_res = reserved
        .handler
        .run_abort(&reserved.record, &reserved.checkpoint, &runtime)
        .await;
    runtime.mark_ended();

    if inner.session.is_failed() || inner.is_closing() {
        return Ok(());
    }
    let after = match inner.session.get_task_published(task_id).await {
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
    commit_scheduler_outcome(
        &inner.session,
        task_id,
        outcome,
        inner.options.on_terminal_cleanup.clone(),
    )
    .await
}

pub(super) async fn execute_reserved_normal(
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
        let after = match inner.session.get_task_published(task_id).await {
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
            commit_scheduler_outcome(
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
            commit_scheduler_outcome(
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

pub(super) async fn run_abort_invocation(
    inner: &SchedulerInner,
    task: &TaskRecord,
) -> Result<bool, SessionError> {
    if inner
        .options
        .restart_limit
        .is_some_and(|limit| task.restarts >= limit)
    {
        commit_scheduler_outcome(
            &inner.session,
            task.id,
            restart_limit_outcome(),
            inner.options.on_terminal_cleanup.clone(),
        )
        .await?;
        return Ok(true);
    }

    let (handler, migrated) = match resolve_handler_for_task(&inner.registry, task) {
        ResolvedHandler::Ready {
            handler, migrated, ..
        } => (handler, migrated),
        ResolvedHandler::Blocked(reason) => {
            let env = TaskEnvelopeData::from_record(task)?;
            if env.abort_reason.is_some() {
                return Ok(false);
            }
            commit_scheduler_outcome(
                &inner.session,
                task.id,
                TaskOutcome::Orphaned {
                    reason: reason.as_str().to_owned(),
                },
                inner.options.on_terminal_cleanup.clone(),
            )
            .await?;
            return Ok(true);
        }
    };

    let task_id = task.id;
    let now_ms = inner.session.clock().now_ms();
    let reserved = inner
        .session
        .commit(CommitOptions::default(), async move |tx| {
            let Some(mut rec) = tx.task(task_id).await? else {
                return Ok(tx.read_only(None));
            };
            if matches!(rec.status, TaskStatus::Completing | TaskStatus::Terminal) {
                return Ok(tx.read_only(None));
            }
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
            tx.write(move |w| {
                env.write_into(&mut rec)?;
                w.upsert_task(rec.clone())?;
                Ok(Some((rec, checkpoint)))
            })
        })
        .await?;

    let Some((running_rec, checkpoint)) = reserved else {
        return Ok(false);
    };

    let (cancel_handle, _) = WatchCancelHandle::pair();
    if !inner.register_in_flight(running_rec.id, cancel_handle.clone(), true) {
        return Ok(true);
    }
    let _in_flight_guard = InFlightGuard {
        inner,
        task_id: running_rec.id,
    };
    execute_reserved_abort(
        inner,
        ReservedAbort {
            record: running_rec,
            checkpoint,
            handler,
        },
        cancel_handle,
    )
    .await?;
    Ok(true)
}

async fn reserve_normal_task(
    session: &Session,
    task_id: TaskId,
    migrated: Option<(u32, serde_json::Value, serde_json::Value)>,
    wake_override: Option<WakeReason>,
    sleep_wakeup: Option<SleepWakeup>,
) -> Result<Option<(TaskRecord, TaskEnvelopeState)>, SessionError> {
    let now_ms = session.clock().now_ms();
    session
        .commit(CommitOptions::default(), async move |tx| {
            let Some(mut rec) = tx.task(task_id).await? else {
                return Ok(tx.read_only(None));
            };
            if rec.abort_requested
                || matches!(
                    rec.status,
                    TaskStatus::Running | TaskStatus::Completing | TaskStatus::Terminal
                )
            {
                return Ok(tx.read_only(None));
            }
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
            apply_sleep_wakeup_memos(&mut env, sleep_wakeup.as_ref())?;
            env.state = TaskEnvelopeState::Running {
                checkpoint,
                wake: wake_override,
            };
            if rec.started_at.is_none() {
                rec.started_at = Some(now_ms);
            }
            tx.write(move |w| {
                env.write_into(&mut rec)?;
                w.upsert_task(rec.clone())?;
                Ok(Some((rec, env.state)))
            })
        })
        .await
}

pub(super) async fn run_normal_invocation(
    inner: &SchedulerInner,
    task: &TaskRecord,
    wake_override: Option<WakeReason>,
    sleep_wakeup: Option<SleepWakeup>,
) -> Result<bool, SessionError> {
    if inner.options.enforces_restart_limit(&task.kind)
        && inner
            .options
            .restart_limit
            .is_some_and(|limit| task.restarts >= limit)
    {
        commit_scheduler_outcome(
            &inner.session,
            task.id,
            restart_limit_outcome(),
            inner.options.on_terminal_cleanup.clone(),
        )
        .await?;
        return Ok(true);
    }

    let (start_gen, handler, migrated) = match resolve_handler_for_task(&inner.registry, task) {
        ResolvedHandler::Ready {
            def_gen,
            handler,
            migrated,
        } => (def_gen, handler, migrated),
        ResolvedHandler::Blocked(_) => return Ok(false),
    };

    let task_id = task.id;
    let Some((current_rec, current_state)) = reserve_normal_task(
        &inner.session,
        task_id,
        migrated,
        wake_override,
        sleep_wakeup,
    )
    .await?
    else {
        return Ok(false);
    };

    let (cancel_handle, _) = WatchCancelHandle::pair();
    if !inner.register_in_flight(current_rec.id, cancel_handle.clone(), false) {
        return Ok(true);
    }
    let _in_flight_guard = InFlightGuard {
        inner,
        task_id: current_rec.id,
    };
    execute_reserved_normal(
        inner,
        ReservedNormal {
            record: current_rec,
            state: current_state,
            start_gen,
            handler,
        },
        cancel_handle,
    )
    .await?;
    Ok(true)
}

async fn reset_running_to_pending(session: &Session, task_id: TaskId) -> Result<(), SessionError> {
    session
        .commit(CommitOptions::default(), async move |tx| {
            let Some(mut rec) = tx.task(task_id).await? else {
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
