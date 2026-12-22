use pcode_durable_core::{
    SessionError, SignalMemoEntry, SleepWakeup, TaskEnvelopeData, TaskEnvelopeState, TaskId,
    TaskOutcome, TaskOutcomeError, TaskRecord, TaskStatus, WakeReason,
};
use serde_json::json;

use crate::{
    CommitOptions, SchedulerOptions, Session, TaskRegistry, TaskRuntime, TerminalCleanupFn,
};

use super::reconcile::{ResolvedHandler, resolve_handler_for_task, write_scheduler_outcome};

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

async fn commit_scheduler_outcome(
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

pub(super) async fn run_abort_invocation(
    session: &Session,
    registry: &TaskRegistry,
    options: &SchedulerOptions,
    task: &TaskRecord,
) -> Result<(), SessionError> {
    if options
        .restart_limit
        .is_some_and(|limit| task.restarts >= limit)
    {
        return commit_scheduler_outcome(
            session,
            task.id,
            restart_limit_outcome(),
            options.on_terminal_cleanup.clone(),
        )
        .await;
    }

    let (handler, migrated) = match resolve_handler_for_task(registry, task) {
        ResolvedHandler::Ready {
            handler, migrated, ..
        } => (handler, migrated),
        ResolvedHandler::Blocked(reason) => {
            return commit_scheduler_outcome(
                session,
                task.id,
                TaskOutcome::Orphaned {
                    reason: reason.as_str().to_owned(),
                },
                options.on_terminal_cleanup.clone(),
            )
            .await;
        }
    };

    let task_id = task.id;
    let now_ms = session.clock().now_ms();
    let reserved = session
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
        return Ok(());
    };

    let runtime = TaskRuntime::new(
        session.clone(),
        running_rec.id,
        running_rec.conversation_id,
        true,
    );
    let abort_res = handler.run_abort(&running_rec, &checkpoint, &runtime).await;
    runtime.mark_ended();

    let Some(after) = session.get_task_published(task_id).await? else {
        return Ok(());
    };
    if matches!(after.status, TaskStatus::Completing | TaskStatus::Terminal) {
        return Ok(());
    }
    let outcome = match abort_res {
        Err(err) => faulted_outcome(format!("abort handler failed: {err}")),
        Ok(()) => faulted_outcome("abort handler returned without committing a terminal outcome"),
    };
    commit_scheduler_outcome(
        session,
        task_id,
        outcome,
        options.on_terminal_cleanup.clone(),
    )
    .await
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
            env.get_signal_memo(&sig.signal, &sig.key)?
    {
        env.set_signal_memo(
            &sig.signal,
            &sig.key,
            &SignalMemoEntry::Value {
                version,
                value,
                consumed: true,
            },
        )?;
    }
    for exp in &sw.expire_keys {
        env.set_signal_memo(
            &exp.signal,
            &exp.key,
            &SignalMemoEntry::Expired { expired: true },
        )?;
    }
    Ok(())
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
    session: &Session,
    registry: &TaskRegistry,
    options: &SchedulerOptions,
    task: &TaskRecord,
    wake_override: Option<WakeReason>,
    sleep_wakeup: Option<SleepWakeup>,
) -> Result<bool, SessionError> {
    if options
        .restart_limit
        .is_some_and(|limit| task.restarts >= limit)
    {
        commit_scheduler_outcome(
            session,
            task.id,
            restart_limit_outcome(),
            options.on_terminal_cleanup.clone(),
        )
        .await?;
        return Ok(true);
    }

    let (start_gen, handler, migrated) = match resolve_handler_for_task(registry, task) {
        ResolvedHandler::Ready {
            def_gen,
            handler,
            migrated,
        } => (def_gen, handler, migrated),
        ResolvedHandler::Blocked(_) => return Ok(false),
    };

    let task_id = task.id;
    let Some((mut current_rec, mut current_state)) =
        reserve_normal_task(session, task_id, migrated, wake_override, sleep_wakeup).await?
    else {
        return Ok(false);
    };

    let runtime = TaskRuntime::new(
        session.clone(),
        current_rec.id,
        current_rec.conversation_id,
        false,
    );

    while let TaskEnvelopeState::Running { checkpoint, wake } = current_state.clone() {
        let phase_res = handler
            .run_phase(&current_rec, &checkpoint, wake.as_ref(), &runtime)
            .await;

        let Some(after) = session.get_task_published(task_id).await? else {
            break;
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
        if after.abort_requested {
            reset_running_to_pending(session, task_id).await?;
            break;
        }
        if let Err(err) = phase_res {
            runtime.mark_ended();
            commit_scheduler_outcome(
                session,
                task_id,
                faulted_outcome(format!("task phase failed: {err}")),
                options.on_terminal_cleanup.clone(),
            )
            .await?;
            return Ok(true);
        }
        if after_env.state.eq_ignoring_wake(&current_state) {
            runtime.mark_ended();
            commit_scheduler_outcome(
                session,
                task_id,
                faulted_outcome("task phase returned without durable progress"),
                options.on_terminal_cleanup.clone(),
            )
            .await?;
            return Ok(true);
        }
        if let ResolvedHandler::Ready { def_gen, .. } = resolve_handler_for_task(registry, &after)
            && def_gen != start_gen
        {
            reset_running_to_pending(session, task_id).await?;
            break;
        }
        current_rec = after;
        current_state = after_env.state;
    }

    runtime.mark_ended();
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
