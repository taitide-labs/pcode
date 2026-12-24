use pcode_durable_engine::{
    SessionError, TaskId, TaskOutcome, TaskRecord, TerminalCleanupFn, WriteTx,
};
use pcode_extension::{RunAnswerReason, RunCut};
use pcode_harness_domain::{
    BuiltinTaskKind, CompactionFailure, CompactionTaskInput, DOC_LIVE, LiveState, RunStage,
    ToolCheckpoint, ToolSlotStatus, live_doc_spec,
};
use pcode_harness_public::{CompactionReason, HarnessSettings, RunFailureReason};
use std::collections::BTreeMap;
use std::sync::Arc;

use crate::shared::doc_ops::{read_candidate_doc_typed, write_doc_diff};
use crate::shared::run_end::RunEndPort;

use super::{ConcludeRunMode, ConcludeRunParams, ResolveHooksFn, conclude_active_run_in_tx};

fn classify_outcome(outcome: &TaskOutcome) -> Option<(RunFailureReason, RunCut, Option<String>)> {
    match outcome {
        TaskOutcome::Faulted { error } => {
            let is_restart_limit = error
                .detail
                .as_ref()
                .and_then(|d| d.get("reason"))
                .and_then(pcode_delta::JsonValue::as_str)
                == Some("restart_limit");
            if is_restart_limit {
                Some((
                    RunFailureReason::RestartLimit,
                    RunCut::RestartLimit,
                    Some(error.message.clone()),
                ))
            } else {
                Some((
                    RunFailureReason::Faulted,
                    RunCut::Faulted,
                    Some(error.message.clone()),
                ))
            }
        }
        TaskOutcome::Orphaned { reason } => Some((
            RunFailureReason::Orphaned,
            RunCut::Orphaned,
            Some(reason.clone()),
        )),
        TaskOutcome::Completed { .. }
        | TaskOutcome::Failed { .. }
        | TaskOutcome::Aborted { .. }
        | _ => None,
    }
}

struct TerminalCleanupContext<'a> {
    settings: &'a HarnessSettings,
    resolve_hooks: Option<&'a ResolveHooksFn>,
    run_end_dispatcher: Option<&'a Arc<dyn RunEndPort>>,
}

fn cleanup_generation_terminal_in_tx(
    tx: &mut WriteTx<'_>,
    task: &TaskRecord,
    reason: RunFailureReason,
    cut: RunCut,
    detail: Option<String>,
    ctx: &TerminalCleanupContext<'_>,
) -> Result<(), SessionError> {
    let cid = task.conversation_id;
    let now_ms = task.ended_at.unwrap_or(0);
    let live: LiveState = read_candidate_doc_typed(tx, cid, DOC_LIVE)?;
    let Some(run) = live.run.as_ref() else {
        return Ok(());
    };
    if run.task_id != task.id {
        return Ok(());
    }
    let mut active_start = tx.latest_active_head(cid)?;
    let mode = match run.stage {
        RunStage::Yielding { answer } => ConcludeRunMode::Answered {
            answer,
            summary_reason: RunAnswerReason::Answer,
            last: answer,
            cut: Some(cut),
            apply_final_boundary: true,
            convert_partial_stream: true,
            partial_error: detail,
            unstarted_abort_calls: &[],
        },
        RunStage::Active => ConcludeRunMode::Failed {
            reason,
            detail,
            last_hint: None,
            set_run_failure: true,
            apply_after_failed_run: true,
            convert_partial_stream: true,
            unstarted_abort_calls: &[],
        },
        RunStage::AfterRun => ConcludeRunMode::Failed {
            reason,
            detail,
            last_hint: None,
            set_run_failure: false,
            apply_after_failed_run: true,
            convert_partial_stream: true,
            unstarted_abort_calls: &[],
        },
    };
    if let Some(concluded) = conclude_active_run_in_tx(
        tx,
        ConcludeRunParams {
            conversation_id: cid,
            task_id: task.id,
            require_matching_task_id: true,
            settings: ctx.settings,
            active_start: &mut active_start,
            now_ms,
            mode,
        },
    )? && let (Some(resolver), Some(dispatcher)) = (ctx.resolve_hooks, ctx.run_end_dispatcher)
    {
        let hooks = resolver(&concluded.agent);
        dispatcher.stage_for_publish(task.id, concluded.conversation_id, hooks, concluded.run_end);
    }
    Ok(())
}

fn cleanup_scheduler_terminal_inner(
    tx: &mut WriteTx<'_>,
    task: &TaskRecord,
    outcome: &TaskOutcome,
    ctx: &TerminalCleanupContext<'_>,
) -> Result<(), SessionError> {
    let Some(builtin_kind) = BuiltinTaskKind::parse(&task.kind) else {
        return Ok(());
    };
    let Some((reason, cut, detail)) = classify_outcome(outcome) else {
        return Ok(());
    };
    let cid = task.conversation_id;

    match builtin_kind {
        BuiltinTaskKind::Generation => {
            cleanup_generation_terminal_in_tx(tx, task, reason, cut, detail, ctx)
        }
        BuiltinTaskKind::Tool => {
            let mut live: LiveState = read_candidate_doc_typed(tx, cid, DOC_LIVE)?;
            let mut changed = false;
            for slot in live.tools.iter_mut().chain(live.nested_tools.iter_mut()) {
                if slot.task_id == Some(task.id) {
                    slot.status = ToolSlotStatus::Done;
                    changed = true;
                }
            }
            if changed {
                write_doc_diff(tx, cid, &live_doc_spec(), &live)?;
            }
            Ok(())
        }
        BuiltinTaskKind::Compaction => {
            let mut live: LiveState = read_candidate_doc_typed(tx, cid, DOC_LIVE)?;
            let removed = live.remove_compaction(task.id);
            let trigger = removed
                .map(|c| c.trigger)
                .or_else(|| {
                    CompactionTaskInput::from_json(&task.input)
                        .ok()
                        .map(|inp| inp.reason)
                })
                .unwrap_or(CompactionReason::Manual);
            live.compaction_failure = Some(CompactionFailure {
                task_id: task.id,
                trigger,
                error: detail.unwrap_or_else(|| reason.as_str().to_owned()),
            });
            write_doc_diff(tx, cid, &live_doc_spec(), &live)
        }
    }
}

pub fn make_scheduler_terminal_cleanup(
    settings: HarnessSettings,
    resolve_hooks: ResolveHooksFn,
    run_end_dispatcher: Arc<dyn RunEndPort>,
) -> TerminalCleanupFn {
    Arc::new(move |tx, task, outcome| {
        cleanup_scheduler_terminal_inner(
            tx,
            task,
            outcome,
            &TerminalCleanupContext {
                settings: &settings,
                resolve_hooks: Some(&resolve_hooks),
                run_end_dispatcher: Some(&run_end_dispatcher),
            },
        )
    })
}

pub fn cleanup_scheduler_terminal(
    tx: &mut WriteTx<'_>,
    task: &TaskRecord,
    outcome: &TaskOutcome,
) -> Result<(), SessionError> {
    let default_settings = HarnessSettings::default();
    cleanup_scheduler_terminal_inner(
        tx,
        task,
        outcome,
        &TerminalCleanupContext {
            settings: &default_settings,
            resolve_hooks: None,
            run_end_dispatcher: None,
        },
    )
}

pub fn is_tool_abandon_exempt(rec: &TaskRecord, by_id: &BTreeMap<TaskId, TaskRecord>) -> bool {
    let Some(owner_id) = rec.owner_task_id else {
        return false;
    };
    let Some(owner) = by_id.get(&owner_id) else {
        return false;
    };
    if BuiltinTaskKind::parse(&owner.kind) != Some(BuiltinTaskKind::Tool) {
        return false;
    }
    owner
        .envelope
        .checkpoint()
        .and_then(|cp| ToolCheckpoint::from_json(cp).ok())
        .is_some_and(|cp| cp.is_exempt_from_abandon())
}

#[must_use]
pub fn scheduler_limits_restarts(kind: &str) -> bool {
    BuiltinTaskKind::parse(kind).is_none()
}
