use pcode_durable_engine::{
    SessionError, SubmissionStatus, TaskEnvelopeData, TaskId, TaskOutcome, TaskRecord, WriteTx,
};
use pcode_harness_domain::{
    BuiltinTaskKind, CompactionFailure, CompactionTaskInput, DOC_LIVE, LiveState, RunFailure,
    RunStage, ToolCheckpoint, ToolSlotStatus, live_doc_spec,
};
use pcode_harness_public::{CompactionReason, RunFailureReason};
use std::collections::BTreeMap;

use crate::shared::doc_ops::{
    convert_partial_stream_in_tx, read_candidate_doc_typed, settle_submission, write_doc_diff,
};

fn classify_outcome(outcome: &TaskOutcome) -> Option<(RunFailureReason, Option<String>)> {
    match outcome {
        TaskOutcome::Faulted { error } => {
            let is_restart_limit = error
                .detail
                .as_ref()
                .and_then(|d| d.get("reason"))
                .and_then(pcode_delta::JsonValue::as_str)
                == Some("restart_limit");
            let reason = if is_restart_limit {
                RunFailureReason::RestartLimit
            } else {
                RunFailureReason::Faulted
            };
            Some((reason, Some(error.message.clone())))
        }
        TaskOutcome::Orphaned { reason } => {
            Some((RunFailureReason::Orphaned, Some(reason.clone())))
        }
        TaskOutcome::Completed { .. }
        | TaskOutcome::Failed { .. }
        | TaskOutcome::Aborted { .. }
        | _ => None,
    }
}

pub fn cleanup_scheduler_terminal(
    tx: &mut WriteTx<'_>,
    task: &TaskRecord,
    outcome: &TaskOutcome,
) -> Result<(), SessionError> {
    let Some(builtin_kind) = BuiltinTaskKind::parse(&task.kind) else {
        return Ok(());
    };
    let Some((reason, detail)) = classify_outcome(outcome) else {
        return Ok(());
    };
    let cid = task.conversation_id;
    let mut live: LiveState = read_candidate_doc_typed(tx, cid, DOC_LIVE)?;
    let now_ms = task.ended_at.unwrap_or(0);

    match builtin_kind {
        BuiltinTaskKind::Generation => {
            if live.run.as_ref().is_some_and(|r| r.task_id == task.id)
                && let Some(run) = live.run.take()
            {
                let _partial_eid =
                    convert_partial_stream_in_tx(tx, cid, task.id, &mut live, detail.clone())?;
                let inputs = run.inputs.clone();
                match run.stage {
                    RunStage::Yielding { answer } => {
                        for sid in run.inputs {
                            if let Some(sub) = tx.read_candidate_submission(sid)? {
                                settle_submission(
                                    tx,
                                    sub,
                                    SubmissionStatus::Done,
                                    Some(answer),
                                    None,
                                    now_ms,
                                )?;
                            }
                        }
                    }
                    RunStage::Active | RunStage::AfterRun => {
                        for sid in run.inputs {
                            if let Some(sub) = tx.read_candidate_submission(sid)? {
                                settle_submission(
                                    tx,
                                    sub,
                                    SubmissionStatus::Unanswered,
                                    None,
                                    Some(reason.as_str()),
                                    now_ms,
                                )?;
                            }
                        }
                        if run.stage == RunStage::Active {
                            live.run_failure = Some(RunFailure {
                                task_id: task.id,
                                inputs,
                                reason,
                                detail,
                                first_entry: run.first_entry,
                            });
                        }
                    }
                }
                live.generation_message = None;
                live.tools.clear();
                live.nested_tools.clear();
                write_doc_diff(tx, cid, &live_doc_spec(), &live)?;
            }
        }
        BuiltinTaskKind::Tool => {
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
        }
        BuiltinTaskKind::Compaction => {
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
            write_doc_diff(tx, cid, &live_doc_spec(), &live)?;
        }
    }
    Ok(())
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
    let Ok(owner_env) = TaskEnvelopeData::from_record(owner) else {
        return false;
    };
    owner_env
        .state
        .checkpoint()
        .and_then(|cp| ToolCheckpoint::from_json(cp).ok())
        .is_some_and(|cp| cp.is_exempt_from_abandon())
}

#[must_use]
pub fn scheduler_limits_restarts(kind: &str) -> bool {
    BuiltinTaskKind::parse(kind).is_none()
}
