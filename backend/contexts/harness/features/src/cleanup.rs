//! Harness implementation of [`pcode_session::TaskCleanupHook`] for scheduler-written
//! `Faulted` and `Orphaned` outcomes (`spec.md §5.4`, `suspendable/spec.md §6`).

use pcode_harness_domain::{
    CompactionFailure, CompactionTaskInput, DOC_LIVE, LiveState, RunFailure, TASK_COMPACTION,
    TASK_GENERATION, TASK_TOOL, ToolSlotStatus, live_doc_spec,
};
use pcode_harness_public::{CompactionReason, RunFailureReason};
use pcode_session::{
    SessionError, SubmissionStatus, TaskCleanupHook, TaskOutcome, TaskRecord, WriteTx,
};

use crate::doc_ops::{read_candidate_doc_typed, settle_submission, write_doc_diff};

/// Cleans up `pi.live` run/tool/compaction control and settles active run submissions when the
/// scheduler faults or orphans a built-in Harness task.
#[derive(Debug, Default)]
pub struct HarnessCleanupHook;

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
        | TaskOutcome::Aborted { .. } => None,
    }
}

impl TaskCleanupHook for HarnessCleanupHook {
    fn on_scheduler_terminal(
        &self,
        tx: &mut WriteTx<'_>,
        task: &TaskRecord,
        outcome: &TaskOutcome,
    ) -> Result<(), SessionError> {
        if !matches!(
            task.kind.as_str(),
            TASK_GENERATION | TASK_TOOL | TASK_COMPACTION
        ) {
            return Ok(());
        }
        let Some((reason, detail)) = classify_outcome(outcome) else {
            return Ok(());
        };
        let cid = task.conversation_id;
        let mut live: LiveState = read_candidate_doc_typed(tx, cid, DOC_LIVE)?;
        let now_ms = task.ended_at.unwrap_or(0);

        if task.kind == TASK_GENERATION {
            if live.run.as_ref().is_some_and(|r| r.task_id == task.id)
                && let Some(run) = live.run.take()
            {
                let inputs = run.inputs.clone();
                if let Some(answer_eid) = run.yield_answer {
                    for sid in run.inputs {
                        if let Some(sub) = tx.read_candidate_submission(sid)? {
                            settle_submission(
                                tx,
                                sub,
                                SubmissionStatus::Done,
                                Some(answer_eid),
                                None,
                                now_ms,
                            )?;
                        }
                    }
                } else {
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
                    if !run.after_run {
                        live.run_failure = Some(RunFailure {
                            task_id: task.id,
                            inputs,
                            reason,
                            detail,
                            first_entry: run.first_entry,
                        });
                    }
                }
                live.generation_message = None;
                live.tools.clear();
                write_doc_diff(tx, cid, &live_doc_spec(), &live)?;
            }
        } else if task.kind == TASK_TOOL {
            let mut changed = false;
            for slot in &mut live.tools {
                if slot.task_id == Some(task.id) {
                    slot.status = ToolSlotStatus::Done;
                    changed = true;
                }
            }
            if changed {
                write_doc_diff(tx, cid, &live_doc_spec(), &live)?;
            }
        } else if task.kind == TASK_COMPACTION {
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
        Ok(())
    }
}
