//! Harness implementation of [`pcode_session::TaskCleanupHook`] for scheduler-written
//! `Faulted` and `Orphaned` outcomes (`spec.md §5.4`, `suspendable/spec.md §6`).

use pcode_delta::JsonValue;
use pcode_harness_domain::{
    CompactionFailure, DOC_LIVE, LiveState, RunFailure, TASK_COMPACTION, TASK_GENERATION,
    TASK_TOOL, ToolSlotStatus, live_doc_spec,
};
use pcode_session::{
    SessionError, SubmissionStatus, TaskCleanupHook, TaskOutcome, TaskRecord, WriteTx,
};

use crate::doc_ops::{conv_doc_addr, replace_doc_typed, settle_submission};

/// Cleans up `pi.live` run/tool/compaction control and settles active run submissions when the
/// scheduler faults or orphans a built-in Harness task.
#[derive(Debug, Default)]
pub struct HarnessCleanupHook;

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
        let addr = conv_doc_addr(task.conversation_id, DOC_LIVE);
        let Some(live_obj) = tx.read_candidate_doc(&addr)? else {
            return Ok(());
        };
        let mut live: LiveState =
            serde_json::from_value(JsonValue::Object(live_obj)).unwrap_or_default();

        let (reason, detail) = match outcome {
            TaskOutcome::Faulted { error } => ("faulted".to_owned(), Some(error.message.clone())),
            TaskOutcome::Orphaned { reason } => (reason.clone(), Some(reason.clone())),
            TaskOutcome::Completed { .. }
            | TaskOutcome::Failed { .. }
            | TaskOutcome::Aborted { .. } => return Ok(()),
        };
        let now_ms = task.ended_at.unwrap_or(0);

        if task.kind == TASK_GENERATION {
            if live.run.as_ref().is_some_and(|r| r.task_id == task.id)
                && let Some(run) = live.run.take()
            {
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
                                Some(&reason),
                                now_ms,
                            )?;
                        }
                    }
                    if !run.after_run {
                        live.run_failure = Some(RunFailure { reason, detail });
                    }
                }
                live.generation_message = None;
                live.tools.clear();
                replace_doc_typed(tx, task.conversation_id, &live_doc_spec(), &live)?;
            }
        } else if task.kind == TASK_TOOL {
            let mut changed = false;
            for slot in &mut live.tools {
                if slot.task_id == task.id {
                    slot.status = ToolSlotStatus::Done;
                    changed = true;
                }
            }
            if changed {
                replace_doc_typed(tx, task.conversation_id, &live_doc_spec(), &live)?;
            }
        } else if task.kind == TASK_COMPACTION {
            live.compactions.retain(|&id| id != task.id);
            live.compaction_failure = Some(CompactionFailure {
                reason: reason.clone(),
                detail: detail.unwrap_or(reason),
            });
            replace_doc_typed(tx, task.conversation_id, &live_doc_spec(), &live)?;
        }
        Ok(())
    }
}
