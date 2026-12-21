//! Harness implementation of [`pcode_session::TaskCleanupHook`] for scheduler-written
//! `Faulted` and `Orphaned` outcomes (`spec.md §5.4`).

use pcode_harness_domain::{
    DOC_LIVE, LiveState, RunFailure, TASK_COMPACTION, TASK_GENERATION, TASK_TOOL, ToolSlotStatus,
    live_doc_spec,
};
use pcode_session::{SessionError, TaskCleanupHook, TaskOutcome, TaskRecord, WriteTx};

use crate::doc_ops::{conv_doc_addr, replace_doc_typed};

/// Cleans up `pi.live` run/tool/compaction control when the scheduler faults or orphans a built-in task.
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
        let Some(live_doc_id) = tx.find_doc_id(&addr)? else {
            return Ok(());
        };
        let (reason, detail) = match outcome {
            TaskOutcome::Faulted { error } => ("faulted".to_owned(), Some(error.message.clone())),
            TaskOutcome::Orphaned { reason } => (reason.clone(), Some(reason.clone())),
            TaskOutcome::Completed { .. }
            | TaskOutcome::Failed { .. }
            | TaskOutcome::Aborted { .. } => return Ok(()),
        };
        let _id_checked = live_doc_id;
        let mut live = LiveState::default();
        if task.kind == TASK_GENERATION {
            live.run = None;
            live.generation_message = None;
            live.tools.clear();
            live.run_failure = Some(RunFailure { reason, detail });
            replace_doc_typed(tx, task.conversation_id, &live_doc_spec(), &live)?;
        } else if task.kind == TASK_TOOL {
            let tid = task.id;
            tx.change_doc(live_doc_id, &live_doc_spec(), move |c| {
                if let Some(arr) = c
                    .state_mut()
                    .get_mut("tools")
                    .and_then(serde_json::Value::as_array_mut)
                {
                    for slot in arr {
                        if slot.get("taskId").and_then(serde_json::Value::as_u64) == Some(tid.get())
                            && let Some(obj) = slot.as_object_mut()
                            && let Ok(done) = serde_json::to_value(ToolSlotStatus::Done)
                        {
                            obj.insert("status".to_owned(), done);
                        }
                    }
                }
                Ok(())
            })?;
        }
        Ok(())
    }
}
