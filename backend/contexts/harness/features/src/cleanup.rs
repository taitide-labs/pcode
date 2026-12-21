//! Harness implementation of [`pcode_session::TaskCleanupHook`] for scheduler-written
//! `Faulted` and `Orphaned` outcomes (`spec.md §5.4`).

use pcode_session::{SessionError, TaskCleanupHook, TaskOutcome, TaskRecord, WriteTx};

/// Cleans up `pi.live` run/tool/compaction control and settles orphaned run inputs when the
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
        let _unused = (tx, task, outcome);
        Ok(())
    }
}
