use std::collections::BTreeSet;
use std::sync::Arc;

use crate::{AbortReason, TaskEnvelopeState, TaskId, TaskOutcome, TaskRecord, TaskStatus};

use super::ActiveTaskGraph;

impl ActiveTaskGraph {
    pub fn update_task_envelope(
        &mut self,
        task_id: TaskId,
        envelope: TaskEnvelopeState,
        ended_at: Option<u64>,
    ) -> Option<TaskRecord> {
        if envelope.status() == TaskStatus::Terminal {
            let mut rec = self.active_tasks.remove(&task_id)?;
            let old_owner = (!rec.background)
                .then(|| self.direct_owner_task(&rec))
                .flatten();
            let non_completed = envelope
                .outcome()
                .is_some_and(|outcome| !outcome.is_completed());
            rec.envelope = envelope;
            if let Some(ts) = ended_at {
                rec.ended_at = Some(ts);
            }
            if self.live_owned_count.contains_key(&task_id) {
                self.recompute_owned_counts();
            } else if let Some(owner) = old_owner {
                self.decrement_ancestor_counts(owner);
            }
            if non_completed && self.is_referenced_by_fail_fast_waiter(task_id) {
                self.failed_terminal_wait_targets.insert(task_id);
            }
            self.prune_failed_terminal_wait_targets();
            return Some(rec);
        }

        let updated = {
            let rec = self.active_tasks.get_mut(&task_id)?;
            rec.envelope = envelope;
            if let Some(ts) = ended_at {
                rec.ended_at = Some(ts);
            }
            rec.clone()
        };
        self.prune_failed_terminal_wait_targets();
        Some(updated)
    }

    pub fn mark_task_abort(
        &mut self,
        task_id: TaskId,
        abort_reason: Option<AbortReason>,
        reset_restarts: bool,
    ) -> Option<TaskRecord> {
        let updated = {
            let rec = self.active_tasks.get_mut(&task_id)?;
            rec.abort_requested = true;
            rec.abort_reason = abort_reason;
            if reset_restarts {
                rec.restarts = 0;
            }
            rec.clone()
        };
        self.prune_failed_terminal_wait_targets();
        Some(updated)
    }

    pub fn apply_task_outcome(
        &mut self,
        task_id: TaskId,
        outcome: TaskOutcome,
        now_ms: u64,
    ) -> Option<TaskRecord> {
        if !self.active_tasks.contains_key(&task_id) {
            return None;
        }
        if self.has_live_ordinary_owned_work(task_id) {
            let updated = {
                let rec = self.active_tasks.get_mut(&task_id)?;
                rec.memos = Arc::default();
                rec.envelope = TaskEnvelopeState::Completing { outcome };
                rec.clone()
            };
            self.prune_failed_terminal_wait_targets();
            return Some(updated);
        }

        let mut rec = self.active_tasks.remove(&task_id)?;
        let old_owner = (!rec.background)
            .then(|| self.direct_owner_task(&rec))
            .flatten();
        let non_completed = !outcome.is_completed();
        rec.memos = Arc::default();
        rec.envelope = TaskEnvelopeState::Terminal { outcome };
        rec.ended_at = Some(now_ms);
        if let Some(owner) = old_owner {
            self.decrement_ancestor_counts(owner);
        }
        if non_completed && self.is_referenced_by_fail_fast_waiter(task_id) {
            self.failed_terminal_wait_targets.insert(task_id);
        }
        self.prune_failed_terminal_wait_targets();
        Some(rec)
    }

    pub fn drain_completing_ancestors(
        &mut self,
        completed_task: &TaskRecord,
        now_ms: u64,
    ) -> Vec<TaskRecord> {
        if completed_task.background {
            return Vec::new();
        }
        let mut drained = Vec::new();
        let mut visited = BTreeSet::new();
        let mut cur = self.direct_owner_task(completed_task);

        while let Some(owner_id) = cur {
            if !visited.insert(owner_id) {
                break;
            }
            let Some(owner_rec) = self.active_tasks.get(&owner_id) else {
                break;
            };
            let next_owner = self.direct_owner_task(owner_rec);
            if let Some(finalized) = self.finalize_completing_task(owner_id, now_ms) {
                drained.push(finalized);
            }
            cur = next_owner;
        }

        if !drained.is_empty() {
            self.prune_failed_terminal_wait_targets();
        }
        drained
    }

    pub fn drain_completing_tasks(&mut self, now_ms: u64) -> Vec<TaskRecord> {
        let mut queue: BTreeSet<TaskId> = self.drainable_completing_tasks().into_iter().collect();
        let mut drained = Vec::new();

        while let Some(task_id) = queue.pop_first() {
            let Some(rec) = self.finalize_completing_task(task_id, now_ms) else {
                continue;
            };
            let start_owner = (!rec.background)
                .then(|| self.direct_owner_task(&rec))
                .flatten();
            drained.push(rec);
            self.enqueue_drainable_ancestors(start_owner, &mut queue);
        }

        if !drained.is_empty() {
            self.prune_failed_terminal_wait_targets();
        }
        drained
    }

    fn finalize_completing_task(&mut self, task_id: TaskId, now_ms: u64) -> Option<TaskRecord> {
        let can_finalize = self.active_tasks.get(&task_id).is_some_and(|rec| {
            rec.status() == TaskStatus::Completing && !self.has_live_ordinary_owned_work(task_id)
        });
        if !can_finalize {
            return None;
        }
        let mut rec = self.active_tasks.remove(&task_id)?;
        let old_owner = (!rec.background)
            .then(|| self.direct_owner_task(&rec))
            .flatten();
        let TaskEnvelopeState::Completing { outcome } = rec.envelope else {
            self.active_tasks.insert(task_id, rec);
            return None;
        };
        let non_completed = !outcome.is_completed();
        rec.memos = Arc::default();
        rec.envelope = TaskEnvelopeState::Terminal { outcome };
        rec.ended_at = Some(now_ms);
        if let Some(owner) = old_owner {
            self.decrement_ancestor_counts(owner);
        }
        if non_completed && self.is_referenced_by_fail_fast_waiter(task_id) {
            self.failed_terminal_wait_targets.insert(task_id);
        }
        Some(rec)
    }

    fn enqueue_drainable_ancestors(
        &self,
        start_owner: Option<TaskId>,
        queue: &mut BTreeSet<TaskId>,
    ) {
        let mut visited = BTreeSet::new();
        let mut cur = start_owner;
        while let Some(owner_id) = cur {
            if !visited.insert(owner_id) {
                break;
            }
            let Some(owner_rec) = self.active_tasks.get(&owner_id) else {
                break;
            };
            if owner_rec.status() == TaskStatus::Completing
                && !self.has_live_ordinary_owned_work(owner_id)
            {
                queue.insert(owner_id);
            }
            cur = self.direct_owner_task(owner_rec);
        }
    }
}
