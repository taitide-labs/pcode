use std::collections::BTreeSet;

use crate::task_graph::{
    derive_cascade_marks_from_refs, detect_wait_cycle_from_refs, is_sleep_ready,
};
use crate::{AbortReason, JoinPolicy, TaskEnvelopeState, TaskId, TaskStatus, Wake, WakeReason};

use super::ActiveTaskGraph;

impl ActiveTaskGraph {
    #[must_use]
    pub fn evaluate_wait_wakeup(&self, on: &[TaskId], policy: JoinPolicy) -> Option<WakeReason> {
        let ended: Vec<TaskId> = on
            .iter()
            .copied()
            .filter(|id| !self.active_tasks.contains_key(id))
            .collect();
        let ready = match policy {
            JoinPolicy::Any => on.is_empty() || !ended.is_empty(),
            JoinPolicy::AllSettled | JoinPolicy::FailFast => ended.len() == on.len(),
        };
        ready.then_some(WakeReason::Tasks { ended })
    }

    #[must_use]
    pub fn derive_cascade_marks(&self) -> Vec<(TaskId, Option<AbortReason>)> {
        derive_cascade_marks_from_refs(self.active_tasks.values(), self.conversations.values())
    }

    #[must_use]
    pub fn detect_wait_cycle(&self, waiting_task_id: TaskId, on: &[TaskId]) -> Option<Vec<TaskId>> {
        detect_wait_cycle_from_refs(
            waiting_task_id,
            on,
            self.active_tasks.values(),
            self.conversations.values(),
        )
    }

    #[must_use]
    pub fn derive_fail_fast_marks(&self) -> Vec<TaskId> {
        let mut to_mark = BTreeSet::new();
        for task in self.active_tasks.values() {
            if task.abort_requested {
                continue;
            }
            let TaskEnvelopeState::Waiting {
                on,
                policy: JoinPolicy::FailFast,
                ..
            } = &task.envelope
            else {
                continue;
            };
            let triggered = on.iter().any(|target_id| {
                self.failed_terminal_wait_targets.contains(target_id)
                    || self.active_tasks.get(target_id).is_some_and(|target| {
                        target
                            .envelope
                            .outcome()
                            .is_some_and(|outcome| !outcome.is_completed())
                    })
            });
            if !triggered {
                continue;
            }
            for target_id in on {
                if let Some(target) = self.active_tasks.get(target_id)
                    && !target.abort_requested
                    && !matches!(
                        target.status(),
                        TaskStatus::Completing | TaskStatus::Terminal
                    )
                {
                    to_mark.insert(*target_id);
                }
            }
        }
        to_mark.into_iter().collect()
    }

    #[must_use]
    pub fn drainable_completing_tasks(&self) -> Vec<TaskId> {
        self.active_tasks
            .values()
            .filter(|t| {
                t.status() == TaskStatus::Completing && !self.has_live_ordinary_owned_work(t.id)
            })
            .map(|t| t.id)
            .collect()
    }

    #[must_use]
    pub fn needs_reconcile(&self) -> bool {
        if self.active_tasks.values().any(|t| {
            t.status() == TaskStatus::Completing && !self.has_live_ordinary_owned_work(t.id)
        }) {
            return true;
        }
        if !self.derive_fail_fast_marks().is_empty() {
            return true;
        }
        !self.derive_cascade_marks().is_empty()
    }

    #[must_use]
    pub fn compute_wake(
        &self,
        blocked_tasks: &BTreeSet<TaskId>,
        now_ms: u64,
        reconcile_pending: bool,
    ) -> Wake {
        let mut active = reconcile_pending;
        let mut earliest_at: Option<u64> = None;

        for task in self.active_tasks.values() {
            if task.status() == TaskStatus::Completing {
                if !active && !self.has_live_ordinary_owned_work(task.id) {
                    active = true;
                }
                continue;
            }
            if blocked_tasks.contains(&task.id) {
                continue;
            }
            if task.abort_requested {
                if !active && !self.has_live_ordinary_owned_work(task.id) {
                    active = true;
                }
                continue;
            }
            match &task.envelope {
                TaskEnvelopeState::Pending { .. } | TaskEnvelopeState::Running { .. } => {
                    active = true;
                }
                TaskEnvelopeState::Waiting { on, policy, .. } => {
                    if !active && self.evaluate_wait_wakeup(on, *policy).is_some() {
                        active = true;
                    }
                }
                TaskEnvelopeState::Sleeping { until, signals, .. } => {
                    if is_sleep_ready(task, *until, signals, now_ms) {
                        active = true;
                    } else if let Some(deadline) = until {
                        earliest_at = Some(earliest_at.map_or(*deadline, |cur| cur.min(*deadline)));
                    }
                }
                TaskEnvelopeState::Completing { .. } | TaskEnvelopeState::Terminal { .. } => {}
            }
        }

        Wake {
            active,
            at: earliest_at,
        }
    }
}
