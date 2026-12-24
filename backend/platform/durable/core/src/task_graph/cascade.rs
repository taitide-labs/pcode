use std::collections::{BTreeMap, BTreeSet};

use crate::{
    AbortReason, ConversationRecord, JoinPolicy, TaskEnvelopeState, TaskId, TaskRecord, TaskStatus,
};

use super::OwnershipIndex;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CancellationIntent {
    None,
    Unspecified,
    Reason(AbortReason),
}

fn task_cancellation_intent(task: &TaskRecord) -> CancellationIntent {
    if task.status() == TaskStatus::Terminal {
        return CancellationIntent::None;
    }
    let held_non_completed = task
        .envelope
        .outcome()
        .is_some_and(|outcome| !outcome.is_completed());
    if task.abort_requested || held_non_completed {
        return match task.abort_reason {
            Some(reason) => CancellationIntent::Reason(reason),
            None => CancellationIntent::Unspecified,
        };
    }
    CancellationIntent::None
}

pub(crate) fn derive_cascade_marks_from_refs<'a>(
    tasks: impl IntoIterator<Item = &'a TaskRecord>,
    conversations: impl IntoIterator<Item = &'a ConversationRecord>,
) -> Vec<(TaskId, Option<AbortReason>)> {
    let task_list: Vec<&'a TaskRecord> = tasks.into_iter().collect();
    let index = OwnershipIndex::from_refs(task_list.iter().copied(), conversations);
    let mut best: BTreeMap<TaskId, (usize, Option<AbortReason>)> = BTreeMap::new();

    for task in task_list {
        let intent_reason = match task_cancellation_intent(task) {
            CancellationIntent::None => continue,
            CancellationIntent::Unspecified => None,
            CancellationIntent::Reason(reason) => Some(reason),
        };
        for (child_id, depth) in index.traverse_from_task_with_depth(task.id, false) {
            let Some(child) = index.by_id.get(&child_id) else {
                continue;
            };
            if matches!(
                child.status(),
                TaskStatus::Completing | TaskStatus::Terminal
            ) {
                continue;
            }
            match best.get_mut(&child_id) {
                Some((best_depth, best_reason)) => {
                    if depth < *best_depth {
                        *best_depth = depth;
                        *best_reason = intent_reason;
                    }
                }
                None => {
                    best.insert(child_id, (depth, intent_reason));
                }
            }
        }
    }

    best.into_iter()
        .filter_map(|(child_id, (_, reason))| {
            let child = index.by_id.get(&child_id)?;
            let needs_mark = !child.abort_requested
                || (child.abort_reason == Some(AbortReason::Restart) && reason.is_none());
            needs_mark.then_some((child_id, reason))
        })
        .collect()
}

#[must_use]
pub fn derive_cascade_marks(
    tasks: &[TaskRecord],
    conversations: &[ConversationRecord],
) -> Vec<(TaskId, Option<AbortReason>)> {
    derive_cascade_marks_from_refs(tasks.iter(), conversations.iter())
}

#[must_use]
pub fn derive_fail_fast_marks(tasks: &[TaskRecord]) -> Vec<TaskId> {
    let by_id: BTreeMap<TaskId, &TaskRecord> = tasks.iter().map(|t| (t.id, t)).collect();
    let mut to_mark = BTreeSet::new();

    for task in tasks {
        if task.status() == TaskStatus::Terminal || task.abort_requested {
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
            by_id.get(target_id).is_some_and(|target| {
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
            if let Some(target) = by_id.get(target_id)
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
