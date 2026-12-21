//! Pure structured-concurrency ownership traversal, wait-for cycle detection, cascade abort,
//! and wakeup evaluation algorithms (`spec.md §5.4–§5.7`).

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use crate::{
    AbortReason, ConversationId, ConversationRecord, JoinPolicy, SignalKey, SignalMemoEntry,
    TaskEnvelopeData, TaskEnvelopeState, TaskId, TaskRecord, TaskStatus, Wake, WakeReason,
};

/// Result of evaluating whether a `Sleeping` task is currently eligible to wake.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SleepWakeup {
    /// Reason written to `TaskEnvelopeState::Running.wake`.
    pub reason: WakeReason,
    /// Signal key that must be marked `consumed = true` in the reservation commit, if any.
    pub consume_key: Option<SignalKey>,
    /// Signal keys that must be marked `expired = true` when the deadline elapsed.
    pub expire_keys: Vec<SignalKey>,
}

struct OwnershipIndex<'a> {
    by_id: BTreeMap<TaskId, &'a TaskRecord>,
    children_by_task: BTreeMap<TaskId, Vec<&'a TaskRecord>>,
    convs_by_owner_task: BTreeMap<TaskId, Vec<ConversationId>>,
    top_tasks_by_conv: BTreeMap<ConversationId, Vec<&'a TaskRecord>>,
}

impl<'a> OwnershipIndex<'a> {
    fn build(tasks: &'a [TaskRecord], conversations: &'a [ConversationRecord]) -> Self {
        let mut by_id = BTreeMap::new();
        let mut children_by_task: BTreeMap<TaskId, Vec<&'a TaskRecord>> = BTreeMap::new();
        let mut top_tasks_by_conv: BTreeMap<ConversationId, Vec<&'a TaskRecord>> = BTreeMap::new();
        for task in tasks {
            by_id.insert(task.id, task);
            if let Some(owner_id) = task.owner_task_id {
                children_by_task.entry(owner_id).or_default().push(task);
            } else {
                top_tasks_by_conv
                    .entry(task.conversation_id)
                    .or_default()
                    .push(task);
            }
        }
        let mut convs_by_owner_task: BTreeMap<TaskId, Vec<ConversationId>> = BTreeMap::new();
        for conv in conversations {
            if let Some(ref owner) = conv.owner {
                convs_by_owner_task
                    .entry(owner.task_id)
                    .or_default()
                    .push(conv.id);
            }
        }
        Self {
            by_id,
            children_by_task,
            convs_by_owner_task,
            top_tasks_by_conv,
        }
    }

    fn traverse_from_task(&self, root_task_id: TaskId, include_background: bool) -> Vec<TaskId> {
        let mut visited_tasks = BTreeSet::new();
        let mut visited_convs = BTreeSet::new();
        let mut queue = VecDeque::new();
        let mut live = BTreeSet::new();

        visited_tasks.insert(root_task_id);
        queue.push_back(root_task_id);

        while let Some(cur_id) = queue.pop_front() {
            if let Some(children) = self.children_by_task.get(&cur_id) {
                for child in children {
                    if !include_background && child.background {
                        continue;
                    }
                    if visited_tasks.insert(child.id) {
                        if child.status != TaskStatus::Terminal {
                            live.insert(child.id);
                        }
                        queue.push_back(child.id);
                    }
                }
            }
            if let Some(owned_convs) = self.convs_by_owner_task.get(&cur_id) {
                for conv_id in owned_convs {
                    if !visited_convs.insert(*conv_id) {
                        continue;
                    }
                    if let Some(top_tasks) = self.top_tasks_by_conv.get(conv_id) {
                        for task in top_tasks {
                            if !include_background && task.background {
                                continue;
                            }
                            if visited_tasks.insert(task.id) {
                                if task.status != TaskStatus::Terminal {
                                    live.insert(task.id);
                                }
                                queue.push_back(task.id);
                            }
                        }
                    }
                }
            }
        }
        live.into_iter().collect()
    }
}

/// Returns all live ordinary owned task IDs below `owner_task_id` (skipping background boundaries).
#[must_use]
pub fn ordinary_owned_live_tasks(
    owner_task_id: TaskId,
    tasks: &[TaskRecord],
    conversations: &[ConversationRecord],
) -> Vec<TaskId> {
    let index = OwnershipIndex::build(tasks, conversations);
    index.traverse_from_task(owner_task_id, false)
}

/// Returns true if `owner_task_id` still has any live ordinary owned work below it (`session:INV-08`).
#[must_use]
pub fn has_live_ordinary_owned_work(
    owner_task_id: TaskId,
    tasks: &[TaskRecord],
    conversations: &[ConversationRecord],
) -> bool {
    !ordinary_owned_live_tasks(owner_task_id, tasks, conversations).is_empty()
}

/// Returns live task IDs reachable from `conversation_id` via ordinary (or full background) traversal.
#[must_use]
pub fn ordinary_conversation_live_tasks(
    conversation_id: ConversationId,
    include_background: bool,
    tasks: &[TaskRecord],
    conversations: &[ConversationRecord],
) -> Vec<TaskId> {
    let index = OwnershipIndex::build(tasks, conversations);
    let mut live = BTreeSet::new();
    if let Some(top_tasks) = index.top_tasks_by_conv.get(&conversation_id) {
        for task in top_tasks {
            if !include_background && task.background {
                continue;
            }
            if task.status != TaskStatus::Terminal {
                live.insert(task.id);
            }
            for descendant in index.traverse_from_task(task.id, include_background) {
                live.insert(descendant);
            }
        }
    }
    live.into_iter().collect()
}

fn find_path_to_target(
    start: TaskId,
    target: TaskId,
    edges: &BTreeMap<TaskId, Vec<TaskId>>,
    visited: &mut BTreeSet<TaskId>,
    path: &mut Vec<TaskId>,
) -> bool {
    path.push(start);
    if start == target {
        return true;
    }
    if !visited.insert(start) {
        path.pop();
        return false;
    }
    if let Some(neighbors) = edges.get(&start) {
        for next in neighbors {
            if find_path_to_target(*next, target, edges, visited, path) {
                return true;
            }
        }
    }
    path.pop();
    false
}

/// Detects whether adding a durable wait from `waiting_task_id` on `on` closes a wait-for cycle (`session:INV-08`).
///
/// Follows both durable `waiting.on` edges (for non-abort-marked tasks) and live ordinary owned-work edges.
#[must_use]
pub fn detect_wait_cycle(
    waiting_task_id: TaskId,
    on: &[TaskId],
    tasks: &[TaskRecord],
    conversations: &[ConversationRecord],
) -> Option<Vec<TaskId>> {
    let index = OwnershipIndex::build(tasks, conversations);
    let mut edges: BTreeMap<TaskId, Vec<TaskId>> = BTreeMap::new();

    for task in tasks {
        if task.status == TaskStatus::Terminal {
            continue;
        }
        let mut out = index.traverse_from_task(task.id, false);
        if !task.abort_requested
            && let Ok(env) = TaskEnvelopeData::from_record(task)
            && let TaskEnvelopeState::Waiting {
                on: existing_on, ..
            } = env.state
        {
            out.extend(existing_on);
        }
        edges.insert(task.id, out);
    }

    for &target in on {
        let mut visited = BTreeSet::new();
        let mut path = vec![waiting_task_id];
        if find_path_to_target(target, waiting_task_id, &edges, &mut visited, &mut path) {
            return Some(path);
        }
    }
    None
}

fn task_cancellation_intent(task: &TaskRecord) -> Option<Option<AbortReason>> {
    if task.status == TaskStatus::Terminal {
        return None;
    }
    let env = TaskEnvelopeData::from_record(task).ok();
    let held_non_completed = env
        .as_ref()
        .and_then(|e| e.state.outcome())
        .is_some_and(|outcome| !outcome.is_completed());
    if held_non_completed {
        return Some(None);
    }
    if task.abort_requested {
        let reason = env.and_then(|e| e.abort_reason);
        return Some(reason);
    }
    None
}

/// Derives live non-background tasks that must receive an abort mark from cancelled live owners (`spec.md §5.4`).
#[must_use]
pub fn derive_cascade_marks(
    tasks: &[TaskRecord],
    conversations: &[ConversationRecord],
) -> Vec<(TaskId, Option<AbortReason>)> {
    let index = OwnershipIndex::build(tasks, conversations);
    let mut pending_marks: BTreeMap<TaskId, Option<AbortReason>> = BTreeMap::new();

    for task in tasks {
        let Some(intent_reason) = task_cancellation_intent(task) else {
            continue;
        };
        for child_id in index.traverse_from_task(task.id, false) {
            let Some(child) = index.by_id.get(&child_id) else {
                continue;
            };
            if child.status == TaskStatus::Completing || child.status == TaskStatus::Terminal {
                continue;
            }
            let existing_reason = TaskEnvelopeData::from_record(child)
                .ok()
                .and_then(|e| e.abort_reason);
            let needs_mark = !child.abort_requested
                || (existing_reason == Some(AbortReason::Restart) && intent_reason.is_none());
            if !needs_mark {
                continue;
            }
            match pending_marks.get_mut(&child_id) {
                Some(slot) => {
                    if intent_reason.is_none() {
                        *slot = None;
                    }
                }
                None => {
                    pending_marks.insert(child_id, intent_reason);
                }
            }
        }
    }
    pending_marks.into_iter().collect()
}

/// Derives live sibling tasks in `Waiting(FailFast)` groups that must be abort-marked (`spec.md §5.5`).
#[must_use]
pub fn derive_fail_fast_marks(tasks: &[TaskRecord]) -> Vec<TaskId> {
    let by_id: BTreeMap<TaskId, &TaskRecord> = tasks.iter().map(|t| (t.id, t)).collect();
    let mut to_mark = BTreeSet::new();

    for task in tasks {
        if task.status == TaskStatus::Terminal || task.abort_requested {
            continue;
        }
        let Ok(env) = TaskEnvelopeData::from_record(task) else {
            continue;
        };
        let TaskEnvelopeState::Waiting {
            on,
            policy: JoinPolicy::FailFast,
            ..
        } = env.state
        else {
            continue;
        };

        let triggered = on.iter().any(|target_id| {
            by_id.get(target_id).is_some_and(|target| {
                TaskEnvelopeData::from_record(target)
                    .ok()
                    .and_then(|e| e.state.outcome().cloned())
                    .is_some_and(|outcome| !outcome.is_completed())
            })
        });
        if !triggered {
            continue;
        }

        for target_id in &on {
            if let Some(target) = by_id.get(target_id)
                && !target.abort_requested
                && !matches!(target.status, TaskStatus::Completing | TaskStatus::Terminal)
            {
                to_mark.insert(*target_id);
            }
        }
    }
    to_mark.into_iter().collect()
}

/// Evaluates whether a `Sleeping` task envelope can wake at `now_ms` (`spec.md §5.6–§5.7`).
#[must_use]
pub fn evaluate_sleep_wakeup(envelope: &TaskEnvelopeData, now_ms: u64) -> Option<SleepWakeup> {
    let TaskEnvelopeState::Sleeping { until, signals, .. } = &envelope.state else {
        return None;
    };

    for sig in signals {
        if let Ok(Some(SignalMemoEntry::Value {
            consumed: false, ..
        })) = envelope.get_signal_memo(&sig.signal, &sig.key)
        {
            return Some(SleepWakeup {
                reason: WakeReason::Signal {
                    signal: sig.signal.clone(),
                    key: sig.key.clone(),
                },
                consume_key: Some(sig.clone()),
                expire_keys: Vec::new(),
            });
        }
    }

    if let Some(deadline) = until
        && now_ms >= *deadline
    {
        if signals.is_empty() {
            return Some(SleepWakeup {
                reason: WakeReason::Time,
                consume_key: None,
                expire_keys: Vec::new(),
            });
        }
        let expire_keys: Vec<SignalKey> = signals
            .iter()
            .filter(|sig| {
                !matches!(
                    envelope.get_signal_memo(&sig.signal, &sig.key),
                    Ok(Some(SignalMemoEntry::Value { .. }))
                )
            })
            .cloned()
            .collect();
        return Some(SleepWakeup {
            reason: WakeReason::Expired,
            consume_key: None,
            expire_keys,
        });
    }

    None
}

/// Evaluates whether a `Waiting` task with `(on, policy)` can resume given committed `tasks`.
#[must_use]
pub fn evaluate_wait_wakeup(
    on: &[TaskId],
    policy: JoinPolicy,
    tasks: &[TaskRecord],
) -> Option<WakeReason> {
    let by_id: BTreeMap<TaskId, &TaskRecord> = tasks.iter().map(|t| (t.id, t)).collect();
    let ended: Vec<TaskId> = on
        .iter()
        .copied()
        .filter(|id| {
            by_id
                .get(id)
                .is_some_and(|t| t.status == TaskStatus::Terminal)
        })
        .collect();

    let ready = match policy {
        JoinPolicy::Any => on.is_empty() || !ended.is_empty(),
        JoinPolicy::AllSettled | JoinPolicy::FailFast => ended.len() == on.len(),
    };
    if ready {
        Some(WakeReason::Tasks { ended })
    } else {
        None
    }
}

/// Computes host [`Wake`] (`{ active, at }`) from current durable task states (`spec.md §5.6`).
#[must_use]
pub fn compute_wake(
    tasks: &[TaskRecord],
    conversations: &[ConversationRecord],
    blocked_tasks: &BTreeSet<TaskId>,
    now_ms: u64,
    reconcile_pending: bool,
) -> Wake {
    let mut active = reconcile_pending;
    let mut earliest_at: Option<u64> = None;

    for task in tasks {
        if task.status == TaskStatus::Terminal {
            continue;
        }
        if task.status == TaskStatus::Completing {
            if !has_live_ordinary_owned_work(task.id, tasks, conversations) {
                active = true;
            }
            continue;
        }
        if blocked_tasks.contains(&task.id) {
            continue;
        }
        if task.abort_requested {
            if !has_live_ordinary_owned_work(task.id, tasks, conversations) {
                active = true;
            }
            continue;
        }

        let Ok(env) = TaskEnvelopeData::from_record(task) else {
            continue;
        };
        match &env.state {
            TaskEnvelopeState::Pending { .. } | TaskEnvelopeState::Running { .. } => {
                active = true;
            }
            TaskEnvelopeState::Waiting { on, policy, .. } => {
                if evaluate_wait_wakeup(on, *policy, tasks).is_some() {
                    active = true;
                }
            }
            TaskEnvelopeState::Sleeping { until, .. } => {
                if evaluate_sleep_wakeup(&env, now_ms).is_some() {
                    active = true;
                } else if let Some(deadline) = until
                    && *deadline > now_ms
                {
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
