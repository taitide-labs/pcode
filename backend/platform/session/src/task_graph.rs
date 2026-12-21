//! Pure structured-concurrency ownership traversal, wait-for cycle detection, cascade abort,
//! and wakeup evaluation algorithms (`spec.md §5.4–§5.7`).

use std::collections::BTreeSet;

use crate::{
    AbortReason, ConversationId, ConversationRecord, JoinPolicy, SignalKey, TaskEnvelopeData,
    TaskId, TaskRecord, Wake, WakeReason,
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

/// Returns all live ordinary owned task IDs below `owner_task_id` (skipping background boundaries).
#[must_use]
pub fn ordinary_owned_live_tasks(
    owner_task_id: TaskId,
    tasks: &[TaskRecord],
    conversations: &[ConversationRecord],
) -> Vec<TaskId> {
    let _ = (owner_task_id, tasks, conversations);
    Vec::new()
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
    let _ = (conversation_id, include_background, tasks, conversations);
    Vec::new()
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
    let _ = (waiting_task_id, on, tasks, conversations);
    None
}

/// Derives live non-background tasks that must receive an abort mark from cancelled live owners (`spec.md §5.4`).
#[must_use]
pub fn derive_cascade_marks(
    tasks: &[TaskRecord],
    conversations: &[ConversationRecord],
) -> Vec<(TaskId, Option<AbortReason>)> {
    let _ = (tasks, conversations);
    Vec::new()
}

/// Derives live sibling tasks in `Waiting(FailFast)` groups that must be abort-marked (`spec.md §5.5`).
#[must_use]
pub fn derive_fail_fast_marks(tasks: &[TaskRecord]) -> Vec<TaskId> {
    let _ = tasks;
    Vec::new()
}

/// Evaluates whether a `Sleeping` task envelope can wake at `now_ms` (`spec.md §5.6–§5.7`).
#[must_use]
pub fn evaluate_sleep_wakeup(envelope: &TaskEnvelopeData, now_ms: u64) -> Option<SleepWakeup> {
    let _ = (envelope, now_ms);
    None
}

/// Evaluates whether a `Waiting` task with `(on, policy)` can resume given committed `tasks`.
#[must_use]
pub fn evaluate_wait_wakeup(
    on: &[TaskId],
    policy: JoinPolicy,
    tasks: &[TaskRecord],
) -> Option<WakeReason> {
    let _ = (on, policy, tasks);
    None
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
    let _ = (
        tasks,
        conversations,
        blocked_tasks,
        now_ms,
        reconcile_pending,
    );
    Wake::default()
}
