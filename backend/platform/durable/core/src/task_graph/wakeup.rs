use std::collections::{BTreeMap, BTreeSet};

use crate::{
    ConversationRecord, JoinPolicy, SignalKey, SignalMemoEntry, TaskEnvelopeState, TaskId,
    TaskRecord, TaskStatus, Wake, WakeReason,
};

use super::OwnershipIndex;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SleepWakeup {
    pub reason: WakeReason,
    pub consume_key: Option<SignalKey>,
    pub expire_keys: Vec<SignalKey>,
}

fn has_unconsumed_signal_memo(task: &TaskRecord, signals: &[SignalKey]) -> bool {
    if task.memos.is_empty() {
        return false;
    }
    signals.iter().any(|sig| {
        matches!(
            task.get_signal_memo(sig.signal(), sig.key()),
            Ok(Some(SignalMemoEntry::Value {
                consumed: false,
                ..
            }))
        )
    })
}

pub(crate) fn is_sleep_ready(
    task: &TaskRecord,
    until: Option<u64>,
    signals: &[SignalKey],
    now_ms: u64,
) -> bool {
    has_unconsumed_signal_memo(task, signals) || until.is_some_and(|deadline| now_ms >= deadline)
}

#[must_use]
pub fn evaluate_sleep_wakeup(task: &TaskRecord, now_ms: u64) -> Option<SleepWakeup> {
    let TaskEnvelopeState::Sleeping { until, signals, .. } = &task.envelope else {
        return None;
    };

    if !task.memos.is_empty() {
        for sig in signals {
            if let Ok(Some(SignalMemoEntry::Value {
                consumed: false, ..
            })) = task.get_signal_memo(sig.signal(), sig.key())
            {
                return Some(SleepWakeup {
                    reason: WakeReason::Signal {
                        signal: sig.signal().to_owned(),
                        key: sig.key().to_owned(),
                    },
                    consume_key: Some(sig.clone()),
                    expire_keys: Vec::new(),
                });
            }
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
                    task.get_signal_memo(sig.signal(), sig.key()),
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
                .is_some_and(|t| t.status() == TaskStatus::Terminal)
        })
        .collect();

    let ready = match policy {
        JoinPolicy::Any => on.is_empty() || !ended.is_empty(),
        JoinPolicy::AllSettled | JoinPolicy::FailFast => ended.len() == on.len(),
    };
    ready.then_some(WakeReason::Tasks { ended })
}

fn is_wait_ready(on: &[TaskId], policy: JoinPolicy, by_id: &BTreeMap<TaskId, &TaskRecord>) -> bool {
    let ended_count = on
        .iter()
        .filter(|id| {
            by_id
                .get(id)
                .is_some_and(|t| t.status() == TaskStatus::Terminal)
        })
        .count();
    match policy {
        JoinPolicy::Any => on.is_empty() || ended_count > 0,
        JoinPolicy::AllSettled | JoinPolicy::FailFast => ended_count == on.len(),
    }
}

#[must_use]
pub fn compute_wake(
    tasks: &[TaskRecord],
    conversations: &[ConversationRecord],
    blocked_tasks: &BTreeSet<TaskId>,
    now_ms: u64,
    reconcile_pending: bool,
) -> Wake {
    let index = OwnershipIndex::build(tasks, conversations);
    let mut active = reconcile_pending;
    let mut earliest_at: Option<u64> = None;

    for task in tasks {
        match task.status() {
            TaskStatus::Terminal => continue,
            TaskStatus::Completing => {
                if !active && !index.has_live_descendant(task.id, false) {
                    active = true;
                }
                continue;
            }
            TaskStatus::Pending
            | TaskStatus::Running
            | TaskStatus::Waiting
            | TaskStatus::Sleeping => {}
        }
        if blocked_tasks.contains(&task.id) {
            continue;
        }
        if task.abort_requested {
            if !active && !index.has_live_descendant(task.id, false) {
                active = true;
            }
            continue;
        }

        match &task.envelope {
            TaskEnvelopeState::Pending { .. } | TaskEnvelopeState::Running { .. } => {
                active = true;
            }
            TaskEnvelopeState::Waiting { on, policy, .. } => {
                if !active && is_wait_ready(on, *policy, &index.by_id) {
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
