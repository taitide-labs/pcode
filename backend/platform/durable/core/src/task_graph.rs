use pcode_delta::JsonValue;
use std::collections::{BTreeMap, BTreeSet, VecDeque};

use crate::{
    AbortReason, ConversationId, ConversationRecord, JoinPolicy, SignalKey, SignalMemoEntry,
    TaskEnvelopeData, TaskEnvelopeState, TaskId, TaskRecord, TaskStatus, Wake, WakeReason,
    signal_memo_key,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SleepWakeup {
    pub reason: WakeReason,
    pub consume_key: Option<SignalKey>,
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

    fn has_live_descendant(&self, root_task_id: TaskId, include_background: bool) -> bool {
        if let Some(children) = self.children_by_task.get(&root_task_id)
            && children
                .iter()
                .any(|c| (include_background || !c.background) && c.status != TaskStatus::Terminal)
        {
            return true;
        }
        let mut visited_tasks = BTreeSet::new();
        let mut visited_convs = BTreeSet::new();
        let mut stack = Vec::new();

        visited_tasks.insert(root_task_id);
        stack.push(root_task_id);

        while let Some(cur_id) = stack.pop() {
            if let Some(children) = self.children_by_task.get(&cur_id) {
                for child in children {
                    if !include_background && child.background {
                        continue;
                    }
                    if visited_tasks.insert(child.id) {
                        if child.status != TaskStatus::Terminal {
                            return true;
                        }
                        stack.push(child.id);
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
                                    return true;
                                }
                                stack.push(task.id);
                            }
                        }
                    }
                }
            }
        }
        false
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

#[must_use]
pub fn ordinary_owned_live_tasks(
    owner_task_id: TaskId,
    tasks: &[TaskRecord],
    conversations: &[ConversationRecord],
) -> Vec<TaskId> {
    let index = OwnershipIndex::build(tasks, conversations);
    index.traverse_from_task(owner_task_id, false)
}

#[must_use]
pub fn has_live_ordinary_owned_work(
    owner_task_id: TaskId,
    tasks: &[TaskRecord],
    conversations: &[ConversationRecord],
) -> bool {
    let index = OwnershipIndex::build(tasks, conversations);
    index.has_live_descendant(owner_task_id, false)
}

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

impl OwnershipIndex<'_> {
    fn direct_owned_neighbors(&self, task_id: TaskId) -> Vec<TaskId> {
        let mut out = Vec::new();
        if let Some(children) = self.children_by_task.get(&task_id) {
            for child in children {
                if !child.background {
                    out.push(child.id);
                }
            }
        }
        if let Some(owned_convs) = self.convs_by_owner_task.get(&task_id) {
            for conv_id in owned_convs {
                if let Some(top_tasks) = self.top_tasks_by_conv.get(conv_id) {
                    for task in top_tasks {
                        if !task.background {
                            out.push(task.id);
                        }
                    }
                }
            }
        }
        out
    }
}

fn find_path_to_target(
    start: TaskId,
    target: TaskId,
    edges: &BTreeMap<TaskId, Vec<TaskId>>,
) -> Option<Vec<TaskId>> {
    let mut visited = BTreeSet::new();
    let mut stack: Vec<(TaskId, usize)> = Vec::new();
    let mut path: Vec<TaskId> = Vec::new();

    path.push(start);
    if start == target {
        return Some(path);
    }
    visited.insert(start);
    stack.push((start, 0));

    while let Some((node, next_idx)) = stack.last_mut() {
        let neighbors = edges.get(node).map_or(&[][..], Vec::as_slice);
        if let Some(&next) = neighbors.get(*next_idx) {
            *next_idx = next_idx.saturating_add(1);
            if next == target {
                path.push(next);
                return Some(path);
            }
            if visited.insert(next) {
                path.push(next);
                stack.push((next, 0));
            }
        } else {
            let _ = stack.pop();
            let _ = path.pop();
        }
    }
    None
}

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
        let mut out = index.direct_owned_neighbors(task.id);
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
        if let Some(mut tail) = find_path_to_target(target, waiting_task_id, &edges) {
            let mut cycle = Vec::with_capacity(tail.len().saturating_add(1));
            cycle.push(waiting_task_id);
            cycle.append(&mut tail);
            return Some(cycle);
        }
    }
    None
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CancellationIntent {
    None,
    Unspecified,
    Reason(AbortReason),
}

fn task_cancellation_intent(task: &TaskRecord) -> CancellationIntent {
    if task.status == TaskStatus::Terminal {
        return CancellationIntent::None;
    }
    let env = TaskEnvelopeData::from_record(task).ok();
    let held_non_completed = env
        .as_ref()
        .and_then(|e| e.state.outcome())
        .is_some_and(|outcome| !outcome.is_completed());
    if task.abort_requested || held_non_completed {
        return match env.and_then(|e| e.abort_reason) {
            Some(reason) => CancellationIntent::Reason(reason),
            None => CancellationIntent::Unspecified,
        };
    }
    CancellationIntent::None
}

impl OwnershipIndex<'_> {
    fn traverse_from_task_with_depth(
        &self,
        root_task_id: TaskId,
        include_background: bool,
    ) -> Vec<(TaskId, usize)> {
        let mut visited_tasks = BTreeSet::new();
        let mut visited_convs = BTreeSet::new();
        let mut queue = VecDeque::new();
        let mut live: BTreeMap<TaskId, usize> = BTreeMap::new();

        visited_tasks.insert(root_task_id);
        queue.push_back((root_task_id, 0usize));

        while let Some((cur_id, depth)) = queue.pop_front() {
            let next_depth = depth.saturating_add(1);
            if let Some(children) = self.children_by_task.get(&cur_id) {
                for child in children {
                    if !include_background && child.background {
                        continue;
                    }
                    if visited_tasks.insert(child.id) {
                        if child.status != TaskStatus::Terminal {
                            live.insert(child.id, next_depth);
                        }
                        queue.push_back((child.id, next_depth));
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
                                    live.insert(task.id, next_depth);
                                }
                                queue.push_back((task.id, next_depth));
                            }
                        }
                    }
                }
            }
        }
        live.into_iter().collect()
    }
}

#[must_use]
pub fn derive_cascade_marks(
    tasks: &[TaskRecord],
    conversations: &[ConversationRecord],
) -> Vec<(TaskId, Option<AbortReason>)> {
    let index = OwnershipIndex::build(tasks, conversations);
    let mut best: BTreeMap<TaskId, (usize, Option<AbortReason>)> = BTreeMap::new();

    for task in tasks {
        let intent_reason = match task_cancellation_intent(task) {
            CancellationIntent::None => continue,
            CancellationIntent::Unspecified => None,
            CancellationIntent::Reason(reason) => Some(reason),
        };
        for (child_id, depth) in index.traverse_from_task_with_depth(task.id, false) {
            let Some(child) = index.by_id.get(&child_id) else {
                continue;
            };
            if child.status == TaskStatus::Completing || child.status == TaskStatus::Terminal {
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
            let existing_reason = TaskEnvelopeData::from_record(child)
                .ok()
                .and_then(|e| e.abort_reason);
            let needs_mark = !child.abort_requested
                || (existing_reason == Some(AbortReason::Restart) && reason.is_none());
            if needs_mark {
                Some((child_id, reason))
            } else {
                None
            }
        })
        .collect()
}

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

#[must_use]
pub fn evaluate_sleep_wakeup(envelope: &TaskEnvelopeData, now_ms: u64) -> Option<SleepWakeup> {
    let TaskEnvelopeState::Sleeping { until, signals, .. } = &envelope.state else {
        return None;
    };

    for sig in signals {
        if let Ok(Some(SignalMemoEntry::Value {
            consumed: false, ..
        })) = envelope.get_signal_memo(sig.signal(), sig.key())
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
                    envelope.get_signal_memo(sig.signal(), sig.key()),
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

fn is_wait_ready_raw(state: &JsonValue, by_id: &BTreeMap<TaskId, &TaskRecord>) -> Option<bool> {
    let on = state.get("on")?.as_array()?;
    let policy = state.get("policy")?.as_str()?;
    let mut ended_count = 0usize;
    for raw_id in on {
        let tid = TaskId::new(raw_id.as_u64()?)?;
        if by_id
            .get(&tid)
            .is_some_and(|t| t.status == TaskStatus::Terminal)
        {
            ended_count = ended_count.saturating_add(1);
        }
    }
    match policy {
        "any" => Some(on.is_empty() || ended_count > 0),
        "allSettled" | "failFast" => Some(ended_count == on.len()),
        _ => None,
    }
}

enum SleepWakeProbe {
    Ready,
    Deadline(Option<u64>),
    Invalid,
}

fn probe_sleep_wake_raw(state_data: &JsonValue, state: &JsonValue, now_ms: u64) -> SleepWakeProbe {
    let until = match state.get("until") {
        None | Some(JsonValue::Null) => None,
        Some(v) => {
            let Some(ts) = v.as_u64() else {
                return SleepWakeProbe::Invalid;
            };
            Some(ts)
        }
    };
    if let Some(signals_val) = state.get("signals") {
        let Some(signals) = signals_val.as_array() else {
            return SleepWakeProbe::Invalid;
        };
        if !signals.is_empty() {
            let memos = state_data.get("memos").and_then(JsonValue::as_object);
            for sig in signals {
                let Some(sig_name) = sig.get("signal").and_then(JsonValue::as_str) else {
                    return SleepWakeProbe::Invalid;
                };
                let Some(sig_key) = sig.get("key").and_then(JsonValue::as_str) else {
                    return SleepWakeProbe::Invalid;
                };
                if let Some(memo_map) = memos {
                    let key = signal_memo_key(sig_name, sig_key);
                    if let Some(entry) = memo_map.get(&key)
                        && entry.get("version").and_then(JsonValue::as_u64).is_some()
                        && entry.get("value").is_some()
                        && !entry
                            .get("consumed")
                            .and_then(JsonValue::as_bool)
                            .unwrap_or(false)
                    {
                        return SleepWakeProbe::Ready;
                    }
                }
            }
        }
    }
    if let Some(deadline) = until
        && now_ms >= deadline
    {
        return SleepWakeProbe::Ready;
    }
    SleepWakeProbe::Deadline(until)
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
        if task.status == TaskStatus::Terminal {
            continue;
        }
        if task.status == TaskStatus::Completing {
            if !active && !index.has_live_descendant(task.id, false) {
                active = true;
            }
            continue;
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

        let Some(state) = task.state_data.get("state") else {
            continue;
        };
        let Some(status) = state.get("status").and_then(JsonValue::as_str) else {
            continue;
        };
        match status {
            "pending" | "running" => {
                active = true;
            }
            "waiting" => {
                if !active && is_wait_ready_raw(state, &index.by_id) == Some(true) {
                    active = true;
                }
            }
            "sleeping" => match probe_sleep_wake_raw(&task.state_data, state, now_ms) {
                SleepWakeProbe::Ready => {
                    active = true;
                }
                SleepWakeProbe::Deadline(Some(deadline)) => {
                    earliest_at = Some(earliest_at.map_or(deadline, |cur| cur.min(deadline)));
                }
                SleepWakeProbe::Deadline(None) | SleepWakeProbe::Invalid => {}
            },
            _ => {}
        }
    }

    Wake {
        active,
        at: earliest_at,
    }
}
