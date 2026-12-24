mod cascade;
mod wakeup;

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use crate::{
    ConversationId, ConversationRecord, TaskEnvelopeState, TaskId, TaskRecord, TaskStatus,
};

pub(crate) use cascade::derive_cascade_marks_from_refs;
pub use cascade::{derive_cascade_marks, derive_fail_fast_marks};
pub(crate) use wakeup::is_sleep_ready;
pub use wakeup::{SleepWakeup, compute_wake, evaluate_sleep_wakeup, evaluate_wait_wakeup};

pub(crate) struct OwnershipIndex<'a> {
    pub(crate) by_id: BTreeMap<TaskId, &'a TaskRecord>,
    children_by_task: BTreeMap<TaskId, Vec<&'a TaskRecord>>,
    convs_by_owner_task: BTreeMap<TaskId, Vec<ConversationId>>,
    top_tasks_by_conv: BTreeMap<ConversationId, Vec<&'a TaskRecord>>,
}

impl<'a> OwnershipIndex<'a> {
    pub(crate) fn build(tasks: &'a [TaskRecord], conversations: &'a [ConversationRecord]) -> Self {
        Self::from_refs(tasks.iter(), conversations.iter())
    }

    pub(crate) fn from_refs(
        tasks: impl IntoIterator<Item = &'a TaskRecord>,
        conversations: impl IntoIterator<Item = &'a ConversationRecord>,
    ) -> Self {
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

    fn direct_children_of(&self, task_id: TaskId, include_background: bool) -> Vec<&'a TaskRecord> {
        let mut out = Vec::new();
        if let Some(children) = self.children_by_task.get(&task_id) {
            for child in children {
                if include_background || !child.background {
                    out.push(*child);
                }
            }
        }
        if let Some(owned_convs) = self.convs_by_owner_task.get(&task_id) {
            for conv_id in owned_convs {
                if let Some(top_tasks) = self.top_tasks_by_conv.get(conv_id) {
                    for task in top_tasks {
                        if include_background || !task.background {
                            out.push(*task);
                        }
                    }
                }
            }
        }
        out
    }

    pub(crate) fn has_live_descendant(
        &self,
        root_task_id: TaskId,
        include_background: bool,
    ) -> bool {
        let mut visited_tasks = BTreeSet::new();
        let mut stack = Vec::new();

        visited_tasks.insert(root_task_id);
        stack.push(root_task_id);

        while let Some(cur_id) = stack.pop() {
            for child in self.direct_children_of(cur_id, include_background) {
                if visited_tasks.insert(child.id) {
                    if child.status() != TaskStatus::Terminal {
                        return true;
                    }
                    stack.push(child.id);
                }
            }
        }
        false
    }

    fn traverse_from_task(&self, root_task_id: TaskId, include_background: bool) -> Vec<TaskId> {
        let mut visited_tasks = BTreeSet::new();
        let mut queue = VecDeque::new();
        let mut live = BTreeSet::new();

        visited_tasks.insert(root_task_id);
        queue.push_back(root_task_id);

        while let Some(cur_id) = queue.pop_front() {
            for child in self.direct_children_of(cur_id, include_background) {
                if visited_tasks.insert(child.id) {
                    if child.status() != TaskStatus::Terminal {
                        live.insert(child.id);
                    }
                    queue.push_back(child.id);
                }
            }
        }
        live.into_iter().collect()
    }

    pub(crate) fn traverse_from_task_with_depth(
        &self,
        root_task_id: TaskId,
        include_background: bool,
    ) -> Vec<(TaskId, usize)> {
        let mut visited_tasks = BTreeSet::new();
        let mut queue = VecDeque::new();
        let mut live: BTreeMap<TaskId, usize> = BTreeMap::new();

        visited_tasks.insert(root_task_id);
        queue.push_back((root_task_id, 0usize));

        while let Some((cur_id, depth)) = queue.pop_front() {
            let next_depth = depth.saturating_add(1);
            for child in self.direct_children_of(cur_id, include_background) {
                if visited_tasks.insert(child.id) {
                    if child.status() != TaskStatus::Terminal {
                        live.insert(child.id, next_depth);
                    }
                    queue.push_back((child.id, next_depth));
                }
            }
        }
        live.into_iter().collect()
    }

    fn direct_owned_neighbors(&self, task_id: TaskId) -> Vec<TaskId> {
        self.direct_children_of(task_id, false)
            .into_iter()
            .map(|child| child.id)
            .collect()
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
            if task.status() != TaskStatus::Terminal {
                live.insert(task.id);
            }
            for descendant in index.traverse_from_task(task.id, include_background) {
                live.insert(descendant);
            }
        }
    }
    live.into_iter().collect()
}

#[must_use]
pub fn reached_conversations(
    root_conversation: ConversationId,
    include_background: bool,
    tasks: &[TaskRecord],
    conversations: &[ConversationRecord],
) -> BTreeSet<ConversationId> {
    let index = OwnershipIndex::build(tasks, conversations);
    let mut reached_convs = BTreeSet::new();
    let mut conv_queue = VecDeque::new();
    let mut visited_tasks = BTreeSet::new();
    let mut task_queue = VecDeque::new();

    reached_convs.insert(root_conversation);
    conv_queue.push_back(root_conversation);

    while let Some(cid) = conv_queue.pop_front() {
        if let Some(top_tasks) = index.top_tasks_by_conv.get(&cid) {
            for task in top_tasks {
                if (include_background || !task.background) && visited_tasks.insert(task.id) {
                    task_queue.push_back(task.id);
                }
            }
        }
        while let Some(tid) = task_queue.pop_front() {
            if let Some(children) = index.children_by_task.get(&tid) {
                for child in children {
                    if (include_background || !child.background) && visited_tasks.insert(child.id) {
                        task_queue.push_back(child.id);
                    }
                }
            }
            if let Some(owned_convs) = index.convs_by_owner_task.get(&tid) {
                for &owned_cid in owned_convs {
                    if reached_convs.insert(owned_cid) {
                        conv_queue.push_back(owned_cid);
                    }
                }
            }
        }
    }

    reached_convs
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

pub(crate) fn detect_wait_cycle_from_refs<'a>(
    waiting_task_id: TaskId,
    on: &[TaskId],
    tasks: impl IntoIterator<Item = &'a TaskRecord>,
    conversations: impl IntoIterator<Item = &'a ConversationRecord>,
) -> Option<Vec<TaskId>> {
    let task_list: Vec<&'a TaskRecord> = tasks.into_iter().collect();
    let index = OwnershipIndex::from_refs(task_list.iter().copied(), conversations);
    let mut edges: BTreeMap<TaskId, Vec<TaskId>> = BTreeMap::new();

    for task in task_list {
        if task.status() == TaskStatus::Terminal {
            continue;
        }
        let mut out = index.direct_owned_neighbors(task.id);
        if !task.abort_requested
            && let TaskEnvelopeState::Waiting {
                on: existing_on, ..
            } = &task.envelope
        {
            out.extend(existing_on.iter().copied());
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

#[must_use]
pub fn detect_wait_cycle(
    waiting_task_id: TaskId,
    on: &[TaskId],
    tasks: &[TaskRecord],
    conversations: &[ConversationRecord],
) -> Option<Vec<TaskId>> {
    detect_wait_cycle_from_refs(waiting_task_id, on, tasks.iter(), conversations.iter())
}
