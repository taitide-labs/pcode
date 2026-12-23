use std::collections::{BTreeMap, BTreeSet};

use crate::{
    ConversationId, ConversationRecord, TaskId, TaskRecord, TaskStatus, Wake, compute_wake,
};

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ActiveTaskGraph {
    active_tasks: BTreeMap<TaskId, TaskRecord>,
    conversations: BTreeMap<ConversationId, ConversationRecord>,
    live_owned_count: BTreeMap<TaskId, u32>,
}

impl ActiveTaskGraph {
    #[must_use]
    pub fn from_records(tasks: Vec<TaskRecord>, conversations: Vec<ConversationRecord>) -> Self {
        let mut graph = Self::default();
        for conv in conversations {
            graph.upsert_conversation(conv);
        }
        for task in tasks {
            graph.upsert_task(task);
        }
        graph
    }

    #[must_use]
    pub fn active_len(&self) -> usize {
        self.active_tasks.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.active_tasks.is_empty()
    }

    #[must_use]
    pub fn get_task(&self, id: TaskId) -> Option<&TaskRecord> {
        self.active_tasks.get(&id)
    }

    #[must_use]
    pub fn active_tasks(&self) -> Vec<TaskRecord> {
        self.active_tasks.values().cloned().collect()
    }

    #[must_use]
    pub fn conversations(&self) -> Vec<ConversationRecord> {
        self.conversations.values().cloned().collect()
    }

    #[must_use]
    pub fn live_owned_count(&self, owner_task_id: TaskId) -> u32 {
        self.live_owned_count
            .get(&owner_task_id)
            .copied()
            .unwrap_or(0)
    }

    #[must_use]
    pub fn has_live_ordinary_owned_work(&self, owner_task_id: TaskId) -> bool {
        self.live_owned_count(owner_task_id) > 0
    }

    pub fn upsert_conversation(&mut self, conv: ConversationRecord) {
        self.conversations.insert(conv.id, conv);
        self.recompute_owned_counts();
    }

    pub fn upsert_task(&mut self, task: TaskRecord) {
        let task_id = task.id;
        let old_counted = self
            .active_tasks
            .get(&task_id)
            .filter(|t| !t.background && t.status != TaskStatus::Terminal)
            .and_then(|t| self.direct_owner_task(t));

        let new_counted = if !task.background && task.status != TaskStatus::Terminal {
            self.direct_owner_task(&task)
        } else {
            None
        };

        if task.status == TaskStatus::Terminal {
            drop(self.active_tasks.remove(&task_id));
        } else {
            self.active_tasks.insert(task_id, task);
        }

        if old_counted != new_counted {
            if self.live_owned_count.contains_key(&task_id) {
                self.recompute_owned_counts();
            } else {
                if let Some(old_owner) = old_counted {
                    self.decrement_ancestor_counts(old_owner);
                }
                if let Some(new_owner) = new_counted {
                    self.increment_ancestor_counts(new_owner);
                }
            }
        }
    }

    #[must_use]
    pub fn drainable_completing_tasks(&self) -> Vec<TaskId> {
        self.active_tasks
            .values()
            .filter(|t| {
                t.status == TaskStatus::Completing && !self.has_live_ordinary_owned_work(t.id)
            })
            .map(|t| t.id)
            .collect()
    }

    #[must_use]
    pub fn compute_wake(
        &self,
        blocked_tasks: &BTreeSet<TaskId>,
        now_ms: u64,
        reconcile_pending: bool,
    ) -> Wake {
        let tasks = self.active_tasks();
        let convs = self.conversations();
        compute_wake(&tasks, &convs, blocked_tasks, now_ms, reconcile_pending)
    }

    #[must_use]
    pub fn check_invariants(&self) -> bool {
        if self
            .active_tasks
            .values()
            .any(|t| t.status == TaskStatus::Terminal)
        {
            return false;
        }
        let mut expected: BTreeMap<TaskId, u32> = BTreeMap::new();
        for task in self.active_tasks.values() {
            if task.background {
                continue;
            }
            let mut visited = BTreeSet::new();
            let mut cur_owner = self.direct_owner_task(task);
            while let Some(owner_id) = cur_owner {
                if !visited.insert(owner_id) {
                    break;
                }
                let entry = expected.entry(owner_id).or_insert(0);
                *entry = entry.saturating_add(1);
                cur_owner = self
                    .active_tasks
                    .get(&owner_id)
                    .and_then(|owner_rec| self.direct_owner_task(owner_rec));
            }
        }
        for (owner, &count) in &self.live_owned_count {
            if count == 0 {
                return false;
            }
            if expected.get(owner).copied().unwrap_or(0) != count {
                return false;
            }
        }
        for (owner, &count) in &expected {
            if self.live_owned_count.get(owner).copied().unwrap_or(0) != count {
                return false;
            }
        }
        true
    }

    pub fn debug_assert_invariants(&self) {
        debug_assert!(
            self.check_invariants(),
            "ActiveTaskGraph invariant violation"
        );
    }

    fn direct_owner_task(&self, task: &TaskRecord) -> Option<TaskId> {
        if let Some(owner_id) = task.owner_task_id {
            return Some(owner_id);
        }
        self.conversations
            .get(&task.conversation_id)
            .and_then(|conv| conv.owner.as_ref())
            .map(|owner| owner.task_id)
    }

    fn increment_ancestor_counts(&mut self, start_owner: TaskId) {
        let mut visited = BTreeSet::new();
        let mut cur = Some(start_owner);
        while let Some(owner_id) = cur {
            if !visited.insert(owner_id) {
                break;
            }
            let entry = self.live_owned_count.entry(owner_id).or_insert(0);
            *entry = entry.saturating_add(1);
            cur = self
                .active_tasks
                .get(&owner_id)
                .and_then(|rec| self.direct_owner_task(rec));
        }
    }

    fn decrement_ancestor_counts(&mut self, start_owner: TaskId) {
        let mut visited = BTreeSet::new();
        let mut cur = Some(start_owner);
        while let Some(owner_id) = cur {
            if !visited.insert(owner_id) {
                break;
            }
            if let Some(entry) = self.live_owned_count.get_mut(&owner_id) {
                *entry = entry.saturating_sub(1);
                if *entry == 0 {
                    let _ = self.live_owned_count.remove(&owner_id);
                }
            }
            cur = self
                .active_tasks
                .get(&owner_id)
                .and_then(|rec| self.direct_owner_task(rec));
        }
    }

    fn recompute_owned_counts(&mut self) {
        self.live_owned_count.clear();
        let owners: Vec<TaskId> = self
            .active_tasks
            .values()
            .filter(|t| !t.background && t.status != TaskStatus::Terminal)
            .filter_map(|t| self.direct_owner_task(t))
            .collect();
        for owner in owners {
            self.increment_ancestor_counts(owner);
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PrefixCommitOutcome {
    AllStored { stored: usize },
    PrefixStoredAndPoisoned { stored: usize, refused_at: usize },
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct PrefixDurabilityState {
    pub durable_seq: u64,
    pub poisoned: bool,
    pub published_count: usize,
}

impl PrefixDurabilityState {
    pub fn apply_group(&mut self, batch_valid: &[bool]) -> PrefixCommitOutcome {
        if self.poisoned {
            return PrefixCommitOutcome::PrefixStoredAndPoisoned {
                stored: 0,
                refused_at: 0,
            };
        }
        let mut stored = 0usize;
        for (idx, &is_valid) in batch_valid.iter().enumerate() {
            if !is_valid {
                self.poisoned = true;
                return PrefixCommitOutcome::PrefixStoredAndPoisoned {
                    stored,
                    refused_at: idx,
                };
            }
            let Some(next_seq) = self.durable_seq.checked_add(1) else {
                self.poisoned = true;
                return PrefixCommitOutcome::PrefixStoredAndPoisoned {
                    stored,
                    refused_at: idx,
                };
            };
            self.durable_seq = next_seq;
            self.published_count = self.published_count.saturating_add(1);
            stored = stored.saturating_add(1);
        }
        PrefixCommitOutcome::AllStored { stored }
    }
}
