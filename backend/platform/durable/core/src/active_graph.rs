use std::collections::{BTreeMap, BTreeSet};

use crate::{
    ConversationId, ConversationRecord, JoinPolicy, TaskEnvelopeData, TaskEnvelopeState, TaskId,
    TaskRecord, TaskStatus, Wake, WakeReason, derive_cascade_marks, evaluate_sleep_wakeup,
};

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ActiveTaskGraph {
    active_tasks: BTreeMap<TaskId, TaskRecord>,
    conversations: BTreeMap<ConversationId, ConversationRecord>,
    live_owned_count: BTreeMap<TaskId, u32>,
    failed_terminal_wait_targets: BTreeSet<TaskId>,
}

impl ActiveTaskGraph {
    #[must_use]
    pub fn from_records(tasks: Vec<TaskRecord>, conversations: Vec<ConversationRecord>) -> Self {
        let mut graph = Self::default();
        for conv in conversations {
            graph.upsert_conversation(conv);
        }
        let mut non_completed_terminals = BTreeSet::new();
        for task in tasks {
            if task.status == TaskStatus::Terminal
                && TaskEnvelopeData::from_record(&task)
                    .ok()
                    .and_then(|e| e.state.outcome().cloned())
                    .is_some_and(|o| !o.is_completed())
            {
                non_completed_terminals.insert(task.id);
            }
            graph.upsert_task(task);
        }
        for tid in non_completed_terminals {
            graph.mark_terminal_non_completed(tid);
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
    pub fn get_conversation(&self, id: ConversationId) -> Option<&ConversationRecord> {
        self.conversations.get(&id)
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

    pub fn mark_terminal_non_completed(&mut self, id: TaskId) {
        if !self.active_tasks.contains_key(&id) && self.is_referenced_by_fail_fast_waiter(id) {
            self.failed_terminal_wait_targets.insert(id);
        }
    }

    pub fn upsert_task(&mut self, task: TaskRecord) {
        let task_id = task.id;
        let is_terminal = task.status == TaskStatus::Terminal;
        let non_completed_terminal = is_terminal
            && TaskEnvelopeData::from_record(&task)
                .ok()
                .and_then(|e| e.state.outcome().cloned())
                .is_some_and(|o| !o.is_completed());
        let old_counted = self
            .active_tasks
            .get(&task_id)
            .filter(|t| !t.background && t.status != TaskStatus::Terminal)
            .and_then(|t| self.direct_owner_task(t));

        let new_counted = if !task.background && !is_terminal {
            self.direct_owner_task(&task)
        } else {
            None
        };

        if is_terminal {
            drop(self.active_tasks.remove(&task_id));
            if non_completed_terminal && self.is_referenced_by_fail_fast_waiter(task_id) {
                self.failed_terminal_wait_targets.insert(task_id);
            }
        } else {
            self.active_tasks.insert(task_id, task);
            let _removed = self.failed_terminal_wait_targets.remove(&task_id);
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
        self.prune_failed_terminal_wait_targets();
    }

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
        if ready {
            Some(WakeReason::Tasks { ended })
        } else {
            None
        }
    }

    #[must_use]
    pub fn derive_fail_fast_marks(&self) -> Vec<TaskId> {
        let mut to_mark = BTreeSet::new();
        for task in self.active_tasks.values() {
            if task.abort_requested {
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
                self.failed_terminal_wait_targets.contains(target_id)
                    || self.active_tasks.get(target_id).is_some_and(|target| {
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
                if let Some(target) = self.active_tasks.get(target_id)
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
    pub fn needs_reconcile(&self) -> bool {
        if !self.drainable_completing_tasks().is_empty() {
            return true;
        }
        if !self.derive_fail_fast_marks().is_empty() {
            return true;
        }
        let tasks = self.active_tasks();
        let convs = self.conversations();
        !derive_cascade_marks(&tasks, &convs).is_empty()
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
            if task.status == TaskStatus::Completing {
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
            let Ok(env) = TaskEnvelopeData::from_record(task) else {
                continue;
            };
            match &env.state {
                TaskEnvelopeState::Pending { .. } | TaskEnvelopeState::Running { .. } => {
                    active = true;
                }
                TaskEnvelopeState::Waiting { on, policy, .. } => {
                    if !active && self.evaluate_wait_wakeup(on, *policy).is_some() {
                        active = true;
                    }
                }
                TaskEnvelopeState::Sleeping { until, .. } => {
                    if evaluate_sleep_wakeup(&env, now_ms).is_some() {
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

    fn is_referenced_by_fail_fast_waiter(&self, target_id: TaskId) -> bool {
        self.active_tasks.values().any(|task| {
            !task.abort_requested
                && TaskEnvelopeData::from_record(task).is_ok_and(|env| {
                    matches!(
                        env.state,
                        TaskEnvelopeState::Waiting {
                            ref on,
                            policy: JoinPolicy::FailFast,
                            ..
                        } if on.contains(&target_id)
                    )
                })
        })
    }

    fn prune_failed_terminal_wait_targets(&mut self) {
        if self.failed_terminal_wait_targets.is_empty() {
            return;
        }
        let mut needed = BTreeSet::new();
        for task in self.active_tasks.values() {
            if task.abort_requested {
                continue;
            }
            if let Ok(env) = TaskEnvelopeData::from_record(task)
                && let TaskEnvelopeState::Waiting {
                    on,
                    policy: JoinPolicy::FailFast,
                    ..
                } = env.state
            {
                for tid in on {
                    if self.failed_terminal_wait_targets.contains(&tid) {
                        needed.insert(tid);
                    }
                }
            }
        }
        self.failed_terminal_wait_targets = needed;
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
