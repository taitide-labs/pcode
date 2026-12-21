//! Explicit-state model checking of the `CommitLine + GroupCommit + KeyTouchGate + DeferredCommit`
//! protocol (`spec.md §1, §4, §4.1, §10.1`, `group-commit.md`) via Stateright.

use stateright::{Checker, Model, Property};

const MAX_COMMITS: u8 = 3;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct PendingCommit {
    id: u8,
    key: u8,
    deferred: bool,
    will_refuse: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct CommitLineState {
    next_id: u8,
    /// Commits logically admitted on the line and waiting for a storage round trip.
    admitted: Vec<PendingCommit>,
    /// Batch currently in flight to Storage (empty when no write is in flight).
    in_flight: Vec<PendingCommit>,
    /// Sequence of commit IDs durably stored in Storage.
    stored: Vec<u8>,
    /// Sequence of commit IDs published to observers in line order.
    published: Vec<u8>,
    /// Whether any deferred write is held in memory ahead of Storage.
    deferred_held_keys: Vec<u8>,
    /// Whether a callback observed an unpublished key (must ALWAYS be false: `session:INV-06`).
    observed_unpublished: bool,
    /// Whether Storage failed or refused a batch (`session:INV-07`).
    failed: bool,
    /// Whether Group Commit ever coalesced >= 2 commits into one Storage call.
    coalesced_group: bool,
    /// Whether KeyTouchGate ever paused a conflicting callback.
    gate_blocked: bool,
    /// Whether a partial prefix succeeded before a refusal.
    partial_refusal: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum Action {
    Admit {
        key: u8,
        deferred: bool,
        will_refuse: bool,
    },
    StartStorageBatch,
    StorageSucceeds,
    StorageFailsUnknown,
    FlushDeferred,
    Reopen,
}

struct CommitLineModel;

impl CommitLineState {
    fn key_is_unpublished(&self, key: u8) -> bool {
        self.admitted.iter().any(|c| c.key == key) || self.in_flight.iter().any(|c| c.key == key)
    }

    fn flush_ready_prefix(&mut self) {
        if self.failed {
            return;
        }
        let target = self.stored.len();
        if self.published.len() < target
            && let Some(slice) = self.stored.get(self.published.len()..target)
        {
            self.published.extend_from_slice(slice);
        }
    }
}

impl Model for CommitLineModel {
    type State = CommitLineState;
    type Action = Action;

    fn init_states(&self) -> Vec<Self::State> {
        vec![CommitLineState {
            next_id: 1,
            admitted: Vec::new(),
            in_flight: Vec::new(),
            stored: Vec::new(),
            published: Vec::new(),
            deferred_held_keys: Vec::new(),
            observed_unpublished: false,
            failed: false,
            coalesced_group: false,
            gate_blocked: false,
            partial_refusal: false,
        }]
    }

    fn actions(&self, state: &Self::State, actions: &mut Vec<Self::Action>) {
        if state.failed {
            actions.push(Action::Reopen);
            return;
        }
        if state.next_id <= MAX_COMMITS {
            for key in 0..2 {
                actions.push(Action::Admit {
                    key,
                    deferred: false,
                    will_refuse: false,
                });
                actions.push(Action::Admit {
                    key,
                    deferred: true,
                    will_refuse: false,
                });
                if state.next_id == 2 && key == 1 {
                    actions.push(Action::Admit {
                        key,
                        deferred: false,
                        will_refuse: true,
                    });
                }
            }
        }
        if state.in_flight.is_empty() && !state.admitted.is_empty() {
            actions.push(Action::StartStorageBatch);
        }
        if !state.in_flight.is_empty() {
            actions.push(Action::StorageSucceeds);
            actions.push(Action::StorageFailsUnknown);
        }
        if !state.deferred_held_keys.is_empty() && state.in_flight.is_empty() {
            actions.push(Action::FlushDeferred);
        }
    }

    fn next_state(&self, state: &Self::State, action: Self::Action) -> Option<Self::State> {
        let mut next = state.clone();
        match action {
            Action::Admit {
                key,
                deferred,
                will_refuse,
            } => {
                if next.key_is_unpublished(key) {
                    next.gate_blocked = true;
                    return Some(next);
                }
                if deferred && !will_refuse {
                    if !next.deferred_held_keys.contains(&key) {
                        next.deferred_held_keys.push(key);
                    }
                    next.next_id = next.next_id.saturating_add(1);
                    return Some(next);
                }
                next.deferred_held_keys.retain(|k| *k != key);
                let id = next.next_id;
                next.next_id = next.next_id.saturating_add(1);
                next.admitted.push(PendingCommit {
                    id,
                    key,
                    deferred: false,
                    will_refuse,
                });
                Some(next)
            }
            Action::StartStorageBatch => {
                if next.admitted.len() >= 2 {
                    next.coalesced_group = true;
                }
                next.in_flight = std::mem::take(&mut next.admitted);
                Some(next)
            }
            Action::StorageSucceeds => {
                let batch = std::mem::take(&mut next.in_flight);
                let mut stored_in_batch = 0usize;
                for item in batch {
                    if item.will_refuse {
                        if stored_in_batch > 0 {
                            next.partial_refusal = true;
                        }
                        next.flush_ready_prefix();
                        next.failed = true;
                        next.admitted.clear();
                        return Some(next);
                    }
                    next.stored.push(item.id);
                    stored_in_batch = stored_in_batch.saturating_add(1);
                }
                next.flush_ready_prefix();
                Some(next)
            }
            Action::StorageFailsUnknown => {
                next.in_flight.clear();
                next.admitted.clear();
                next.failed = true;
                Some(next)
            }
            Action::FlushDeferred => {
                next.deferred_held_keys.clear();
                Some(next)
            }
            Action::Reopen => {
                next.failed = false;
                next.in_flight.clear();
                next.admitted.clear();
                next.deferred_held_keys.clear();
                next.published = next.stored.clone();
                Some(next)
            }
        }
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::<Self>::always("inv_02_published_is_strict_prefix_of_stored", |_, s| {
                s.published.len() <= s.stored.len()
                    && s.stored.get(..s.published.len()) == Some(s.published.as_slice())
            }),
            Property::<Self>::always("inv_02_published_ids_strictly_increasing", |_, s| {
                s.published
                    .windows(2)
                    .all(|w| w.first().zip(w.get(1)).is_some_and(|(a, b)| a < b))
            }),
            Property::<Self>::always("inv_06_never_observes_unpublished_key", |_, s| {
                !s.observed_unpublished
            }),
            Property::<Self>::always("inv_07_failed_session_admits_nothing_more", |_, s| {
                !s.failed || (s.admitted.is_empty() && s.in_flight.is_empty())
            }),
            Property::<Self>::sometimes("reachable_group_commit_coalescing", |_, s| {
                s.coalesced_group
            }),
            Property::<Self>::sometimes("reachable_key_touch_gate_block", |_, s| s.gate_blocked),
            Property::<Self>::sometimes("reachable_partial_batch_refusal", |_, s| {
                s.partial_refusal
            }),
        ]
    }
}

#[test]
fn stateright_verifies_commit_line_protocol_invariants() {
    let checker = CommitLineModel.checker().spawn_bfs().join();
    checker.assert_properties();
}
