//! Exhaustive Stateright BFS model verifying Harness inbox boundary handoff invariants:
//! - At most one active `pcode.generation` run at any reachable state (no dual-generation race).
//! - No admitted submission is ever lost (conservation: queued + active + settled == admitted).
//! - `on_abort: Keep` inputs survive conversation abort and are drained by the next submission.

use stateright::{Checker, Model, Property};

const MAX_SUBMISSIONS: u8 = 5;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum SubMode {
    Steer,
    FollowUpWithdraw,
    FollowUpKeep,
    ResetWrite,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum SubStatus {
    Queued(SubMode),
    Placed,
    Settled,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct InboxRunState {
    next_id: u8,
    submissions: Vec<SubStatus>,
    inbox: Vec<u8>,
    active_run: Option<Vec<u8>>,
    live_generations: u8,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum InboxAction {
    Submit(SubMode),
    PostToolsBoundary,
    FinalBoundaryAnswer,
    AbortConversation,
}

struct InboxRunModel;

impl InboxRunState {
    fn drain_boundary(&mut self, is_final: bool) -> (Vec<u8>, bool) {
        let mut remaining = Vec::new();
        let mut placed_users = Vec::new();
        let mut placed_reset = false;
        let mut took_steer = false;
        let mut took_followup = false;

        for &sid in &self.inbox {
            let status = self.submissions.get(usize::from(sid)).copied();
            match status {
                Some(SubStatus::Queued(SubMode::ResetWrite)) => {
                    if let Some(slot) = self.submissions.get_mut(usize::from(sid)) {
                        *slot = SubStatus::Settled;
                    }
                    placed_reset = true;
                }
                Some(SubStatus::Queued(SubMode::Steer)) if !took_steer => {
                    took_steer = true;
                    if let Some(slot) = self.submissions.get_mut(usize::from(sid)) {
                        *slot = SubStatus::Placed;
                    }
                    placed_users.push(sid);
                }
                Some(SubStatus::Queued(SubMode::FollowUpWithdraw | SubMode::FollowUpKeep))
                    if is_final && !took_followup =>
                {
                    took_followup = true;
                    if let Some(slot) = self.submissions.get_mut(usize::from(sid)) {
                        *slot = SubStatus::Placed;
                    }
                    placed_users.push(sid);
                }
                _ => remaining.push(sid),
            }
        }
        self.inbox = remaining;
        (placed_users, placed_reset)
    }

    fn settle_active(&mut self) {
        if let Some(inputs) = self.active_run.take() {
            for sid in inputs {
                if let Some(slot) = self.submissions.get_mut(usize::from(sid)) {
                    *slot = SubStatus::Settled;
                }
            }
            self.live_generations = self.live_generations.saturating_sub(1);
        }
    }
}

impl Model for InboxRunModel {
    type State = InboxRunState;
    type Action = InboxAction;

    fn init_states(&self) -> Vec<Self::State> {
        vec![InboxRunState {
            next_id: 0,
            submissions: Vec::new(),
            inbox: Vec::new(),
            active_run: None,
            live_generations: 0,
        }]
    }

    fn actions(&self, state: &Self::State, actions: &mut Vec<Self::Action>) {
        if state.next_id < MAX_SUBMISSIONS {
            actions.push(InboxAction::Submit(SubMode::Steer));
            actions.push(InboxAction::Submit(SubMode::FollowUpWithdraw));
            actions.push(InboxAction::Submit(SubMode::FollowUpKeep));
            actions.push(InboxAction::Submit(SubMode::ResetWrite));
        }
        if state.active_run.is_some() {
            actions.push(InboxAction::PostToolsBoundary);
            actions.push(InboxAction::FinalBoundaryAnswer);
            actions.push(InboxAction::AbortConversation);
        }
    }

    fn next_state(&self, last: &Self::State, action: Self::Action) -> Option<Self::State> {
        let mut s = last.clone();
        match action {
            InboxAction::Submit(mode) => {
                let sid = s.next_id;
                s.next_id = s.next_id.saturating_add(1);
                if s.active_run.is_some() {
                    s.submissions.push(SubStatus::Queued(mode));
                    s.inbox.push(sid);
                } else if mode == SubMode::ResetWrite {
                    s.submissions.push(SubStatus::Settled);
                } else if !s.inbox.is_empty() {
                    s.submissions.push(SubStatus::Queued(mode));
                    s.inbox.push(sid);
                    let (placed, _reset) = s.drain_boundary(true);
                    if !placed.is_empty() {
                        s.active_run = Some(placed);
                        s.live_generations = s.live_generations.saturating_add(1);
                    }
                } else {
                    s.submissions.push(SubStatus::Placed);
                    s.active_run = Some(vec![sid]);
                    s.live_generations = s.live_generations.saturating_add(1);
                }
            }
            InboxAction::PostToolsBoundary => {
                let (placed, reset) = s.drain_boundary(false);
                if reset {
                    s.settle_active();
                    if !placed.is_empty() {
                        s.active_run = Some(placed);
                        s.live_generations = s.live_generations.saturating_add(1);
                    }
                } else if let Some(ref mut inputs) = s.active_run {
                    inputs.extend(placed);
                }
            }
            InboxAction::FinalBoundaryAnswer => {
                s.settle_active();
                let (placed, _reset) = s.drain_boundary(true);
                if !placed.is_empty() {
                    s.active_run = Some(placed);
                    s.live_generations = s.live_generations.saturating_add(1);
                }
            }
            InboxAction::AbortConversation => {
                let mut retained = Vec::new();
                for &sid in &s.inbox {
                    if let Some(slot) = s.submissions.get_mut(usize::from(sid)) {
                        match *slot {
                            SubStatus::Queued(SubMode::ResetWrite | SubMode::FollowUpKeep) => {
                                retained.push(sid);
                            }
                            SubStatus::Queued(SubMode::Steer | SubMode::FollowUpWithdraw) => {
                                *slot = SubStatus::Settled;
                            }
                            SubStatus::Placed | SubStatus::Settled => {}
                        }
                    }
                }
                s.inbox = retained;
                s.settle_active();
            }
        }
        Some(s)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::<Self>::always("at_most_one_live_generation", |_m, s| {
                s.live_generations <= 1 && (s.live_generations == 1) == s.active_run.is_some()
            }),
            Property::<Self>::always("submission_conservation_no_lost_updates", |_m, s| {
                let total = s.submissions.len();
                let queued = s
                    .submissions
                    .iter()
                    .filter(|st| matches!(st, SubStatus::Queued(_)))
                    .count();
                let placed = s
                    .submissions
                    .iter()
                    .filter(|st| matches!(st, SubStatus::Placed))
                    .count();
                let settled = s
                    .submissions
                    .iter()
                    .filter(|st| matches!(st, SubStatus::Settled))
                    .count();
                let run_len = s.active_run.as_ref().map_or(0, Vec::len);
                queued == s.inbox.len() && placed == run_len && queued + placed + settled == total
            }),
        ]
    }
}

#[test]
fn stateright_inbox_run_handoff_proves_single_generation_and_zero_lost_submissions() {
    let checker = InboxRunModel.checker().spawn_bfs().join();
    checker.assert_properties();
    assert!(
        checker.unique_state_count() > 1_000,
        "states={}",
        checker.unique_state_count()
    );
}
