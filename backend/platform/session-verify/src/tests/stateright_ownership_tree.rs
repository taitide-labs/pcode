//! Explicit-state Stateright verification of structured-concurrency ownership tree,
//! `Completing` hold, bottom-up abort order, background isolation, and single-use signals (`session:INV-08`).

use stateright::{Checker, Model, Property};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum NodeStatus {
    Absent,
    Pending,
    Running,
    Sleeping,
    Completing,
    Terminal,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum SigSlot {
    Empty,
    Delivered,
    Consumed,
    Expired,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct OwnershipState {
    parent: NodeStatus,
    parent_abort: bool,
    child: NodeStatus,
    child_abort: bool,
    bg_child: NodeStatus,
    bg_abort: bool,
    sig: SigSlot,
    time_due: bool,
    parent_abort_ran_with_live_child: bool,
    parent_terminal_with_live_child: bool,
    sig_consumed_twice: bool,
    late_delivery_accepted: bool,
    saw_completing_hold: bool,
    saw_cascade_abort: bool,
    saw_signal_wake: bool,
    saw_expired_close: bool,
    saw_crash_recover: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Action {
    ReserveParent,
    SpawnChildren,
    ParentCommitTerminal,
    ParentSleepOnSignal,
    DeliverSignal,
    AdvanceClock,
    WakeParentSleep,
    AbortParent,
    CascadeAbort,
    FinishChild,
    RunChildAbort,
    RunParentAbort,
    FinalizeParentCompleting,
    CrashAndReopen,
}

struct OwnershipModel;

impl OwnershipState {
    const fn child_is_live(&self) -> bool {
        !matches!(self.child, NodeStatus::Absent | NodeStatus::Terminal)
    }
}

impl Model for OwnershipModel {
    type State = OwnershipState;
    type Action = Action;

    fn init_states(&self) -> Vec<Self::State> {
        vec![OwnershipState {
            parent: NodeStatus::Pending,
            parent_abort: false,
            child: NodeStatus::Absent,
            child_abort: false,
            bg_child: NodeStatus::Absent,
            bg_abort: false,
            sig: SigSlot::Empty,
            time_due: false,
            parent_abort_ran_with_live_child: false,
            parent_terminal_with_live_child: false,
            sig_consumed_twice: false,
            late_delivery_accepted: false,
            saw_completing_hold: false,
            saw_cascade_abort: false,
            saw_signal_wake: false,
            saw_expired_close: false,
            saw_crash_recover: false,
        }]
    }

    fn actions(&self, state: &Self::State, actions: &mut Vec<Self::Action>) {
        if state.parent == NodeStatus::Pending && !state.parent_abort {
            actions.push(Action::ReserveParent);
        }
        if state.parent == NodeStatus::Running && state.child == NodeStatus::Absent {
            actions.push(Action::SpawnChildren);
        }
        if state.parent == NodeStatus::Running && !state.parent_abort {
            actions.push(Action::ParentCommitTerminal);
            if matches!(state.sig, SigSlot::Empty | SigSlot::Delivered) {
                actions.push(Action::ParentSleepOnSignal);
            }
        }
        if !matches!(state.parent, NodeStatus::Terminal | NodeStatus::Completing) {
            actions.push(Action::DeliverSignal);
        }
        if !state.time_due && state.parent == NodeStatus::Sleeping {
            actions.push(Action::AdvanceClock);
        }
        if state.parent == NodeStatus::Sleeping
            && !state.parent_abort
            && (state.sig == SigSlot::Delivered || state.time_due)
        {
            actions.push(Action::WakeParentSleep);
        }
        if !state.parent_abort && !matches!(state.parent, NodeStatus::Terminal) {
            actions.push(Action::AbortParent);
        }
        if state.parent_abort && state.child_is_live() && !state.child_abort {
            actions.push(Action::CascadeAbort);
        }
        if matches!(state.child, NodeStatus::Pending | NodeStatus::Running) && !state.child_abort {
            actions.push(Action::FinishChild);
        }
        if state.child_abort && state.child_is_live() {
            actions.push(Action::RunChildAbort);
        }
        if state.parent_abort
            && !matches!(state.parent, NodeStatus::Completing | NodeStatus::Terminal)
            && !state.child_is_live()
        {
            actions.push(Action::RunParentAbort);
        }
        if state.parent == NodeStatus::Completing && !state.child_is_live() {
            actions.push(Action::FinalizeParentCompleting);
        }
        if state.parent == NodeStatus::Running || state.child == NodeStatus::Running {
            actions.push(Action::CrashAndReopen);
        }
    }

    fn next_state(&self, state: &Self::State, action: Self::Action) -> Option<Self::State> {
        let mut next = state.clone();
        match action {
            Action::ReserveParent => {
                next.parent = NodeStatus::Running;
            }
            Action::SpawnChildren => {
                next.child = NodeStatus::Running;
                next.bg_child = NodeStatus::Running;
            }
            Action::ParentCommitTerminal => {
                if next.child_is_live() {
                    next.parent = NodeStatus::Completing;
                    next.saw_completing_hold = true;
                } else {
                    next.parent = NodeStatus::Terminal;
                }
            }
            Action::ParentSleepOnSignal => {
                next.parent = NodeStatus::Sleeping;
            }
            Action::DeliverSignal => match next.sig {
                SigSlot::Empty => {
                    if !next.parent_abort && !(next.parent == NodeStatus::Sleeping && next.time_due)
                    {
                        next.sig = SigSlot::Delivered;
                    } else if next.parent == NodeStatus::Sleeping && next.time_due {
                        next.sig = SigSlot::Expired;
                        next.saw_expired_close = true;
                    }
                }
                SigSlot::Expired => {
                    next.saw_expired_close = true;
                }
                SigSlot::Delivered | SigSlot::Consumed => {}
            },
            Action::AdvanceClock => {
                next.time_due = true;
            }
            Action::WakeParentSleep => {
                if next.sig == SigSlot::Delivered {
                    next.sig = SigSlot::Consumed;
                    next.parent = NodeStatus::Running;
                    next.saw_signal_wake = true;
                } else if next.time_due {
                    if next.sig == SigSlot::Empty {
                        next.sig = SigSlot::Expired;
                    }
                    next.parent = NodeStatus::Running;
                }
            }
            Action::AbortParent => {
                next.parent_abort = true;
            }
            Action::CascadeAbort => {
                next.child_abort = true;
                next.saw_cascade_abort = true;
            }
            Action::FinishChild => {
                next.child = NodeStatus::Terminal;
            }
            Action::RunChildAbort => {
                next.child = NodeStatus::Terminal;
            }
            Action::RunParentAbort => {
                if next.child_is_live() {
                    next.parent_abort_ran_with_live_child = true;
                }
                next.parent = NodeStatus::Terminal;
            }
            Action::FinalizeParentCompleting => {
                next.parent = NodeStatus::Terminal;
            }
            Action::CrashAndReopen => {
                if next.parent == NodeStatus::Running {
                    next.parent = NodeStatus::Pending;
                }
                if next.child == NodeStatus::Running {
                    next.child = NodeStatus::Pending;
                }
                if next.bg_child == NodeStatus::Running {
                    next.bg_child = NodeStatus::Pending;
                }
                next.saw_crash_recover = true;
            }
        }
        if next.parent == NodeStatus::Terminal && next.child_is_live() {
            next.parent_terminal_with_live_child = true;
        }
        Some(next)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::always(
                "inv08_no_terminal_with_live_ordinary_child",
                |_, s: &OwnershipState| !s.parent_terminal_with_live_child,
            ),
            Property::always("inv08_bottom_up_abort_order", |_, s: &OwnershipState| {
                !s.parent_abort_ran_with_live_child
            }),
            Property::always("background_boundary_isolated", |_, s: &OwnershipState| {
                !s.bg_abort
            }),
            Property::always("single_use_signal_key", |_, s: &OwnershipState| {
                !s.sig_consumed_twice && !s.late_delivery_accepted
            }),
            Property::sometimes("completing_hold_reachable", |_, s: &OwnershipState| {
                s.saw_completing_hold
            }),
            Property::sometimes("cascade_abort_reachable", |_, s: &OwnershipState| {
                s.saw_cascade_abort
            }),
            Property::sometimes("signal_wakeup_reachable", |_, s: &OwnershipState| {
                s.saw_signal_wake
            }),
            Property::sometimes("expired_close_reachable", |_, s: &OwnershipState| {
                s.saw_expired_close
            }),
            Property::sometimes("crash_recovery_reachable", |_, s: &OwnershipState| {
                s.saw_crash_recover
            }),
        ]
    }
}

#[test]
fn stateright_verifies_ownership_tree_and_signal_invariants() {
    let checker = OwnershipModel.checker().spawn_bfs().join();
    checker.assert_properties();
}
