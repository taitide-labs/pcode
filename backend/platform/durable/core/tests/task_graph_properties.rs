#![expect(
    clippy::expect_used,
    reason = "property and model-check tests fail loudly on invalid fixture setup"
)]

use pcode_durable_core::{
    AbortReason, ConversationId, ConversationOwner, ConversationRecord, JoinPolicy, SignalKey,
    SignalMemoEntry, TaskEnvelopeData, TaskEnvelopeState, TaskId, TaskOutcome, TaskRecord,
    TaskStatus, WakeReason, compute_wake, derive_cascade_marks, evaluate_sleep_wakeup,
    has_live_ordinary_owned_work,
};
use proptest::prelude::*;
use serde_json::json;
use stateright::{Checker, Model, Property};
use std::collections::{BTreeMap, BTreeSet};

fn cid(raw: u64) -> ConversationId {
    ConversationId::new(raw).expect("non-zero conv id")
}

fn tid(raw: u64) -> TaskId {
    TaskId::new(raw).expect("non-zero task id")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum AbortMark {
    None,
    User,
    Restart,
}

impl AbortMark {
    const fn requested(self) -> bool {
        !matches!(self, Self::None)
    }

    const fn reason(self) -> Option<AbortReason> {
        match self {
            Self::Restart => Some(AbortReason::Restart),
            Self::None | Self::User => None,
        }
    }
}

fn make_task(
    id: u64,
    conv: u64,
    owner: Option<u64>,
    background: bool,
    status: TaskStatus,
    abort: AbortMark,
) -> TaskRecord {
    let state = match status {
        TaskStatus::Pending => TaskEnvelopeState::Pending {
            checkpoint: json!({}),
            wake: None,
        },
        TaskStatus::Running => TaskEnvelopeState::Running {
            checkpoint: json!({}),
            wake: None,
        },
        TaskStatus::Waiting => TaskEnvelopeState::Waiting {
            checkpoint: json!({}),
            on: Vec::new(),
            policy: JoinPolicy::AllSettled,
        },
        TaskStatus::Sleeping => TaskEnvelopeState::Sleeping {
            checkpoint: json!({}),
            until: Some(1_000),
            signals: Vec::new(),
        },
        TaskStatus::Completing => TaskEnvelopeState::Completing {
            outcome: TaskOutcome::Aborted {
                reason: None,
                result: None,
            },
        },
        TaskStatus::Terminal => TaskEnvelopeState::Terminal {
            outcome: TaskOutcome::Aborted {
                reason: None,
                result: None,
            },
        },
    };
    let env = TaskEnvelopeData {
        state,
        memos: BTreeMap::new(),
        abort_reason: abort.reason(),
        abandon_on_restart: false,
    };
    let mut rec = TaskRecord {
        id: tid(id),
        conversation_id: cid(conv),
        kind: "test.task".to_owned(),
        version: 1,
        input: json!({}),
        status,
        state_data: json!({}),
        owner_task_id: owner.map(tid),
        background,
        abort_requested: abort.requested(),
        restarts: 0,
        started_at: None,
        ended_at: None,
    };
    env.write_into(&mut rec).expect("encode task envelope");
    rec
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum TreeAction {
    AbortParent,
    AbortMidRestart,
    RunCascade,
    FinishLeaf,
    FinishMid,
    FinishParent,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct NodeState {
    status: TaskStatus,
    abort: AbortMark,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct RealTreeState {
    parent: NodeState,
    mid: NodeState,
    leaf: NodeState,
    bg: NodeState,
}

impl RealTreeState {
    fn to_records(&self) -> (Vec<TaskRecord>, Vec<ConversationRecord>) {
        let convs = vec![
            ConversationRecord {
                id: cid(1),
                parent: None,
                owner: None,
            },
            ConversationRecord {
                id: cid(2),
                parent: None,
                owner: Some(ConversationOwner {
                    conversation_id: cid(1),
                    task_id: tid(1),
                }),
            },
        ];
        let tasks = vec![
            make_task(1, 1, None, false, self.parent.status, self.parent.abort),
            make_task(2, 2, None, false, self.mid.status, self.mid.abort),
            make_task(3, 2, Some(2), false, self.leaf.status, self.leaf.abort),
            make_task(4, 2, None, true, self.bg.status, self.bg.abort),
        ];
        (tasks, convs)
    }
}

struct RealOwnershipModel;

impl Model for RealOwnershipModel {
    type State = RealTreeState;
    type Action = TreeAction;

    fn init_states(&self) -> Vec<Self::State> {
        let running = NodeState {
            status: TaskStatus::Running,
            abort: AbortMark::None,
        };
        vec![RealTreeState {
            parent: running,
            mid: running,
            leaf: running,
            bg: running,
        }]
    }

    fn actions(&self, state: &Self::State, actions: &mut Vec<Self::Action>) {
        if !state.parent.abort.requested() && state.parent.status != TaskStatus::Terminal {
            actions.push(TreeAction::AbortParent);
        }
        if !state.mid.abort.requested() && state.mid.status != TaskStatus::Terminal {
            actions.push(TreeAction::AbortMidRestart);
        }
        actions.push(TreeAction::RunCascade);
        if state.leaf.abort.requested() && state.leaf.status != TaskStatus::Terminal {
            actions.push(TreeAction::FinishLeaf);
        }
        if state.mid.abort.requested() && state.mid.status != TaskStatus::Terminal {
            actions.push(TreeAction::FinishMid);
        }
        if state.parent.abort.requested() && state.parent.status != TaskStatus::Terminal {
            actions.push(TreeAction::FinishParent);
        }
    }

    fn next_state(&self, last: &Self::State, action: Self::Action) -> Option<Self::State> {
        let mut s = last.clone();
        let (tasks, convs) = s.to_records();
        match action {
            TreeAction::AbortParent => {
                s.parent.abort = AbortMark::User;
            }
            TreeAction::AbortMidRestart => {
                s.mid.abort = AbortMark::Restart;
            }
            TreeAction::RunCascade => {
                let marks = derive_cascade_marks(&tasks, &convs);
                if marks.is_empty() {
                    return None;
                }
                for (id, reason) in marks {
                    let next_mark = match reason {
                        Some(AbortReason::Restart) => AbortMark::Restart,
                        None => AbortMark::User,
                    };
                    match id.get() {
                        2 => s.mid.abort = next_mark,
                        3 => s.leaf.abort = next_mark,
                        4 => s.bg.abort = next_mark,
                        _ => {}
                    }
                }
            }
            TreeAction::FinishLeaf => {
                s.leaf.status = TaskStatus::Terminal;
            }
            TreeAction::FinishMid => {
                s.mid.status = if has_live_ordinary_owned_work(tid(2), &tasks, &convs) {
                    TaskStatus::Completing
                } else {
                    TaskStatus::Terminal
                };
            }
            TreeAction::FinishParent => {
                s.parent.status = if has_live_ordinary_owned_work(tid(1), &tasks, &convs) {
                    TaskStatus::Completing
                } else {
                    TaskStatus::Terminal
                };
            }
        }
        Some(s)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::<Self>::always("background task never receives cascade abort", |_, s| {
                !s.bg.abort.requested()
            }),
            Property::<Self>::always(
                "parent never enters terminal while ordinary descendants remain live",
                |_, s| {
                    s.parent.status != TaskStatus::Terminal
                        || (s.mid.status == TaskStatus::Terminal
                            && s.leaf.status == TaskStatus::Terminal)
                },
            ),
            Property::<Self>::always(
                "nearest cancelling ancestor reason preserved when mid aborted with restart",
                |_, s| !(s.mid.abort == AbortMark::Restart && s.leaf.abort == AbortMark::User),
            ),
            Property::<Self>::sometimes("parent reaches completing before draining", |_, s| {
                s.parent.status == TaskStatus::Completing
            }),
        ]
    }
}

#[test]
fn stateright_verifies_production_ownership_tree_cascade_and_completing_hold() {
    RealOwnershipModel
        .checker()
        .spawn_bfs()
        .join()
        .assert_properties();
}

proptest! {
    #[test]
    fn sleep_wakeup_always_prioritizes_unconsumed_signal_over_deadline_expiry(
        deadline in 0u64..10_000,
        now_ms in 0u64..20_000,
        signal_present in any::<bool>(),
        signal_consumed in any::<bool>(),
    ) {
        let sig_key = SignalKey::new("app.sig", "k1").expect("valid key");
        let mut env = TaskEnvelopeData {
            state: TaskEnvelopeState::Sleeping {
                checkpoint: json!({}),
                until: Some(deadline),
                signals: vec![sig_key.clone()],
            },
            memos: BTreeMap::new(),
            abort_reason: None,
            abandon_on_restart: false,
        };
        if signal_present {
            env.set_signal_memo(
                &sig_key.signal,
                &sig_key.key,
                &SignalMemoEntry::Value {
                    version: 1,
                    value: json!({ "ok": true }),
                    consumed: signal_consumed,
                },
            )
            .expect("set memo");
        }
        let wake = evaluate_sleep_wakeup(&env, now_ms);
        if signal_present && !signal_consumed {
            let sw = wake.expect("unconsumed signal must wake immediately");
            prop_assert_eq!(
                sw.reason,
                WakeReason::Signal {
                    signal: sig_key.signal,
                    key: sig_key.key,
                }
            );
        } else if now_ms >= deadline {
            let sw = wake.expect("reached deadline must wake");
            prop_assert_eq!(sw.reason, WakeReason::Expired);
        } else {
            prop_assert!(wake.is_none(), "must remain sleeping before deadline without signal");
        }

        let mut rec = make_task(1, 1, None, false, TaskStatus::Sleeping, AbortMark::None);
        env.write_into(&mut rec).expect("encode");
        let w = compute_wake(&[rec], &[], &BTreeSet::new(), now_ms, false);
        if (signal_present && !signal_consumed) || now_ms >= deadline {
            prop_assert!(w.active, "due sleeping task must report wake active");
        } else {
            prop_assert!(!w.active, "future sleeping task must not report active");
            prop_assert_eq!(w.at, Some(deadline));
        }
    }
}
