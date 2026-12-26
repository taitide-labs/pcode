#![expect(
    clippy::expect_used,
    reason = "model checking tests construct fixed non-zero ids"
)]

use pcode_durable_core::{
    ActiveTaskGraph, ConversationId, ConversationOwner, ConversationRecord, JoinPolicy,
    PrefixCommitOutcome, PrefixDurabilityState, ROOT_CONVERSATION_ID, SmallVec, TaskEnvelopeState,
    TaskId, TaskOutcome, TaskRecord, TaskStatus,
};
use serde_json::json;
use stateright::{Checker, Model, Property};
use std::sync::Arc;

fn bind_matrix_case(id: &str) {
    assert_ne!(id, "", "matrix case id must be non-empty");
}

fn cid(raw: u64) -> ConversationId {
    ConversationId::new(raw).unwrap_or(ROOT_CONVERSATION_ID)
}

fn tid(raw: u64) -> TaskId {
    TaskId::new(raw).expect("non-zero task id")
}

fn envelope_for_status(status: TaskStatus) -> TaskEnvelopeState {
    match status {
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
            on: SmallVec::new(),
            policy: JoinPolicy::AllSettled,
        },
        TaskStatus::Sleeping => TaskEnvelopeState::Sleeping {
            checkpoint: json!({}),
            until: Some(1_000),
            signals: Vec::new(),
        },
        TaskStatus::Completing => TaskEnvelopeState::Completing {
            outcome: TaskOutcome::Completed { result: json!(0) },
        },
        TaskStatus::Terminal => TaskEnvelopeState::Terminal {
            outcome: TaskOutcome::Completed { result: json!(0) },
        },
    }
}

fn make_task(
    id: u64,
    conv: u64,
    owner: Option<u64>,
    background: bool,
    status: TaskStatus,
) -> TaskRecord {
    TaskRecord {
        id: tid(id),
        conversation_id: cid(conv),
        kind: "test.model".to_owned(),
        version: 1,
        input: json!({}),
        envelope: envelope_for_status(status),
        memos: Arc::default(),
        abort_reason: None,
        abandon_on_restart: false,
        owner_task_id: owner.map(tid),
        background,
        abort_requested: false,
        restarts: 0,
        started_at: None,
        ended_at: None,
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct PrefixModelState {
    group_state: PrefixDurabilityState,
    step_state: PrefixDurabilityState,
    last_group_outcome: Option<PrefixCommitOutcome>,
    step_stored_total: usize,
    step_refused: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum PrefixAction {
    ValidPair,
    ValidThenInvalid,
    InvalidFirst,
    ValidTriple,
}

struct PrefixDurabilityModel;

impl Model for PrefixDurabilityModel {
    type State = PrefixModelState;
    type Action = PrefixAction;

    fn init_states(&self) -> Vec<Self::State> {
        vec![PrefixModelState {
            group_state: PrefixDurabilityState::default(),
            step_state: PrefixDurabilityState::default(),
            last_group_outcome: None,
            step_stored_total: 0,
            step_refused: false,
        }]
    }

    fn actions(&self, state: &Self::State, actions: &mut Vec<Self::Action>) {
        if state.group_state.durable_seq < 5 {
            actions.push(PrefixAction::ValidPair);
            actions.push(PrefixAction::ValidThenInvalid);
            actions.push(PrefixAction::InvalidFirst);
            actions.push(PrefixAction::ValidTriple);
        }
    }

    fn next_state(&self, last_state: &Self::State, action: Self::Action) -> Option<Self::State> {
        let batch: &[bool] = match action {
            PrefixAction::ValidPair => &[true, true],
            PrefixAction::ValidThenInvalid => &[true, false, true],
            PrefixAction::InvalidFirst => &[false, true],
            PrefixAction::ValidTriple => &[true, true, true],
        };
        let mut next = last_state.clone();
        let group_outcome = next.group_state.apply_group(batch);
        next.last_group_outcome = Some(group_outcome);

        let mut stored = 0usize;
        let mut refused = false;
        for &ok in batch {
            match next.step_state.apply_group(&[ok]) {
                PrefixCommitOutcome::AllStored { stored: s } => {
                    stored = stored.saturating_add(s);
                }
                PrefixCommitOutcome::PrefixStoredAndPoisoned { stored: s, .. } => {
                    stored = stored.saturating_add(s);
                    refused = true;
                    break;
                }
            }
        }
        next.step_stored_total = stored;
        next.step_refused = refused;
        Some(next)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::<Self>::always(
                "group commit matches step-by-step prefix durability exactly",
                |_, s| s.group_state == s.step_state,
            ),
            Property::<Self>::always("published_count always equals durable_seq", |_, s| {
                u64::try_from(s.group_state.published_count) == Ok(s.group_state.durable_seq)
            }),
            Property::<Self>::always(
                "poisoned state refuses all subsequent writes without advancing seq",
                |_, s| match s.last_group_outcome {
                    Some(PrefixCommitOutcome::PrefixStoredAndPoisoned { stored, .. }) => {
                        s.group_state.poisoned && stored == s.step_stored_total && s.step_refused
                    }
                    Some(PrefixCommitOutcome::AllStored { stored }) => {
                        !s.group_state.poisoned && stored == s.step_stored_total && !s.step_refused
                    }
                    None => true,
                },
            ),
            Property::<Self>::sometimes(
                "model explores prefix refusal after partial commit",
                |_, s| {
                    matches!(
                        s.last_group_outcome,
                        Some(PrefixCommitOutcome::PrefixStoredAndPoisoned {
                            stored: 1,
                            refused_at: 1
                        })
                    )
                },
            ),
        ]
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct GraphModelState {
    parent: TaskStatus,
    child_ord: TaskStatus,
    child_bg: TaskStatus,
}

impl GraphModelState {
    fn build_graph(&self) -> ActiveTaskGraph {
        let convs = vec![
            ConversationRecord {
                id: cid(1),
                parent: None,
                owner: None,
                root_conversation_id: None,
            },
            ConversationRecord {
                id: cid(2),
                parent: None,
                owner: Some(ConversationOwner {
                    conversation_id: cid(1),
                    task_id: tid(1),
                }),
                root_conversation_id: None,
            },
        ];
        let tasks = vec![
            make_task(1, 1, None, false, self.parent),
            make_task(2, 2, None, false, self.child_ord),
            make_task(3, 2, None, true, self.child_bg),
        ];
        ActiveTaskGraph::from_records(tasks, convs)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum GraphAction {
    ParentFinish,
    OrdChildTerminal,
    BgChildTerminal,
    DrainCompleting,
}

struct ActiveTaskGraphModel;

impl Model for ActiveTaskGraphModel {
    type State = GraphModelState;
    type Action = GraphAction;

    fn init_states(&self) -> Vec<Self::State> {
        vec![GraphModelState {
            parent: TaskStatus::Running,
            child_ord: TaskStatus::Running,
            child_bg: TaskStatus::Running,
        }]
    }

    fn actions(&self, state: &Self::State, actions: &mut Vec<Self::Action>) {
        if state.parent == TaskStatus::Running {
            actions.push(GraphAction::ParentFinish);
        }
        if state.child_ord != TaskStatus::Terminal {
            actions.push(GraphAction::OrdChildTerminal);
        }
        if state.child_bg != TaskStatus::Terminal {
            actions.push(GraphAction::BgChildTerminal);
        }
        let g = state.build_graph();
        if !g.drainable_completing_tasks().is_empty() {
            actions.push(GraphAction::DrainCompleting);
        }
    }

    fn next_state(&self, last_state: &Self::State, action: Self::Action) -> Option<Self::State> {
        let mut next = last_state.clone();
        let mut g = last_state.build_graph();
        match action {
            GraphAction::ParentFinish => {
                let updated = g.apply_task_outcome(
                    tid(1),
                    TaskOutcome::Completed { result: json!(0) },
                    1_000,
                )?;
                next.parent = updated.status();
            }
            GraphAction::OrdChildTerminal => {
                let _updated = g.apply_task_outcome(
                    tid(2),
                    TaskOutcome::Completed { result: json!(1) },
                    1_000,
                )?;
                next.child_ord = TaskStatus::Terminal;
            }
            GraphAction::BgChildTerminal => {
                let _updated = g.apply_task_outcome(
                    tid(3),
                    TaskOutcome::Completed { result: json!(2) },
                    1_000,
                )?;
                next.child_bg = TaskStatus::Terminal;
            }
            GraphAction::DrainCompleting => {
                for rec in g.drain_completing_tasks(1_000) {
                    if rec.id == tid(1) {
                        next.parent = rec.status();
                    }
                }
            }
        }
        Some(next)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::<Self>::always(
                "ActiveTaskGraph invariants hold in every reachable state",
                |_, s| s.build_graph().check_invariants(),
            ),
            Property::<Self>::always(
                "active_len matches exact count of non-terminal tasks",
                |_, s| {
                    let expected = usize::from(s.parent != TaskStatus::Terminal)
                        .saturating_add(usize::from(s.child_ord != TaskStatus::Terminal))
                        .saturating_add(usize::from(s.child_bg != TaskStatus::Terminal));
                    s.build_graph().active_len() == expected
                },
            ),
            Property::<Self>::always(
                "parent never enters Terminal while ordinary child is live",
                |_, s| s.parent != TaskStatus::Terminal || s.child_ord == TaskStatus::Terminal,
            ),
            Property::<Self>::always(
                "background child never holds parent in Completing",
                |_, s| {
                    let g = s.build_graph();
                    if s.child_ord == TaskStatus::Terminal && s.parent == TaskStatus::Completing {
                        g.drainable_completing_tasks() == vec![tid(1)]
                    } else {
                        true
                    }
                },
            ),
            Property::<Self>::sometimes(
                "all tasks reach terminal and graph drains to empty",
                |_, s| s.build_graph().is_empty(),
            ),
        ]
    }
}

#[test]
fn stateright_prefix_durability_and_active_task_graph_models_pass() {
    bind_matrix_case("DURABLE-L3-STATERIGHT-PROTOCOL-MODEL");
    PrefixDurabilityModel
        .checker()
        .spawn_bfs()
        .join()
        .assert_properties();
    ActiveTaskGraphModel
        .checker()
        .spawn_bfs()
        .join()
        .assert_properties();
}
