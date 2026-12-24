use super::{bind_matrix_case, sid};
use pcode_delta::{JsonObject, JsonValue};
use pcode_durable_core::{EntryDraft, EntryHead};
use pcode_harness_domain::{
    BoundaryKind, ConversationActivity, InboxQueueState, InboxState, InputAdmissionDecision,
    ModelMessage, SubmissionKind, UserContentBlock, WriteAdmissionDecision, WriteHeadState,
    WriteKind, background_compaction_threshold, decide_input_admission, decide_write_admission,
    encode_entry_draft, extract_summary_source_text, select_boundary, withdraw_on_abort,
    wrap_compaction_summary,
};
use pcode_harness_public::{
    InboxItem, OnAbortPolicy, QueueMode, ResolvedCompactionPolicy, WhenBusy, WhenIdle,
};
use pcode_model::{
    AssistantContentBlock, AssistantMessage, AssistantStopReason, ToolResultMessage,
};
use serde_json::json;
use stateright::{Checker, Model, Property};
use std::collections::BTreeMap;

const FLAG_IDEMPOTENT_HIT: u8 = 1 << 0;
const FLAG_REQUEST_CONFLICT: u8 = 1 << 1;
const FLAG_STALE_REJECTION: u8 = 1 << 2;
const FLAG_DISPLAY_BEHIND_RESET: u8 = 1 << 3;
const FLAG_DIRECT_DISPLAY: u8 = 1 << 4;
const FLAG_INVARIANT_BROKEN: u8 = 1 << 5;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum SubLifecycle {
    Queued,
    Placed,
    Settled,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct AdmissionModelState {
    next_id: u64,
    activity: ConversationActivity,
    inbox_items: Vec<(u64, u8)>,
    active_inputs: Vec<u64>,
    lifecycles: Vec<(u64, SubLifecycle)>,
    request_registry: BTreeMap<u8, (SubmissionKind, u64)>,
    observed_flags: u8,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum AdmissionAction {
    SubmitInput {
        req_key: u8,
        when_busy: WhenBusy,
        on_abort: OnAbortPolicy,
    },
    SubmitDisplayWrite {
        req_key: u8,
    },
    SubmitContextWrite {
        req_key: u8,
        stale: bool,
    },
    SubmitResetWrite {
        req_key: u8,
    },
    PostTools,
    Final,
    Abort,
}

struct InboxAdmissionStaterightModel;

fn reset_write_obj() -> JsonObject {
    encode_entry_draft(&EntryDraft {
        kind: "sys.reset".to_owned(),
        model: None,
        data: None,
        head: Some(EntryHead::SelfEntry),
        edits: Vec::new(),
        by_task_id: None,
    })
}

fn display_write_obj() -> JsonObject {
    encode_entry_draft(&EntryDraft {
        kind: "app.note".to_owned(),
        model: None,
        data: None,
        head: None,
        edits: Vec::new(),
        by_task_id: None,
    })
}

fn build_inbox_state(items: &[(u64, u8)]) -> InboxState {
    let reset = reset_write_obj();
    let display = display_write_obj();
    InboxState {
        items: items
            .iter()
            .map(|&(id, tag)| match tag {
                0 => InboxItem::Steer {
                    id: sid(id),
                    content: vec![UserContentBlock::text("steer")],
                    entry_kind: None,
                    entry_data: None,
                    on_abort: OnAbortPolicy::Withdraw,
                },
                1 => InboxItem::FollowUp {
                    id: sid(id),
                    content: vec![UserContentBlock::text("followup")],
                    entry_kind: None,
                    entry_data: None,
                    on_abort: OnAbortPolicy::Withdraw,
                },
                2 => InboxItem::FollowUp {
                    id: sid(id),
                    content: vec![UserContentBlock::text("keep")],
                    entry_kind: None,
                    entry_data: None,
                    on_abort: OnAbortPolicy::Keep,
                },
                3 => InboxItem::Write {
                    id: sid(id),
                    entry: reset.clone(),
                },
                _ => InboxItem::Write {
                    id: sid(id),
                    entry: display.clone(),
                },
            })
            .collect(),
    }
}

fn item_tag(item: &InboxItem) -> (u64, u8) {
    match item {
        InboxItem::Steer { id, .. } => (id.get(), 0),
        InboxItem::FollowUp { id, on_abort, .. } => match on_abort {
            OnAbortPolicy::Withdraw => (id.get(), 1),
            OnAbortPolicy::Keep => (id.get(), 2),
        },
        InboxItem::Write { id, entry } => {
            if entry.get("head").and_then(JsonValue::as_str) == Some("self") {
                (id.get(), 3)
            } else {
                (id.get(), 4)
            }
        }
        _ => (item.submission_id().get(), 4),
    }
}

fn queue_state(items: &[(u64, u8)]) -> InboxQueueState {
    if items.iter().any(|(_, t)| *t == 3) {
        InboxQueueState::HasQueuedReset
    } else if items.is_empty() {
        InboxQueueState::Empty
    } else {
        InboxQueueState::HasItems
    }
}

fn set_lifecycle(lifecycles: &mut [(u64, SubLifecycle)], id: u64, next: SubLifecycle) {
    if let Some(slot) = lifecycles.iter_mut().find(|(i, _)| *i == id) {
        slot.1 = next;
    }
}

fn check_request_id(s: &mut AdmissionModelState, req_key: u8, kind: SubmissionKind) -> bool {
    match s.request_registry.get(&req_key).copied() {
        Some((existing_kind, _)) if existing_kind == kind => {
            s.observed_flags |= FLAG_IDEMPOTENT_HIT;
            false
        }
        Some(_) => {
            s.observed_flags |= FLAG_REQUEST_CONFLICT;
            false
        }
        None => true,
    }
}

fn apply_submit_input(
    s: &mut AdmissionModelState,
    req_key: u8,
    when_busy: WhenBusy,
    on_abort: OnAbortPolicy,
) {
    if !check_request_id(s, req_key, SubmissionKind::Input) {
        return;
    }
    let id = s.next_id;
    s.next_id = s.next_id.saturating_add(1);
    let decision = decide_input_admission(
        s.activity,
        s.inbox_items.is_empty(),
        when_busy,
        WhenIdle::Start,
    );
    match decision {
        InputAdmissionDecision::Enqueue(mode) => {
            let tag = match (mode, on_abort) {
                (pcode_harness_domain::QueuedInputMode::Steer, _) => 0,
                (pcode_harness_domain::QueuedInputMode::FollowUp, OnAbortPolicy::Withdraw) => 1,
                (pcode_harness_domain::QueuedInputMode::FollowUp, OnAbortPolicy::Keep) => 2,
            };
            s.request_registry
                .insert(req_key, (SubmissionKind::Input, id));
            s.lifecycles.push((id, SubLifecycle::Queued));
            s.inbox_items.push((id, tag));
        }
        InputAdmissionDecision::PlaceAndStartRun { .. } => {
            s.request_registry
                .insert(req_key, (SubmissionKind::Input, id));
            s.lifecycles.push((id, SubLifecycle::Placed));
            s.active_inputs.push(id);
            s.activity = ConversationActivity::Busy;
        }
        InputAdmissionDecision::RejectBusy | InputAdmissionDecision::RejectIdle => {}
    }
}

fn apply_submit_write(
    s: &mut AdmissionModelState,
    req_key: u8,
    write_kind: WriteKind,
    stale: bool,
) {
    if !check_request_id(s, req_key, SubmissionKind::Write) {
        return;
    }
    let qstate = queue_state(&s.inbox_items);
    let hstate = if stale {
        WriteHeadState::Stale
    } else {
        WriteHeadState::Current
    };
    let decision = decide_write_admission(s.activity, write_kind, qstate, hstate);
    let tag = match write_kind {
        WriteKind::Reset => 3,
        WriteKind::DisplayOnly | WriteKind::Context => 4,
    };
    match decision {
        WriteAdmissionDecision::RejectStale => {
            if !stale {
                s.observed_flags |= FLAG_INVARIANT_BROKEN;
            }
            s.observed_flags |= FLAG_STALE_REJECTION;
        }
        WriteAdmissionDecision::DirectDisplayWrite => {
            if qstate == InboxQueueState::HasQueuedReset {
                s.observed_flags |= FLAG_INVARIANT_BROKEN;
            }
            s.observed_flags |= FLAG_DIRECT_DISPLAY;
            let id = s.next_id;
            s.next_id = s.next_id.saturating_add(1);
            s.request_registry
                .insert(req_key, (SubmissionKind::Write, id));
            s.lifecycles.push((id, SubLifecycle::Settled));
        }
        WriteAdmissionDecision::QueueBehindReset => {
            if qstate != InboxQueueState::HasQueuedReset {
                s.observed_flags |= FLAG_INVARIANT_BROKEN;
            }
            s.observed_flags |= FLAG_DISPLAY_BEHIND_RESET;
            let id = s.next_id;
            s.next_id = s.next_id.saturating_add(1);
            s.request_registry
                .insert(req_key, (SubmissionKind::Write, id));
            s.lifecycles.push((id, SubLifecycle::Queued));
            s.inbox_items.push((id, tag));
        }
        WriteAdmissionDecision::EnqueueWhenBusy => {
            if write_kind == WriteKind::DisplayOnly && qstate == InboxQueueState::HasQueuedReset {
                s.observed_flags |= FLAG_DISPLAY_BEHIND_RESET;
            }
            let id = s.next_id;
            s.next_id = s.next_id.saturating_add(1);
            s.request_registry
                .insert(req_key, (SubmissionKind::Write, id));
            s.lifecycles.push((id, SubLifecycle::Queued));
            s.inbox_items.push((id, tag));
        }
        WriteAdmissionDecision::PlaceImmediately | WriteAdmissionDecision::DrainInboxWithWrite => {
            if stale && qstate == InboxQueueState::Empty && write_kind != WriteKind::DisplayOnly {
                s.observed_flags |= FLAG_INVARIANT_BROKEN;
            }
            let id = s.next_id;
            s.next_id = s.next_id.saturating_add(1);
            s.request_registry
                .insert(req_key, (SubmissionKind::Write, id));
            s.lifecycles.push((id, SubLifecycle::Settled));
        }
    }
}

fn apply_boundary(s: &mut AdmissionModelState, kind: BoundaryKind) {
    let inbox = build_inbox_state(&s.inbox_items);
    let sel = select_boundary(&inbox, kind, QueueMode::OneAtATime, QueueMode::OneAtATime);
    s.inbox_items = sel.remaining.iter().map(item_tag).collect();
    for w in &sel.writes {
        set_lifecycle(
            &mut s.lifecycles,
            w.submission_id().get(),
            SubLifecycle::Settled,
        );
    }
    if kind == BoundaryKind::Final || sel.selected_reset {
        for id in s.active_inputs.drain(..) {
            set_lifecycle(&mut s.lifecycles, id, SubLifecycle::Settled);
        }
        s.activity = if sel.user_items.is_empty() {
            ConversationActivity::Idle
        } else {
            ConversationActivity::Busy
        };
    }
    for u in &sel.user_items {
        let uid = u.submission_id().get();
        set_lifecycle(&mut s.lifecycles, uid, SubLifecycle::Placed);
        s.active_inputs.push(uid);
    }
}

fn apply_abort(s: &mut AdmissionModelState) {
    let inbox = build_inbox_state(&s.inbox_items);
    let (withdrawn, retained) = withdraw_on_abort(&inbox);
    for w in &withdrawn {
        set_lifecycle(
            &mut s.lifecycles,
            w.submission_id().get(),
            SubLifecycle::Settled,
        );
    }
    s.inbox_items = retained.iter().map(item_tag).collect();
    for id in s.active_inputs.drain(..) {
        set_lifecycle(&mut s.lifecycles, id, SubLifecycle::Settled);
    }
    s.activity = ConversationActivity::Idle;
}

impl Model for InboxAdmissionStaterightModel {
    type State = AdmissionModelState;
    type Action = AdmissionAction;

    fn init_states(&self) -> Vec<Self::State> {
        vec![AdmissionModelState {
            next_id: 1,
            activity: ConversationActivity::Idle,
            inbox_items: Vec::new(),
            active_inputs: Vec::new(),
            lifecycles: Vec::new(),
            request_registry: BTreeMap::new(),
            observed_flags: 0,
        }]
    }

    fn actions(&self, state: &Self::State, actions: &mut Vec<Self::Action>) {
        if state.next_id <= 4 {
            actions.push(AdmissionAction::SubmitInput {
                req_key: 1,
                when_busy: WhenBusy::Steer,
                on_abort: OnAbortPolicy::Withdraw,
            });
            actions.push(AdmissionAction::SubmitInput {
                req_key: 2,
                when_busy: WhenBusy::FollowUp,
                on_abort: OnAbortPolicy::Keep,
            });
            actions.push(AdmissionAction::SubmitDisplayWrite { req_key: 1 });
            actions.push(AdmissionAction::SubmitDisplayWrite { req_key: 3 });
            actions.push(AdmissionAction::SubmitContextWrite {
                req_key: 2,
                stale: true,
            });
            actions.push(AdmissionAction::SubmitResetWrite { req_key: 3 });
        }
        if state.activity == ConversationActivity::Busy {
            actions.push(AdmissionAction::PostTools);
            actions.push(AdmissionAction::Final);
            actions.push(AdmissionAction::Abort);
        }
    }

    fn next_state(&self, last: &Self::State, action: Self::Action) -> Option<Self::State> {
        let mut s = last.clone();
        match action {
            AdmissionAction::SubmitInput {
                req_key,
                when_busy,
                on_abort,
            } => apply_submit_input(&mut s, req_key, when_busy, on_abort),
            AdmissionAction::SubmitDisplayWrite { req_key } => {
                apply_submit_write(&mut s, req_key, WriteKind::DisplayOnly, false);
            }
            AdmissionAction::SubmitContextWrite { req_key, stale } => {
                apply_submit_write(&mut s, req_key, WriteKind::Context, stale);
            }
            AdmissionAction::SubmitResetWrite { req_key } => {
                apply_submit_write(&mut s, req_key, WriteKind::Reset, false);
            }
            AdmissionAction::PostTools => apply_boundary(&mut s, BoundaryKind::PostTools),
            AdmissionAction::Final => apply_boundary(&mut s, BoundaryKind::Final),
            AdmissionAction::Abort => apply_abort(&mut s),
        }
        Some(s)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::<Self>::always("admission decision invariants hold", |_, s| {
                s.observed_flags & FLAG_INVARIANT_BROKEN == 0
            }),
            Property::<Self>::always("busy iff active inputs non-empty", |_, s| {
                (s.activity == ConversationActivity::Busy) != s.active_inputs.is_empty()
            }),
            Property::<Self>::always("inbox items match queued lifecycle", |_, s| {
                s.inbox_items.iter().all(|(id, _)| {
                    s.lifecycles
                        .iter()
                        .any(|(lid, st)| lid == id && *st == SubLifecycle::Queued)
                })
            }),
            Property::<Self>::always("zero lost submissions", |_, s| {
                s.lifecycles.iter().all(|(id, st)| match st {
                    SubLifecycle::Queued => s.inbox_items.iter().any(|(iid, _)| iid == id),
                    SubLifecycle::Placed => s.active_inputs.contains(id),
                    SubLifecycle::Settled => {
                        !s.inbox_items.iter().any(|(iid, _)| iid == id)
                            && !s.active_inputs.contains(id)
                    }
                })
            }),
            Property::<Self>::sometimes("reaches idempotent replay", |_, s| {
                s.observed_flags & FLAG_IDEMPOTENT_HIT != 0
            }),
            Property::<Self>::sometimes("reaches cross-kind conflict", |_, s| {
                s.observed_flags & FLAG_REQUEST_CONFLICT != 0
            }),
            Property::<Self>::sometimes("reaches stale head rejection", |_, s| {
                s.observed_flags & FLAG_STALE_REJECTION != 0
            }),
            Property::<Self>::sometimes("reaches display write queued behind reset", |_, s| {
                s.observed_flags & FLAG_DISPLAY_BEHIND_RESET != 0
            }),
            Property::<Self>::sometimes("reaches direct display write fast path", |_, s| {
                s.observed_flags & FLAG_DIRECT_DISPLAY != 0
            }),
        ]
    }
}

#[test]
fn stateright_inbox_admission_matrix_exhaustive() {
    bind_matrix_case("HARNESS-L2-INBOX-ADMISSION-STATERIGHT");
    InboxAdmissionStaterightModel
        .checker()
        .spawn_bfs()
        .join()
        .assert_properties();
}

#[test]
fn compaction_thresholds_summary_wrap_and_source_text_are_exact() {
    let base_policy = ResolvedCompactionPolicy {
        enabled: true,
        reserve_tokens: 1_000,
        keep_recent_tokens: 100,
        background_tokens: 500,
        threshold_tokens: Some(1_000),
    };
    assert_eq!(
        background_compaction_threshold(base_policy, None),
        Some(500)
    );
    assert_eq!(
        background_compaction_threshold(
            ResolvedCompactionPolicy {
                enabled: false,
                ..base_policy
            },
            None
        ),
        None
    );
    assert_eq!(
        background_compaction_threshold(
            ResolvedCompactionPolicy {
                background_tokens: 0,
                ..base_policy
            },
            None
        ),
        None
    );
    assert_eq!(
        background_compaction_threshold(
            ResolvedCompactionPolicy {
                background_tokens: 1_000,
                ..base_policy
            },
            None
        ),
        None
    );

    assert_eq!(
        wrap_compaction_summary("hello"),
        "<summary>\nhello\n</summary>"
    );
    assert_eq!(
        wrap_compaction_summary(" <summary>\nalready\n</summary> "),
        "<summary>\nalready\n</summary>"
    );
    assert_eq!(
        wrap_compaction_summary("<summary>unclosed"),
        "<summary>\n<summary>unclosed\n</summary>"
    );

    let src = extract_summary_source_text(&[
        ModelMessage::user_text("").to_json().expect("u empty"),
        ModelMessage::user_text("u1").to_json().expect("u1"),
        ModelMessage::assistant(AssistantMessage {
            model: "m".to_owned(),
            content: vec![AssistantContentBlock::text("a1")],
            stop_reason: AssistantStopReason::Stop,
            ..AssistantMessage::default()
        })
        .to_json()
        .expect("a1"),
        ModelMessage::ToolResult(ToolResultMessage::text("c1", "t1", "", false))
            .to_json()
            .expect("tr empty"),
        ModelMessage::ToolResult(ToolResultMessage::text("c2", "t2", "res", false))
            .to_json()
            .expect("tr2"),
        json!({"role": "user", "content": ""}),
        json!({"role": "user", "content": "raw-user"}),
    ]);
    assert_eq!(
        src,
        "[User]: u1\n[Assistant]: a1\n[Tool result t2]: res\nraw-user"
    );
}
