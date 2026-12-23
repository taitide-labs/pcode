#![expect(
    clippy::expect_used,
    reason = "domain property and model-check tests fail loudly on invalid fixture setup"
)]

use pcode_delta::{JsonObject, JsonValue};
use pcode_durable_core::{
    ContextEdit, ConversationId, EntryDraft, EntryHead, EntryId, EntryRecord, SubmissionId,
};
use pcode_harness_domain::{
    AssistantContentBlock, AssistantMessage, AssistantStopReason, BoundaryKind,
    ConversationActivity, EntryKind, InboxQueueState, InboxState, InputAdmissionDecision,
    MessageRole, ModelMessage, ParsedMessage, QueuedInputMode, RequestId, UserContentBlock,
    ValidatedWindow, WriteAdmissionDecision, WriteHeadState, WriteKind, decide_input_admission,
    decide_write_admission, decode_entry_draft, derive_context, encode_entry_draft,
    select_boundary, select_compaction_range, withdraw_on_abort,
};
use pcode_harness_public::{
    ConversationWindow, InboxItem, OnAbortPolicy, QueueMode, WhenBusy, WhenIdle,
};
use proptest::prelude::*;
use serde_json::json;
use stateright::{Checker, Model, Property};

fn eid(raw: u64) -> EntryId {
    EntryId::new(raw).expect("non-zero entry id")
}

fn sid(raw: u64) -> SubmissionId {
    SubmissionId::new(raw).expect("non-zero submission id")
}

fn cid() -> ConversationId {
    ConversationId::new(1).expect("non-zero conversation id")
}

#[test]
fn constrained_primitives_enforce_boundaries() {
    assert!(
        EntryKind::try_new("").is_err(),
        "empty entry kind must fail"
    );
    assert!(
        EntryKind::try_new("bad\0kind").is_err(),
        "NUL in entry kind must fail"
    );
    let ok_kind = EntryKind::try_new("sys.user").expect("valid sys entry kind");
    assert!(ok_kind.is_sys_reserved(), "sys prefix must be detected");

    assert!(
        RequestId::try_new("").is_err(),
        "empty request id must fail"
    );
    assert!(
        RequestId::try_new("req\0id").is_err(),
        "NUL in request id must fail"
    );
    assert_eq!(
        RequestId::try_new("req-1")
            .expect("valid request id")
            .as_str(),
        "req-1"
    );

    assert!(
        ConversationWindow::try_new(None, 0, 10).is_err(),
        "min=0 must be rejected"
    );
    assert!(
        ConversationWindow::try_new(None, 10, 9).is_err(),
        "max < min must be rejected"
    );
    assert!(
        serde_json::from_value::<ConversationWindow>(json!({"from": null, "min": 0, "max": 10}))
            .is_err(),
        "deserialize must reject min=0"
    );
    let valid_win = ValidatedWindow::try_from(
        ConversationWindow::try_new(Some(eid(5)), 1, 1).expect("valid window"),
    )
    .expect("min == max == 1 must be accepted");
    assert_eq!(valid_win.from_entry(), Some(eid(5)));
    assert_eq!(valid_win.min(), 1);
    assert_eq!(valid_win.max(), 1);
}

#[test]
fn input_admission_decision_table_covers_all_cells() {
    let activities = [ConversationActivity::Idle, ConversationActivity::Busy];
    let inbox_flags = [true, false];
    let when_busies = [WhenBusy::Steer, WhenBusy::FollowUp, WhenBusy::Reject];
    let when_idles = [WhenIdle::Start, WhenIdle::Reject];

    for activity in activities {
        for inbox_empty in inbox_flags {
            for when_busy in when_busies {
                for when_idle in when_idles {
                    let decision =
                        decide_input_admission(activity, inbox_empty, when_busy, when_idle);
                    match (activity, when_busy, when_idle) {
                        (ConversationActivity::Busy, WhenBusy::Steer, _) => {
                            assert_eq!(
                                decision,
                                InputAdmissionDecision::Enqueue(QueuedInputMode::Steer),
                                "busy+steer must enqueue steer"
                            );
                        }
                        (ConversationActivity::Busy, WhenBusy::FollowUp, _) => {
                            assert_eq!(
                                decision,
                                InputAdmissionDecision::Enqueue(QueuedInputMode::FollowUp),
                                "busy+followup must enqueue followup"
                            );
                        }
                        (ConversationActivity::Busy, WhenBusy::Reject | _, _) => {
                            assert_eq!(
                                decision,
                                InputAdmissionDecision::RejectBusy,
                                "busy+reject must reject"
                            );
                        }
                        (ConversationActivity::Idle, _, WhenIdle::Start) => {
                            assert_eq!(
                                decision,
                                InputAdmissionDecision::PlaceAndStartRun {
                                    drain_existing_inbox: !inbox_empty
                                },
                                "idle+start must place and start run"
                            );
                        }
                        (ConversationActivity::Idle, _, WhenIdle::Reject | _) => {
                            assert_eq!(
                                decision,
                                InputAdmissionDecision::RejectIdle,
                                "idle+reject must reject"
                            );
                        }
                    }
                }
            }
        }
    }
}

#[test]
fn write_admission_decision_table_covers_display_fast_path_and_reset_barrier() {
    assert_eq!(
        decide_write_admission(
            ConversationActivity::Busy,
            WriteKind::DisplayOnly,
            InboxQueueState::HasItems,
            WriteHeadState::Current,
        ),
        WriteAdmissionDecision::DirectDisplayWrite,
        "display-only write without queued reset lands immediately even when busy"
    );
    assert_eq!(
        decide_write_admission(
            ConversationActivity::Busy,
            WriteKind::DisplayOnly,
            InboxQueueState::HasQueuedReset,
            WriteHeadState::Current,
        ),
        WriteAdmissionDecision::EnqueueWhenBusy,
        "display-only write behind queued reset must enqueue when busy"
    );
    assert_eq!(
        decide_write_admission(
            ConversationActivity::Idle,
            WriteKind::DisplayOnly,
            InboxQueueState::HasQueuedReset,
            WriteHeadState::Current,
        ),
        WriteAdmissionDecision::QueueBehindReset,
        "display-only write behind queued reset must queue behind reset when idle"
    );
    assert_eq!(
        decide_write_admission(
            ConversationActivity::Idle,
            WriteKind::Context,
            InboxQueueState::Empty,
            WriteHeadState::Stale,
        ),
        WriteAdmissionDecision::RejectStale,
        "stale context write on empty idle inbox must be rejected as stale"
    );
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum SubLifecycle {
    Queued,
    Placed,
    Settled,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct RealInboxState {
    next_id: u64,
    activity: ConversationActivity,
    inbox_items: Vec<(u64, u8)>,
    active_inputs: Vec<u64>,
    lifecycles: Vec<(u64, SubLifecycle)>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum InboxAction {
    SubmitSteer,
    SubmitFollowUpWithdraw,
    SubmitFollowUpKeep,
    SubmitResetWrite,
    PostTools,
    Final,
    Abort,
}

struct RealInboxModel;

fn build_real_inbox(items: &[(u64, u8)]) -> InboxState {
    let encoded_reset = encode_entry_draft(&EntryDraft {
        kind: "sys.reset".to_owned(),
        model: None,
        data: None,
        head: Some(EntryHead::SelfEntry),
        edits: Vec::new(),
        by_task_id: None,
    });
    InboxState {
        items: items
            .iter()
            .map(|&(id, tag)| match tag {
                0 => InboxItem::Steer {
                    id: sid(id),
                    content: vec![UserContentBlock::text("s")],
                    entry_kind: None,
                    entry_data: None,
                    on_abort: OnAbortPolicy::Withdraw,
                },
                1 => InboxItem::FollowUp {
                    id: sid(id),
                    content: vec![UserContentBlock::text("f")],
                    entry_kind: None,
                    entry_data: None,
                    on_abort: OnAbortPolicy::Withdraw,
                },
                2 => InboxItem::FollowUp {
                    id: sid(id),
                    content: vec![UserContentBlock::text("k")],
                    entry_kind: None,
                    entry_data: None,
                    on_abort: OnAbortPolicy::Keep,
                },
                _ => InboxItem::Write {
                    id: sid(id),
                    entry: encoded_reset.clone(),
                },
            })
            .collect(),
    }
}

fn tag_of(item: &InboxItem) -> (u64, u8) {
    match item {
        InboxItem::Steer { id, .. } => (id.get(), 0),
        InboxItem::FollowUp {
            id,
            on_abort: OnAbortPolicy::Withdraw,
            ..
        } => (id.get(), 1),
        InboxItem::FollowUp {
            id,
            on_abort: OnAbortPolicy::Keep,
            ..
        } => (id.get(), 2),
        InboxItem::Write { .. } | _ => (item.submission_id().get(), 3),
    }
}

fn set_lifecycle(lifecycles: &mut [(u64, SubLifecycle)], id: u64, next: SubLifecycle) {
    if let Some(slot) = lifecycles.iter_mut().find(|(i, _)| *i == id) {
        slot.1 = next;
    }
}

fn apply_input_step(s: &mut RealInboxState, when_busy: WhenBusy, tag: u8) -> Option<()> {
    let id = s.next_id;
    s.next_id = s.next_id.saturating_add(1);
    match decide_input_admission(
        s.activity,
        s.inbox_items.is_empty(),
        when_busy,
        WhenIdle::Start,
    ) {
        InputAdmissionDecision::Enqueue(_) => {
            s.lifecycles.push((id, SubLifecycle::Queued));
            s.inbox_items.push((id, tag));
            Some(())
        }
        InputAdmissionDecision::PlaceAndStartRun { .. } => {
            s.lifecycles.push((id, SubLifecycle::Placed));
            s.activity = ConversationActivity::Busy;
            s.active_inputs.push(id);
            Some(())
        }
        InputAdmissionDecision::RejectBusy | InputAdmissionDecision::RejectIdle => None,
    }
}

fn apply_reset_step(s: &mut RealInboxState) {
    let id = s.next_id;
    s.next_id = s.next_id.saturating_add(1);
    let inbox_state = if s.inbox_items.iter().any(|(_, t)| *t == 3) {
        InboxQueueState::HasQueuedReset
    } else if s.inbox_items.is_empty() {
        InboxQueueState::Empty
    } else {
        InboxQueueState::HasItems
    };
    let dec = decide_write_admission(
        s.activity,
        WriteKind::Reset,
        inbox_state,
        WriteHeadState::Current,
    );
    match dec {
        WriteAdmissionDecision::EnqueueWhenBusy => {
            s.lifecycles.push((id, SubLifecycle::Queued));
            s.inbox_items.push((id, 3));
        }
        WriteAdmissionDecision::PlaceImmediately
        | WriteAdmissionDecision::DirectDisplayWrite
        | WriteAdmissionDecision::DrainInboxWithWrite
        | WriteAdmissionDecision::QueueBehindReset
        | WriteAdmissionDecision::RejectStale => {
            s.lifecycles.push((id, SubLifecycle::Settled));
        }
    }
}

fn apply_boundary_step(s: &mut RealInboxState, kind: BoundaryKind) {
    let inbox = build_real_inbox(&s.inbox_items);
    let sel = select_boundary(&inbox, kind, QueueMode::OneAtATime, QueueMode::OneAtATime);
    s.inbox_items = sel.remaining.iter().map(tag_of).collect();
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

fn apply_abort_step(s: &mut RealInboxState) {
    let inbox = build_real_inbox(&s.inbox_items);
    let (withdrawn, retained) = withdraw_on_abort(&inbox);
    for w in &withdrawn {
        set_lifecycle(
            &mut s.lifecycles,
            w.submission_id().get(),
            SubLifecycle::Settled,
        );
    }
    s.inbox_items = retained.iter().map(tag_of).collect();
    for id in s.active_inputs.drain(..) {
        set_lifecycle(&mut s.lifecycles, id, SubLifecycle::Settled);
    }
    s.activity = ConversationActivity::Idle;
}

impl Model for RealInboxModel {
    type State = RealInboxState;
    type Action = InboxAction;

    fn init_states(&self) -> Vec<Self::State> {
        vec![RealInboxState {
            next_id: 1,
            activity: ConversationActivity::Idle,
            inbox_items: Vec::new(),
            active_inputs: Vec::new(),
            lifecycles: Vec::new(),
        }]
    }

    fn actions(&self, state: &Self::State, actions: &mut Vec<Self::Action>) {
        if state.next_id <= 4 {
            actions.push(InboxAction::SubmitSteer);
            actions.push(InboxAction::SubmitFollowUpWithdraw);
            actions.push(InboxAction::SubmitFollowUpKeep);
            actions.push(InboxAction::SubmitResetWrite);
        }
        if state.activity == ConversationActivity::Busy {
            actions.push(InboxAction::PostTools);
            actions.push(InboxAction::Final);
            actions.push(InboxAction::Abort);
        }
    }

    fn next_state(&self, last: &Self::State, action: Self::Action) -> Option<Self::State> {
        let mut s = last.clone();
        match action {
            InboxAction::SubmitSteer => apply_input_step(&mut s, WhenBusy::Steer, 0)?,
            InboxAction::SubmitFollowUpWithdraw => {
                apply_input_step(&mut s, WhenBusy::FollowUp, 1)?;
            }
            InboxAction::SubmitFollowUpKeep => apply_input_step(&mut s, WhenBusy::FollowUp, 2)?,
            InboxAction::SubmitResetWrite => apply_reset_step(&mut s),
            InboxAction::PostTools => apply_boundary_step(&mut s, BoundaryKind::PostTools),
            InboxAction::Final => apply_boundary_step(&mut s, BoundaryKind::Final),
            InboxAction::Abort => apply_abort_step(&mut s),
        }
        Some(s)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::<Self>::always("inbox items match queued lifecycle", |_, s| {
                s.inbox_items.iter().all(|(id, _)| {
                    s.lifecycles
                        .iter()
                        .any(|(lid, st)| lid == id && *st == SubLifecycle::Queued)
                })
            }),
            Property::<Self>::always("busy iff active inputs non-empty", |_, s| {
                (s.activity == ConversationActivity::Busy) != s.active_inputs.is_empty()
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
            Property::<Self>::sometimes("reaches busy with queued reset", |_, s| {
                s.activity == ConversationActivity::Busy
                    && s.inbox_items.iter().any(|(_, t)| *t == 3)
            }),
        ]
    }
}

#[test]
fn stateright_verifies_production_inbox_and_boundary_functions() {
    RealInboxModel
        .checker()
        .spawn_bfs()
        .join()
        .assert_properties();
}

#[derive(Debug, Clone)]
enum GenEntryOp {
    System,
    User(String),
    AssistantText(AssistantStopReason, String, bool),
    AssistantWithCalls(Vec<String>),
    ToolResult(String),
    HeadReset,
    OmitLast,
}

fn arb_entry_op() -> impl Strategy<Value = GenEntryOp> {
    prop_oneof![
        Just(GenEntryOp::System),
        "[a-z]{3,16}".prop_map(GenEntryOp::User),
        (
            prop_oneof![
                Just(AssistantStopReason::Stop),
                Just(AssistantStopReason::Length),
                Just(AssistantStopReason::Aborted),
                Just(AssistantStopReason::Error),
                Just(AssistantStopReason::Deferred),
            ],
            "[a-z]{3,16}",
            any::<bool>(),
        )
            .prop_map(|(sr, txt, has_model)| GenEntryOp::AssistantText(sr, txt, has_model)),
        prop::collection::vec("[a-z]{2,6}", 1..4).prop_map(GenEntryOp::AssistantWithCalls),
        "[a-z]{2,6}".prop_map(GenEntryOp::ToolResult),
        Just(GenEntryOp::HeadReset),
        Just(GenEntryOp::OmitLast),
    ]
}

fn msg_entry(id: EntryId, kind: &str, msg: &ModelMessage, head: Option<EntryId>) -> EntryRecord {
    EntryRecord {
        id,
        conversation_id: cid(),
        kind: kind.to_owned(),
        model: Some(vec![msg.to_json().expect("encode model message")]),
        data: None,
        head,
        edits: Vec::new(),
        by_task_id: None,
    }
}

fn build_entries_from_ops(ops: &[GenEntryOp]) -> Vec<EntryRecord> {
    let mut entries: Vec<EntryRecord> = Vec::new();
    for (idx, op) in ops.iter().enumerate() {
        let id = eid(u64::try_from(idx + 1).expect("fits u64"));
        let entry = match op {
            GenEntryOp::System => {
                msg_entry(id, "sys.system", &ModelMessage::system_text("sys"), None)
            }
            GenEntryOp::User(text) => {
                msg_entry(id, "sys.user", &ModelMessage::user_text(text.clone()), None)
            }
            GenEntryOp::AssistantText(stop_reason, text, has_model) => msg_entry(
                id,
                "sys.assistant",
                &ModelMessage::Assistant(AssistantMessage {
                    model: if *has_model {
                        "test-model".to_owned()
                    } else {
                        String::new()
                    },
                    stop_reason: *stop_reason,
                    content: vec![AssistantContentBlock::text(text.clone())],
                    ..AssistantMessage::default()
                }),
                None,
            ),
            GenEntryOp::AssistantWithCalls(call_ids) => {
                let calls = call_ids
                    .iter()
                    .enumerate()
                    .map(|(i, raw)| {
                        AssistantContentBlock::tool_call(
                            format!("{raw}-{i}"),
                            "tool",
                            JsonObject::new(),
                        )
                    })
                    .collect();
                msg_entry(
                    id,
                    "sys.assistant",
                    &ModelMessage::Assistant(AssistantMessage {
                        model: "test-model".to_owned(),
                        stop_reason: AssistantStopReason::ToolUse,
                        content: calls,
                        ..AssistantMessage::default()
                    }),
                    None,
                )
            }
            GenEntryOp::ToolResult(call_id) => msg_entry(
                id,
                "sys.tool-result",
                &ModelMessage::tool_result_text(format!("{call_id}-0"), "tool", "ok", false),
                None,
            ),
            GenEntryOp::HeadReset => msg_entry(
                id,
                "sys.reset",
                &ModelMessage::user_text("handoff"),
                Some(id),
            ),
            GenEntryOp::OmitLast => EntryRecord {
                id,
                conversation_id: cid(),
                kind: "ext.edit".to_owned(),
                model: None,
                data: None,
                head: None,
                edits: vec![ContextEdit::Omit {
                    target: entries.last().map_or(id, |e| e.id),
                }],
                by_task_id: None,
            },
        };
        entries.push(entry);
    }
    entries
}

proptest! {
    #[test]
    fn derive_context_never_emits_excluded_assistant_or_orphan_tool_result(
        ops in prop::collection::vec(arb_entry_op(), 1..25)
    ) {
        let entries = build_entries_from_ops(&ops);
        let derived = derive_context(&entries);

        let mut seen_call_ids = std::collections::BTreeSet::new();
        for msg in &derived.messages {
            match ParsedMessage::parse(msg) {
                ParsedMessage::Assistant { has_model, stop_reason, tool_calls } => {
                    prop_assert!(
                        has_model,
                        "assistant missing model identifier leaked into derived context"
                    );
                    if let Some(reason) = stop_reason {
                        prop_assert!(
                            !reason.is_excluded_from_context(),
                            "excluded assistant stopReason leaked into derived context"
                        );
                    }
                    for call in tool_calls {
                        seen_call_ids.insert(call.id);
                    }
                }
                ParsedMessage::ToolResult { call_id } => {
                    let cid = call_id.expect("tool result has call_id");
                    prop_assert!(
                        seen_call_ids.contains(&cid),
                        "orphan tool result `{cid}` leaked into derived context"
                    );
                }
                ParsedMessage::System | ParsedMessage::User | ParsedMessage::Other => {}
            }
        }

        if let Some(selection) = select_compaction_range(&derived, 10) {
            prop_assert!(
                selection.messages_to_summarize.iter().all(|m: &JsonValue| {
                    ParsedMessage::parse(m).role() != MessageRole::System
                }),
                "compaction summary input must omit system messages"
            );
            let cut_contrib = derived
                .contributions
                .iter()
                .find(|c| c.entry_id == selection.first_kept)
                .expect("first_kept must exist in contributions");
            let first_role = cut_contrib
                .messages
                .first()
                .map(|m| ParsedMessage::parse(m).role());
            prop_assert!(
                matches!(first_role, Some(MessageRole::User | MessageRole::Assistant)),
                "compaction cut point must start at user or assistant, got {first_role:?}"
            );
        }
    }
}

#[test]
fn entry_draft_wire_roundtrip_distinguishes_self_entry_id_and_unknown_head() {
    let self_draft = EntryDraft {
        kind: "sys.reset".to_owned(),
        model: None,
        data: None,
        head: Some(EntryHead::SelfEntry),
        edits: Vec::new(),
        by_task_id: None,
    };
    let encoded_self = encode_entry_draft(&self_draft);
    assert_eq!(
        decode_entry_draft(&encoded_self).and_then(|d| d.head),
        Some(EntryHead::SelfEntry)
    );

    let entry_draft = EntryDraft {
        head: Some(EntryHead::Entry(eid(42))),
        ..self_draft
    };
    let encoded_entry = encode_entry_draft(&entry_draft);
    assert_eq!(
        decode_entry_draft(&encoded_entry).and_then(|d| d.head),
        Some(EntryHead::Entry(eid(42)))
    );

    let mut invalid_head = encoded_self;
    invalid_head.insert("head".to_owned(), JsonValue::String("not-self".to_owned()));
    assert_eq!(
        decode_entry_draft(&invalid_head),
        None,
        "non-'self' string head must fail draft decoding"
    );
}
