#![expect(
    clippy::expect_used,
    reason = "domain spec matrix tests fail loudly on invalid fixture setup"
)]

use pcode_delta::{JsonObject, JsonValue, Op, apply_immutable};
use pcode_durable_core::{
    ContextEdit, ConversationId, EntryDraft, EntryHead, EntryId, EntryRecord, SubmissionId,
};
use pcode_harness_domain::{
    AssistantContentBlock, AssistantMessage, AssistantStopReason, BoundaryKind, ContextWindowCache,
    ConversationActivity, ENTRY_SYSTEM, InboxQueueState, InboxState, InputAdmissionDecision,
    LiveGenerationMessage, LiveState, ModelMessage, SubmissionKind, UserContentBlock,
    WriteAdmissionDecision, WriteHeadState, WriteKind, apply_stream_event_with_ops,
    decide_input_admission, decide_write_admission, derive_context, encode_entry_draft,
    select_boundary, set_generation_message_with_ops, withdraw_on_abort,
};
use pcode_harness_public::{InboxItem, OnAbortPolicy, QueueMode, WhenBusy, WhenIdle};
use pcode_model::ModelStreamEvent;
use proptest::prelude::*;
use stateright::{Checker, Model, Property};
use std::collections::BTreeMap;

#[expect(
    dead_code,
    reason = "spec.matrix.yaml case bindings verified by check_matrix.py"
)]
const MATRIX_CASES: &[&str] = &[
    "HARNESS-L1-TYPED-DELTA-ROUNDTRIP",
    "HARNESS-L2-INBOX-ADMISSION-STATERIGHT",
    "HARNESS-L3-CONTEXT-CACHE-DIFFERENTIAL",
];

const FLAG_IDEMPOTENT_HIT: u8 = 1 << 0;
const FLAG_REQUEST_CONFLICT: u8 = 1 << 1;
const FLAG_STALE_REJECTION: u8 = 1 << 2;
const FLAG_DISPLAY_BEHIND_RESET: u8 = 1 << 3;
const FLAG_DIRECT_DISPLAY: u8 = 1 << 4;
const FLAG_INVARIANT_BROKEN: u8 = 1 << 5;

fn eid(raw: u64) -> EntryId {
    EntryId::new(raw).expect("non-zero entry id")
}

fn sid(raw: u64) -> SubmissionId {
    SubmissionId::new(raw).expect("non-zero submission id")
}

fn cid() -> ConversationId {
    ConversationId::new(1).expect("non-zero conversation id")
}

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
    InboxAdmissionStaterightModel
        .checker()
        .spawn_bfs()
        .join()
        .assert_properties();
}

#[test]
fn typed_delta_delete_only_emitted_when_previous_exists() {
    let mut live = LiveState::default();
    let ops = set_generation_message_with_ops(&mut live, None).expect("noop delete ops");
    assert!(
        ops.is_empty(),
        "clearing absent generationMessage must not emit Op::Delete"
    );

    let before = serde_json::to_value(&live).expect("encode before");
    let applied = apply_immutable(Some(&before), &ops).expect("apply empty ops");
    assert_eq!(applied, before);

    let set_ops = set_generation_message_with_ops(
        &mut live,
        Some(LiveGenerationMessage {
            api: "fake".to_owned(),
            provider: "default".to_owned(),
            model: "m1".to_owned(),
            ..LiveGenerationMessage::default()
        }),
    )
    .expect("set ops");
    let after_set = apply_immutable(Some(&before), &set_ops).expect("apply set ops");
    assert_eq!(
        after_set,
        serde_json::to_value(&live).expect("encode after set")
    );

    let del_ops = set_generation_message_with_ops(&mut live, None).expect("delete ops");
    assert!(
        matches!(del_ops.as_slice(), [Op::Delete { .. }]),
        "clearing present generationMessage must emit a single Op::Delete"
    );
    let after_del = apply_immutable(Some(&after_set), &del_ops).expect("apply delete ops");
    assert_eq!(
        after_del,
        serde_json::to_value(&live).expect("encode after del")
    );
}

fn arb_stream_event() -> impl Strategy<Value = ModelStreamEvent> {
    prop_oneof![
        prop_oneof![Just(String::new()), "[a-zA-Z0-9 🦀é中]{1,12}",]
            .prop_map(|delta| ModelStreamEvent::TextDelta { delta }),
        prop_oneof![Just(String::new()), "[a-z0-9 思考]{1,12}",]
            .prop_map(|delta| ModelStreamEvent::ThinkingDelta { delta }),
        "[a-z0-9_-]{1,10}".prop_map(|signature| ModelStreamEvent::ThinkingSignature { signature }),
        ("[a-c]", "[a-z_]{1,8}")
            .prop_map(|(id, name)| ModelStreamEvent::ToolCallStart { id, name }),
        (
            "[a-c]",
            prop_oneof![
                Just("{\"x\":".to_owned()),
                Just("1}".to_owned()),
                Just("{\"k\":\"v\"}".to_owned()),
                Just("abc".to_owned())
            ]
        )
            .prop_map(|(id, arguments_delta)| ModelStreamEvent::ToolCallDelta {
                id,
                arguments_delta,
            }),
    ]
}

proptest! {
    #[test]
    fn typed_delta_stream_events_roundtrip_strictly_under_apply_immutable(
        events in prop::collection::vec(arb_stream_event(), 1..30),
        clear_at_end in any::<bool>(),
    ) {
        let mut live = LiveState::default();
        let initial_msg = LiveGenerationMessage {
            api: "anthropic-messages".to_owned(),
            provider: "anthropic".to_owned(),
            model: "claude".to_owned(),
            thinking_level: Some("high".to_owned()),
            ..LiveGenerationMessage::default()
        };
        let mut doc = serde_json::to_value(&live).expect("encode initial live");
        let init_ops = set_generation_message_with_ops(&mut live, Some(initial_msg))
            .expect("emit init ops");
        doc = apply_immutable(Some(&doc), &init_ops).expect("apply init ops");
        prop_assert_eq!(&doc, &serde_json::to_value(&live).expect("encode live"));

        for event in &events {
            let ops = apply_stream_event_with_ops(&mut live, event).expect("emit stream ops");
            doc = apply_immutable(Some(&doc), &ops).expect("strict apply_immutable must succeed");
            prop_assert_eq!(
                &doc,
                &serde_json::to_value(&live).expect("encode live after event"),
                "delta projection diverged after event {:?}",
                event
            );
        }

        if clear_at_end {
            let del_ops = set_generation_message_with_ops(&mut live, None).expect("emit clear ops");
            doc = apply_immutable(Some(&doc), &del_ops).expect("apply clear ops");
            prop_assert_eq!(&doc, &serde_json::to_value(&live).expect("encode cleared live"));
        }
    }
}

#[derive(Debug, Clone)]
enum CacheEntryOp {
    System(String),
    User(String),
    AssistantText {
        text: String,
        stop_reason: AssistantStopReason,
        has_model: bool,
    },
    AssistantToolCall {
        call_id: String,
    },
    ToolResult {
        call_id: String,
        text: String,
    },
    HeadCompaction {
        keep_back: usize,
        summary: String,
    },
    OmitPrev,
    ReplacePrev {
        text: String,
    },
}

fn arb_cache_entry_op() -> impl Strategy<Value = CacheEntryOp> {
    prop_oneof![
        "[a-z]{1,8}".prop_map(CacheEntryOp::System),
        "[a-z0-9 ]{1,12}".prop_map(CacheEntryOp::User),
        (
            "[a-z]{1,10}",
            prop_oneof![
                Just(AssistantStopReason::Stop),
                Just(AssistantStopReason::Length),
                Just(AssistantStopReason::Aborted),
                Just(AssistantStopReason::Error),
                Just(AssistantStopReason::Deferred),
            ],
            any::<bool>(),
        )
            .prop_map(
                |(text, stop_reason, has_model)| CacheEntryOp::AssistantText {
                    text,
                    stop_reason,
                    has_model,
                }
            ),
        "[a-d]".prop_map(|call_id| CacheEntryOp::AssistantToolCall { call_id }),
        ("[a-d]", "[a-z]{1,8}")
            .prop_map(|(call_id, text)| CacheEntryOp::ToolResult { call_id, text }),
        (0usize..4, "[a-z]{1,10}")
            .prop_map(|(keep_back, summary)| CacheEntryOp::HeadCompaction { keep_back, summary }),
        Just(CacheEntryOp::OmitPrev),
        "[a-z]{1,10}".prop_map(|text| CacheEntryOp::ReplacePrev { text }),
    ]
}

fn mk_model_entry(
    id: EntryId,
    kind: &str,
    msg: &ModelMessage,
    head: Option<EntryId>,
) -> EntryRecord {
    EntryRecord {
        id,
        conversation_id: cid(),
        kind: kind.to_owned(),
        model: Some(vec![msg.to_json().expect("encode msg")]),
        data: None,
        head,
        edits: Vec::new(),
        by_task_id: None,
    }
}

fn materialize_cache_entries(ops: &[CacheEntryOp]) -> Vec<EntryRecord> {
    let mut entries: Vec<EntryRecord> = Vec::with_capacity(ops.len());
    let mut min_head_idx = 0usize;
    for (idx, op) in ops.iter().enumerate() {
        let id = eid(u64::try_from(idx + 1).expect("fits u64"));
        let entry = match op {
            CacheEntryOp::System(text) => mk_model_entry(
                id,
                ENTRY_SYSTEM,
                &ModelMessage::system_text(text.clone()),
                None,
            ),
            CacheEntryOp::User(text) => {
                mk_model_entry(id, "sys.user", &ModelMessage::user_text(text.clone()), None)
            }
            CacheEntryOp::AssistantText {
                text,
                stop_reason,
                has_model,
            } => mk_model_entry(
                id,
                "sys.assistant",
                &ModelMessage::Assistant(AssistantMessage {
                    model: if *has_model {
                        "m-test".to_owned()
                    } else {
                        String::new()
                    },
                    stop_reason: *stop_reason,
                    content: vec![AssistantContentBlock::text(text.clone())],
                    ..AssistantMessage::default()
                }),
                None,
            ),
            CacheEntryOp::AssistantToolCall { call_id } => mk_model_entry(
                id,
                "sys.assistant",
                &ModelMessage::Assistant(AssistantMessage {
                    model: "m-test".to_owned(),
                    stop_reason: AssistantStopReason::ToolUse,
                    content: vec![AssistantContentBlock::tool_call(
                        call_id.clone(),
                        "tool_fn",
                        JsonObject::new(),
                    )],
                    ..AssistantMessage::default()
                }),
                None,
            ),
            CacheEntryOp::ToolResult { call_id, text } => mk_model_entry(
                id,
                "sys.tool-result",
                &ModelMessage::tool_result_text(call_id.clone(), "tool_fn", text.clone(), false),
                None,
            ),
            CacheEntryOp::HeadCompaction { keep_back, summary } => {
                let target_idx = idx.saturating_sub(*keep_back).max(min_head_idx);
                min_head_idx = target_idx;
                let head_id = eid(u64::try_from(target_idx + 1).expect("fits u64"));
                mk_model_entry(
                    id,
                    "sys.compaction",
                    &ModelMessage::user_text(format!("<summary>\n{summary}\n</summary>")),
                    Some(head_id),
                )
            }
            CacheEntryOp::OmitPrev => EntryRecord {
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
            CacheEntryOp::ReplacePrev { text } => EntryRecord {
                id,
                conversation_id: cid(),
                kind: "ext.edit".to_owned(),
                model: None,
                data: None,
                head: None,
                edits: vec![ContextEdit::Replace {
                    target: entries.last().map_or(id, |e| e.id),
                    messages: vec![
                        ModelMessage::user_text(text.clone())
                            .to_json()
                            .expect("encode replace"),
                    ],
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
    fn context_window_cache_matches_stateless_derive_context_byte_for_byte(
        ops in prop::collection::vec(arb_cache_entry_op(), 1..40),
        chunk_sizes in prop::collection::vec(1usize..6, 1..20),
        replay_overlap in any::<bool>(),
    ) {
        let entries = materialize_cache_entries(&ops);
        let mut cache = ContextWindowCache::default();
        let mut cursor = 0usize;
        let mut chunk_iter = chunk_sizes.into_iter().cycle();

        while cursor < entries.len() {
            let step = chunk_iter.next().unwrap_or(1);
            let end = cursor.saturating_add(step).min(entries.len());
            let start = if replay_overlap && cursor > 0 {
                cursor.saturating_sub(1)
            } else {
                cursor
            };
            let chunk = entries.get(start..end).expect("valid chunk slice");
            cache.advance(chunk);
            let expected = derive_context(entries.get(..end).expect("valid prefix slice"));
            let actual_bytes = serde_json::to_vec(&cache.derived().messages).expect("encode actual");
            let expected_bytes = serde_json::to_vec(&expected.messages).expect("encode expected");
            prop_assert_eq!(actual_bytes, expected_bytes);
            prop_assert_eq!(cache.derived(), &expected);
            cursor = end;
        }
    }
}

#[test]
fn domain_checkpoints_and_primitives_cover_boundaries() {
    use pcode_delta::JsonObject;
    use pcode_harness_domain::{
        BuiltinTaskKind, EntryKind, SubmissionKind, TASK_COMPACTION, TASK_GENERATION, TASK_TOOL,
        ToolCheckpoint, ToolTaskInput, UnansweredReason, ValidatedWindow,
    };
    use serde_json::json;

    let default_offered = ToolTaskInput::from_json(&json!({
        "assistant": 1,
        "callId": "c1",
    }))
    .expect("decode ToolTaskInput with default offered");
    assert!(default_offered.offered);

    assert!(ToolCheckpoint::Call.is_gate_parked());
    assert!(ToolCheckpoint::Call.is_exempt_from_abandon());
    let exec_cp = ToolCheckpoint::Execute {
        tool: "t".to_owned(),
        arguments: JsonObject::new(),
        intent_safe: false,
        wake: None,
        checkpoint: None,
    };
    assert!(!exec_cp.is_gate_parked());
    assert!(!exec_cp.is_exempt_from_abandon());
    let parked_cp = ToolCheckpoint::Parked {
        tool: "t".to_owned(),
        arguments: JsonObject::new(),
        checkpoint: json!({}),
    };
    assert!(!parked_cp.is_gate_parked());
    assert!(parked_cp.is_exempt_from_abandon());

    assert!(
        EntryKind::try_new("sys.user")
            .expect("valid sys kind")
            .is_sys_reserved()
    );
    assert!(
        !EntryKind::try_new("ext.note")
            .expect("valid ext kind")
            .is_sys_reserved()
    );

    assert!(ValidatedWindow::try_new(None, 0, 10).is_err());
    assert!(ValidatedWindow::try_new(None, 10, 0).is_err());
    assert!(ValidatedWindow::try_new(None, 10, 5).is_err());
    let win = ValidatedWindow::try_new(None, 3, 9).expect("valid window");
    assert_eq!(win.min(), 3);
    assert_eq!(win.max(), 9);

    assert_eq!(
        BuiltinTaskKind::parse(TASK_GENERATION),
        Some(BuiltinTaskKind::Generation)
    );
    assert_eq!(
        BuiltinTaskKind::parse(TASK_TOOL),
        Some(BuiltinTaskKind::Tool)
    );
    assert_eq!(
        BuiltinTaskKind::parse(TASK_COMPACTION),
        Some(BuiltinTaskKind::Compaction)
    );
    assert_eq!(BuiltinTaskKind::parse("ext.custom"), None);

    for (raw, kind) in [
        ("input", SubmissionKind::Input),
        ("write", SubmissionKind::Write),
        ("continue", SubmissionKind::Continue),
    ] {
        assert_eq!(SubmissionKind::parse(raw), Some(kind));
        assert_eq!(kind.as_str(), raw);
    }
    assert_eq!(SubmissionKind::parse("other"), None);
    assert_eq!(UnansweredReason::Aborted.as_str(), "aborted");
    assert_eq!(UnansweredReason::RunFailed.as_str(), "run_failed");
}

#[test]
fn domain_live_docs_and_typed_delta_cover_boundaries() {
    use pcode_delta::{JsonObject, apply_immutable};
    use pcode_durable_core::CheckpointInfo;
    use pcode_harness_domain::{
        LiveGenerationMessage, LiveState, apply_stream_event_with_ops, diff_json_objects,
        live_doc_spec, submission_settled_signal_spec,
    };
    use pcode_model::ModelStreamEvent;
    use serde_json::json;

    let live_spec = live_doc_spec();
    assert!(live_spec.initial.contains_key("tools"));
    assert!(!(live_spec.checkpoint_when)(
        &live_spec.initial,
        &[],
        CheckpointInfo {
            deltas_since_base: 0,
        }
    ));
    assert!((live_spec.checkpoint_when)(
        &live_spec.initial,
        &[],
        CheckpointInfo {
            deltas_since_base: 64,
        }
    ));

    let sig_spec = submission_settled_signal_spec();
    assert!(sig_spec.is_valid(&json!({ "submissionId": 1, "status": "done" })));
    assert!(!sig_spec.is_valid(&json!(42)));
    assert!(!sig_spec.is_valid(&json!({ "status": "done" })));

    let mut live_msg = LiveGenerationMessage::default();
    assert!(live_msg.is_empty());
    live_msg.apply_stream_event(&ModelStreamEvent::TextDelta {
        delta: "hi".to_owned(),
    });
    assert!(!live_msg.is_empty());

    let mut live_state = LiveState {
        generation_message: Some(LiveGenerationMessage::default()),
        ..LiveState::default()
    };
    let before_live = serde_json::to_value(&live_state).expect("encode before");
    let ops = apply_stream_event_with_ops(
        &mut live_state,
        &ModelStreamEvent::TextDelta {
            delta: "hello".to_owned(),
        },
    )
    .expect("apply stream delta");
    assert_ne!(ops, []);
    let after_live = serde_json::to_value(&live_state).expect("encode after");
    assert_eq!(apply_immutable(Some(&before_live), &ops), Ok(after_live));

    let mut obj_a = JsonObject::new();
    obj_a.insert("k".to_owned(), json!(1));
    let mut obj_b = JsonObject::new();
    obj_b.insert("k".to_owned(), json!(2));
    let obj_ops = diff_json_objects(&obj_a, &obj_b);
    assert_ne!(obj_ops, []);
}

#[test]
fn domain_live_tool_slot_and_compaction_slots_cover_boundaries() {
    use pcode_durable_core::TaskId;
    use pcode_harness_domain::{CompactionStatus, LiveState, ToolSlot, ToolSlotStatus};
    use pcode_harness_public::CompactionReason;
    use serde_json::json;

    let slot_zero = ToolSlot {
        task_id: None,
        call_id: "c1".to_owned(),
        tool_name: "t".to_owned(),
        status: ToolSlotStatus::Pending,
        unoffered: false,
        output: String::new(),
        details: None,
        result_entry_id: None,
        dropped_bytes: 0,
        dropped_lines: 0,
        duration_ms: None,
        diagnostics: Vec::new(),
    };
    let slot_zero_json = serde_json::to_value(&slot_zero).expect("encode zero slot");
    assert!(slot_zero_json.get("droppedBytes").is_none());
    let mut slot_nonzero = slot_zero;
    slot_nonzero.dropped_bytes = 5;
    let slot_nonzero_json = serde_json::to_value(&slot_nonzero).expect("encode nonzero slot");
    assert_eq!(slot_nonzero_json.get("droppedBytes"), Some(&json!(5)));

    let mut st = LiveState::default();
    let t1 = TaskId::new(1).expect("t1");
    let t2 = TaskId::new(2).expect("t2");
    st.upsert_compaction(CompactionStatus {
        task_id: t1,
        trigger: CompactionReason::Manual,
        blocking: false,
        attempt: 1,
        retry: None,
    });
    st.upsert_compaction(CompactionStatus {
        task_id: t2,
        trigger: CompactionReason::Threshold,
        blocking: true,
        attempt: 1,
        retry: None,
    });
    st.upsert_compaction(CompactionStatus {
        task_id: t1,
        trigger: CompactionReason::Manual,
        blocking: false,
        attempt: 2,
        retry: None,
    });
    assert_eq!(st.compactions.len(), 2);
    assert_eq!(st.compactions.first().map(|c| c.attempt), Some(2));
    let removed = st.remove_compaction(t1).expect("remove t1");
    assert_eq!(removed.task_id, t1);
    assert!(st.remove_compaction(t1).is_none());
    assert_eq!(st.compactions.len(), 1);
    assert_eq!(st.compactions.first().map(|c| c.task_id), Some(t2));
}

#[test]
fn compaction_token_estimation_and_thresholds_are_exact() {
    use pcode_harness_domain::estimate_message_tokens;
    use serde_json::json;

    let sys_msg = json!({
        "role": "system",
        "content": "aaaaaaaaaaaaaaaaaaaa",
        "sections": [["sec_key", "bbbbbbbbbbbbbbbbbbbb"], ["del_key", null]],
        "toolsAdded": [{"name": "t1", "description": "desc", "parametersSchema": {"type": "object"}}],
        "toolsRemoved": ["old_tool_name"]
    });
    assert!(estimate_message_tokens(&sys_msg) > 20);
    let sys_bad_sec = json!({
        "role": "system",
        "content": "a",
        "sections": [["only_one"]]
    });
    assert!(estimate_message_tokens(&sys_bad_sec) >= 5);

    let asst_rich = json!({
        "role": "assistant",
        "content": [
            {"type": "thinking", "thinking": "cccccccccccccccccccc"},
            {"type": "toolCall", "id": "1", "name": "search", "arguments": {"query": "dddddddddddddddd"}}
        ]
    });
    assert!(estimate_message_tokens(&asst_rich) > 10);
    let asst_bad_args = json!({
        "role": "assistant",
        "content": [
            {"type": "toolCall", "id": "1", "name": "search", "arguments": "not-an-object"}
        ]
    });
    assert!(estimate_message_tokens(&asst_bad_args) > 5);

    let tr_msg = json!({
        "role": "toolResult",
        "toolCallId": "c1",
        "toolName": "read",
        "content": [{"type": "text", "text": "eeeeeeeeeeeeeeeeeeee"}]
    });
    assert!(estimate_message_tokens(&tr_msg) >= 5);
}

#[test]
fn compaction_thresholds_summary_wrap_and_source_text_are_exact() {
    use pcode_harness_domain::{
        background_compaction_threshold, extract_summary_source_text, wrap_compaction_summary,
    };
    use pcode_harness_public::ResolvedCompactionPolicy;
    use pcode_model::{
        AssistantContentBlock, AssistantMessage, AssistantStopReason, ToolResultMessage,
    };
    use serde_json::json;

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

#[test]
fn context_window_cache_selection_and_system_replacement_are_exact() {
    use pcode_harness_domain::{messages_before_cut, select_compaction_range};
    use pcode_model::{
        AssistantContentBlock, AssistantMessage, AssistantStopReason, SystemMessage,
    };

    let e1 = mk_model_entry(eid(1), "sys.user", &ModelMessage::user_text("u1"), None);
    let e2 = mk_model_entry(
        eid(2),
        "sys.compaction",
        &ModelMessage::user_text("<summary>\nold\n</summary>"),
        Some(eid(2)),
    );
    let e3 = mk_model_entry(eid(3), "sys.user", &ModelMessage::user_text("u2"), None);
    let e4 = mk_model_entry(
        eid(4),
        "sys.assistant",
        &ModelMessage::assistant(AssistantMessage {
            model: "m".to_owned(),
            content: vec![AssistantContentBlock::text("a2")],
            stop_reason: AssistantStopReason::Stop,
            ..AssistantMessage::default()
        }),
        None,
    );
    let e5 = mk_model_entry(eid(5), "sys.user", &ModelMessage::user_text("u3"), None);

    let mut cache = ContextWindowCache::from_active_entries(vec![e1, e2.clone(), e3.clone()]);
    assert_eq!(cache.head_start(), Some(eid(2)));
    assert_eq!(cache.tail_id(), Some(eid(3)));
    assert_eq!(cache.active_entries().len(), 2);
    cache.advance(&[e4.clone(), e5.clone()]);
    assert_eq!(cache.tail_id(), Some(eid(5)));
    assert_eq!(cache.derived(), &derive_context(&[e2, e3, e4, e5]));

    let sel = select_compaction_range(cache.derived(), 1).expect("selection");
    assert_ne!(
        messages_before_cut(cache.derived(), sel.first_kept).len(),
        0
    );

    let sys_entry = mk_model_entry(
        eid(10),
        "sys.system",
        &ModelMessage::System(SystemMessage {
            content: String::new(),
            sections: vec![("s1".to_owned(), Some("v1".to_owned()))],
            tools_added: Vec::new(),
            tools_removed: Vec::new(),
        }),
        None,
    );
    let user_before = mk_model_entry(eid(9), "sys.user", &ModelMessage::user_text("early"), None);
    let replace_sys = EntryRecord {
        id: eid(11),
        conversation_id: cid(),
        kind: "ext.edit".to_owned(),
        model: None,
        data: None,
        head: None,
        edits: vec![ContextEdit::Replace {
            target: eid(9),
            messages: vec![
                ModelMessage::system_text("replaced-sys")
                    .to_json()
                    .expect("encode"),
            ],
        }],
        by_task_id: None,
    };
    let derived_replaced = derive_context(&[user_before, sys_entry, replace_sys]);
    assert_eq!(derived_replaced.messages.len(), 2);
}

#[test]
fn prompt_diff_ordering_replay_and_plan_edge_cases_are_exact() {
    use pcode_harness_domain::{PromptDiff, order_sections};
    use pcode_model::ModelToolDeclaration;
    use serde_json::json;

    assert!(PromptDiff::default().is_empty());
    assert!(
        !(PromptDiff {
            set_sections: vec![("k".to_owned(), "v".to_owned())],
            ..PromptDiff::default()
        })
        .is_empty()
    );
    assert!(
        !(PromptDiff {
            removed_sections: vec!["k".to_owned()],
            ..PromptDiff::default()
        })
        .is_empty()
    );
    assert!(
        !(PromptDiff {
            set_tools: vec![ModelToolDeclaration {
                name: "t".to_owned(),
                description: "d".to_owned(),
                parameters_schema: json!({}),
            }],
            ..PromptDiff::default()
        })
        .is_empty()
    );
    assert!(
        !(PromptDiff {
            removed_tools: vec!["t".to_owned()],
            ..PromptDiff::default()
        })
        .is_empty()
    );
    assert!(
        !(PromptDiff {
            omit_entries: vec![eid(1)],
            ..PromptDiff::default()
        })
        .is_empty()
    );
    assert!(
        !(PromptDiff {
            is_baseline: true,
            ..PromptDiff::default()
        })
        .is_empty()
    );

    let ordered = order_sections(&[
        ("instructions".to_owned(), "i".to_owned()),
        ("a".to_owned(), "1".to_owned()),
    ]);
    assert_eq!(
        ordered,
        vec![
            ("a".to_owned(), "1".to_owned()),
            ("instructions".to_owned(), "i".to_owned()),
        ]
    );
    let already_last = order_sections(&[
        ("a".to_owned(), "1".to_owned()),
        ("instructions".to_owned(), "i".to_owned()),
    ]);
    assert_eq!(already_last, ordered);
}

#[test]
fn prompt_replay_and_plan_system_prompt_diff_cover_boundaries() {
    use pcode_harness_domain::{plan_system_prompt_diff, replay_sections};
    use pcode_model::SystemMessage;

    let replayed = replay_sections(&[
        ModelMessage::System(SystemMessage {
            content: String::new(),
            sections: vec![
                ("keep".to_owned(), Some("1".to_owned())),
                ("drop".to_owned(), Some("2".to_owned())),
            ],
            tools_added: Vec::new(),
            tools_removed: Vec::new(),
        })
        .to_json()
        .expect("s1"),
        ModelMessage::System(SystemMessage {
            content: String::new(),
            sections: vec![("drop".to_owned(), None)],
            tools_added: Vec::new(),
            tools_removed: Vec::new(),
        })
        .to_json()
        .expect("s2"),
    ]);
    assert_eq!(replayed, vec![("keep".to_owned(), "1".to_owned())]);

    let pre_sys = mk_model_entry(
        eid(20),
        "sys.system",
        &ModelMessage::system_text("old"),
        None,
    );
    let head_e = mk_model_entry(
        eid(22),
        "sys.compaction",
        &ModelMessage::user_text("<summary>\ns\n</summary>"),
        Some(eid(20)),
    );
    let post_sys = mk_model_entry(
        eid(23),
        "sys.system",
        &ModelMessage::system_text("new"),
        None,
    );
    let active_no_post = vec![pre_sys.clone(), head_e.clone()];
    let d_no_post = derive_context(&active_no_post);
    let diff_base = plan_system_prompt_diff(&d_no_post, &active_no_post, &[], &[], &[], &[]);
    assert!(diff_base.is_baseline);
    assert_eq!(diff_base.omit_entries, vec![eid(20)]);

    let active_with_post = vec![pre_sys, head_e, post_sys];
    let d_with_post = derive_context(&active_with_post);
    let diff_inc = plan_system_prompt_diff(&d_with_post, &active_with_post, &[], &[], &[], &[]);
    assert!(!diff_inc.is_baseline);
}
