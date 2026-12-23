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
