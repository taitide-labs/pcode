use pcode_delta::{JsonObject, JsonValue};
use pcode_harness_domain::{
    AssistantStopReason, BoundaryKind, CompactionCheckpoint, ENTRY_ASSISTANT, ENTRY_COMPACTION,
    ENTRY_RESET, ENTRY_TOOL_RESULT, ENTRY_USER, GenerationCheckpoint, InboxState, ModelMessage,
    ModelToolCall, ToolCheckpoint, compute_system_prompt_diff, decode_entry_draft, derive_context,
    encode_entry_draft, has_queued_reset, is_display_only_write, is_stale_head_write,
    messages_before_cut, select_boundary, select_compaction_range,
    should_trigger_threshold_compaction, withdraw_on_abort,
};
use pcode_harness_public::{InboxItem, OnAbortPolicy, QueueMode, RetrySettings};
use pcode_harness_session::{
    ContextEdit, ConversationId, EntryDraft, EntryHead, EntryId, EntryRecord, SubmissionId, TaskId,
};
use serde_json::json;
use std::collections::BTreeMap;

fn sid(raw: u64) -> SubmissionId {
    SubmissionId::new(raw).unwrap_or_else(|| unreachable!())
}

fn eid(raw: u64) -> EntryId {
    EntryId::new(raw).unwrap_or_else(|| unreachable!())
}

fn cid(raw: u64) -> ConversationId {
    ConversationId::new(raw).unwrap_or_else(|| unreachable!())
}

fn tid(raw: u64) -> TaskId {
    TaskId::new(raw).unwrap_or_else(|| unreachable!())
}

fn make_entry(id: u64, kind: &str, msg: &ModelMessage) -> EntryRecord {
    EntryRecord {
        id: eid(id),
        conversation_id: cid(1),
        kind: kind.to_owned(),
        model: Some(vec![msg.to_json()]),
        data: None,
        head: None,
        edits: Vec::new(),
        by_task_id: None,
    }
}

#[test]
fn checkpoints_and_model_messages_roundtrip_strictly() {
    let gen_cp = GenerationCheckpoint::Tools {
        assistant: eid(42),
        tools: vec![tid(10)],
        pending: vec!["c2".to_owned()],
        offered_tools: vec!["read".to_owned()],
    };
    let encoded = gen_cp.to_json();
    assert!(encoded.is_ok());
    if let Ok(val) = encoded {
        assert_eq!(val.get("phase").and_then(JsonValue::as_str), Some("tools"));
        assert_eq!(GenerationCheckpoint::from_json(&val), Ok(gen_cp));
    }

    let tool_cp = ToolCheckpoint::Call;
    if let Ok(val) = tool_cp.to_json() {
        assert_eq!(ToolCheckpoint::from_json(&val), Ok(tool_cp));
    }

    let comp_cp = CompactionCheckpoint::Summarize {
        tail: eid(99),
        first_kept: eid(50),
        attempt: 1,
    };
    if let Ok(val) = comp_cp.to_json() {
        assert_eq!(CompactionCheckpoint::from_json(&val), Ok(comp_cp));
    }

    let msg = ModelMessage::Assistant {
        stop_reason: AssistantStopReason::ToolUse,
        content: String::new(),
        tool_calls: vec![ModelToolCall {
            id: "call_1".to_owned(),
            name: "read".to_owned(),
            arguments: JsonObject::new(),
        }],
    };
    assert_eq!(ModelMessage::from_json(&msg.to_json()), Some(msg));
}

#[test]
fn retry_settings_exponential_backoff_caps_at_max() {
    let policy = RetrySettings {
        max_retries: 4,
        base_delay_ms: 1_000,
        max_delay_ms: 5_000,
    };
    assert_eq!(policy.delay_ms(0), 1_000);
    assert_eq!(policy.delay_ms(1), 2_000);
    assert_eq!(policy.delay_ms(2), 4_000);
    assert_eq!(policy.delay_ms(3), 5_000);
    assert_eq!(policy.delay_ms(20), 5_000);
}

#[test]
fn post_tools_boundary_selects_writes_and_steers_leaving_follow_ups() {
    let inbox = InboxState {
        items: vec![
            InboxItem::Write {
                id: sid(1),
                entry: JsonObject::new(),
            },
            InboxItem::FollowUp {
                id: sid(2),
                content: "later".to_owned(),
                entry_kind: None,
                entry_data: None,
                on_abort: OnAbortPolicy::Withdraw,
            },
            InboxItem::Steer {
                id: sid(3),
                content: "first steer".to_owned(),
                entry_kind: None,
                entry_data: None,
                on_abort: OnAbortPolicy::Withdraw,
            },
            InboxItem::Steer {
                id: sid(4),
                content: "second steer".to_owned(),
                entry_kind: None,
                entry_data: None,
                on_abort: OnAbortPolicy::Keep,
            },
        ],
    };

    let sel_one = select_boundary(
        &inbox,
        BoundaryKind::PostTools,
        QueueMode::OneAtATime,
        QueueMode::OneAtATime,
    );
    assert_eq!(sel_one.writes.len(), 1);
    assert_eq!(sel_one.user_items.len(), 1);
    assert_eq!(
        sel_one.user_items.first().map(InboxItem::submission_id),
        Some(sid(3))
    );
    assert_eq!(sel_one.remaining.len(), 2);

    let sel_all = select_boundary(
        &inbox,
        BoundaryKind::PostTools,
        QueueMode::All,
        QueueMode::OneAtATime,
    );
    assert_eq!(sel_all.user_items.len(), 2);
    assert_eq!(sel_all.remaining.len(), 1);
    assert_eq!(
        sel_all.remaining.first().map(InboxItem::submission_id),
        Some(sid(2))
    );
}

#[test]
fn final_boundary_drains_steers_before_follow_ups() {
    let inbox = InboxState {
        items: vec![
            InboxItem::FollowUp {
                id: sid(1),
                content: "f1".to_owned(),
                entry_kind: None,
                entry_data: None,
                on_abort: OnAbortPolicy::Withdraw,
            },
            InboxItem::Steer {
                id: sid(2),
                content: "s1".to_owned(),
                entry_kind: None,
                entry_data: None,
                on_abort: OnAbortPolicy::Withdraw,
            },
        ],
    };
    let sel = select_boundary(
        &inbox,
        BoundaryKind::Final,
        QueueMode::OneAtATime,
        QueueMode::OneAtATime,
    );
    assert_eq!(sel.user_items.len(), 2);
    assert_eq!(
        sel.user_items.first().map(InboxItem::submission_id),
        Some(sid(1))
    );
    assert_eq!(
        sel.user_items.get(1).map(InboxItem::submission_id),
        Some(sid(2))
    );
    assert_eq!(sel.remaining, [] as [InboxItem; 0]);
}

#[test]
fn abort_withdrawal_preserves_writes_and_keep_inputs() {
    let inbox = InboxState {
        items: vec![
            InboxItem::Write {
                id: sid(1),
                entry: JsonObject::new(),
            },
            InboxItem::Steer {
                id: sid(2),
                content: "drop me".to_owned(),
                entry_kind: None,
                entry_data: None,
                on_abort: OnAbortPolicy::Withdraw,
            },
            InboxItem::FollowUp {
                id: sid(3),
                content: "keep me".to_owned(),
                entry_kind: None,
                entry_data: None,
                on_abort: OnAbortPolicy::Keep,
            },
        ],
    };
    let (withdrawn, retained) = withdraw_on_abort(&inbox);
    assert_eq!(withdrawn.len(), 1);
    assert_eq!(
        withdrawn.first().map(InboxItem::submission_id),
        Some(sid(2))
    );
    assert_eq!(retained.len(), 2);
}

#[test]
fn display_only_write_and_stale_head_checks() {
    let display_draft = EntryDraft {
        kind: "app.note".to_owned(),
        model: None,
        data: Some(json!({"note": "hi"})),
        head: None,
        edits: Vec::new(),
        by_task_id: None,
    };
    assert!(is_display_only_write(&display_draft));

    let model_draft = EntryDraft {
        kind: ENTRY_USER.to_owned(),
        model: Some(vec![
            ModelMessage::User {
                content: "hi".to_owned(),
            }
            .to_json(),
        ]),
        data: None,
        head: None,
        edits: Vec::new(),
        by_task_id: None,
    };
    assert!(!is_display_only_write(&model_draft));

    assert!(is_stale_head_write(
        Some(EntryHead::Entry(eid(5))),
        Some(eid(8))
    ));
    assert!(!is_stale_head_write(
        Some(EntryHead::Entry(eid(8))),
        Some(eid(8))
    ));
    assert!(!is_stale_head_write(
        Some(EntryHead::SelfEntry),
        Some(eid(100))
    ));
}

#[test]
fn prompt_diff_tracks_changes_and_omits_unchanged_sections() {
    let mut prev_s = BTreeMap::new();
    prev_s.insert("base".to_owned(), "v1".to_owned());
    prev_s.insert("old".to_owned(), "bye".to_owned());
    let mut next_s = BTreeMap::new();
    next_s.insert("base".to_owned(), "v1".to_owned());
    next_s.insert("new".to_owned(), "hello".to_owned());

    let diff = compute_system_prompt_diff(&prev_s, &next_s, &BTreeMap::new(), &BTreeMap::new());
    assert!(!diff.is_empty());
    assert_eq!(diff.set_sections.len(), 1);
    assert_eq!(
        diff.set_sections.get("new").map(String::as_str),
        Some("hello")
    );
    assert_eq!(diff.removed_sections, vec!["old".to_owned()]);

    let empty = compute_system_prompt_diff(&next_s, &next_s, &BTreeMap::new(), &BTreeMap::new());
    assert!(empty.is_empty());
}

#[test]
fn compaction_never_cuts_between_assistant_and_tool_result_and_supports_o1_reextract() {
    let entries = vec![
        make_entry(
            1,
            ENTRY_USER,
            &ModelMessage::User {
                content: "A".repeat(400),
            },
        ),
        make_entry(
            2,
            ENTRY_ASSISTANT,
            &ModelMessage::Assistant {
                stop_reason: AssistantStopReason::ToolUse,
                content: "calling".to_owned(),
                tool_calls: vec![ModelToolCall {
                    id: "c1".to_owned(),
                    name: "read".to_owned(),
                    arguments: JsonObject::new(),
                }],
            },
        ),
        make_entry(
            3,
            ENTRY_USER,
            &ModelMessage::User {
                content: "interleaved steer".to_owned(),
            },
        ),
        make_entry(
            4,
            ENTRY_TOOL_RESULT,
            &ModelMessage::ToolResult {
                call_id: "c1".to_owned(),
                tool_name: "read".to_owned(),
                content: "B".repeat(200),
                is_error: false,
            },
        ),
        make_entry(
            5,
            ENTRY_ASSISTANT,
            &ModelMessage::Assistant {
                stop_reason: AssistantStopReason::Stop,
                content: "done".to_owned(),
                tool_calls: Vec::new(),
            },
        ),
    ];

    let ctx = derive_context(&entries);
    let sel = select_compaction_range(&ctx, 60);
    assert!(sel.is_some());
    if let Some(s) = sel {
        assert_ne!(s.first_kept, eid(4));
        assert_eq!(s.first_kept, eid(3));
        assert_eq!(
            messages_before_cut(&ctx, s.first_kept),
            s.messages_to_summarize
        );
    }
    assert!(should_trigger_threshold_compaction(&ctx, 60, Some(50)));
    assert!(!should_trigger_threshold_compaction(
        &ctx,
        60,
        Some(100_000)
    ));
}

#[test]
fn compaction_cutpoint_allows_user_before_new_assistant_tool_round_and_rejects_user_before_orphan_tool_result()
 {
    let safe_ctx = pcode_harness_domain::DerivedContext {
        head: None,
        messages: Vec::new(),
        contributions: vec![
            pcode_harness_domain::EntryContribution {
                entry_id: eid(1),
                messages: vec![json!({ "role": "user", "content": "A".repeat(400) })],
            },
            pcode_harness_domain::EntryContribution {
                entry_id: eid(2),
                messages: vec![json!({ "role": "user", "content": "U".repeat(200) })],
            },
            pcode_harness_domain::EntryContribution {
                entry_id: eid(3),
                messages: vec![json!({ "role": "assistant", "content": "a" })],
            },
            pcode_harness_domain::EntryContribution {
                entry_id: eid(4),
                messages: vec![json!({ "role": "toolResult", "content": "ok" })],
            },
        ],
    };
    let safe_sel = select_compaction_range(&safe_ctx, 40).expect("valid user cutpoint");
    assert_eq!(
        safe_sel.first_kept,
        eid(2),
        "user entry followed by a fresh assistant and its toolResult is a safe cutpoint"
    );

    let unsafe_user_ctx = pcode_harness_domain::DerivedContext {
        head: None,
        messages: Vec::new(),
        contributions: vec![
            pcode_harness_domain::EntryContribution {
                entry_id: eid(1),
                messages: vec![json!({ "role": "user", "content": "A".repeat(400) })],
            },
            pcode_harness_domain::EntryContribution {
                entry_id: eid(2),
                messages: vec![json!({ "role": "assistant", "content": "B".repeat(200) })],
            },
            pcode_harness_domain::EntryContribution {
                entry_id: eid(3),
                messages: vec![json!({ "role": "user", "content": "interleaved steer" })],
            },
            pcode_harness_domain::EntryContribution {
                entry_id: eid(4),
                messages: vec![json!({ "role": "toolResult", "content": "result for e2" })],
            },
        ],
    };
    let unsafe_sel =
        select_compaction_range(&unsafe_user_ctx, 20).expect("fallback to assistant cutpoint");
    assert_eq!(
        unsafe_sel.first_kept,
        eid(2),
        "user entry immediately preceding an earlier assistant's toolResult must not be chosen as cutpoint"
    );
}

#[test]
fn messages_before_cut_includes_prior_head_summary_and_excludes_system_messages() {
    let ctx = pcode_harness_domain::DerivedContext {
        head: Some(eid(1)),
        messages: Vec::new(),
        contributions: vec![
            pcode_harness_domain::EntryContribution {
                entry_id: eid(1),
                messages: vec![json!({ "role": "user", "content": "[old summary marker]" })],
            },
            pcode_harness_domain::EntryContribution {
                entry_id: eid(2),
                messages: vec![json!({ "role": "system", "content": "sys prompt" })],
            },
            pcode_harness_domain::EntryContribution {
                entry_id: eid(3),
                messages: vec![json!({ "role": "user", "content": "early question" })],
            },
            pcode_harness_domain::EntryContribution {
                entry_id: eid(4),
                messages: vec![json!({ "role": "user", "content": "recent question" })],
            },
        ],
    };

    let extracted = messages_before_cut(&ctx, eid(4));
    assert_eq!(
        extracted,
        vec![
            json!({ "role": "user", "content": "[old summary marker]" }),
            json!({ "role": "user", "content": "early question" }),
        ],
        "messages_before_cut must include prior head summary, omit system messages, and preserve order"
    );
    let sel = select_compaction_range(&ctx, 1).expect("select range after head marker");
    assert_eq!(sel.first_kept, eid(4));
    assert_eq!(sel.messages_to_summarize, extracted);

    let head_and_one = pcode_harness_domain::DerivedContext {
        head: Some(eid(1)),
        messages: Vec::new(),
        contributions: vec![
            pcode_harness_domain::EntryContribution {
                entry_id: eid(1),
                messages: vec![json!({ "role": "user", "content": "[old summary marker]" })],
            },
            pcode_harness_domain::EntryContribution {
                entry_id: eid(2),
                messages: vec![json!({ "role": "user", "content": "only one message" })],
            },
        ],
    };
    assert_eq!(
        select_compaction_range(&head_and_one, 1),
        None,
        "head marker alone plus a single non-marker entry must not produce a compaction cutpoint"
    );
}

#[test]
fn entry_draft_encode_decode_roundtrips_heads_edits_and_detects_queued_reset() {
    let self_reset = EntryDraft {
        kind: ENTRY_RESET.to_owned(),
        model: Some(vec![json!({ "role": "user", "content": "handoff" })]),
        data: Some(json!({ "reason": "manual" })),
        head: Some(EntryHead::SelfEntry),
        edits: vec![ContextEdit::Omit { target: eid(2) }],
        by_task_id: TaskId::new(9),
    };
    let encoded_reset = encode_entry_draft(&self_reset);
    assert_eq!(
        decode_entry_draft(&encoded_reset),
        Some(self_reset),
        "SelfEntry reset draft with edits must roundtrip faithfully"
    );

    let anchored = EntryDraft {
        kind: ENTRY_COMPACTION.to_owned(),
        model: None,
        data: None,
        head: Some(EntryHead::Entry(eid(5))),
        edits: Vec::new(),
        by_task_id: None,
    };
    let encoded_anchored = encode_entry_draft(&anchored);
    assert_eq!(
        decode_entry_draft(&encoded_anchored),
        Some(anchored),
        "numeric EntryHead draft must roundtrip without collapsing to SelfEntry"
    );

    let inbox_with_reset = InboxState {
        items: vec![InboxItem::Write {
            id: sid(1),
            entry: encoded_reset,
        }],
    };
    assert!(
        has_queued_reset(&inbox_with_reset),
        "queued SelfEntry write must be detected as a pending reset"
    );
    let inbox_without_reset = InboxState {
        items: vec![InboxItem::Write {
            id: sid(2),
            entry: encoded_anchored,
        }],
    };
    assert!(
        !has_queued_reset(&inbox_without_reset),
        "anchored non-self head write must not be treated as a reset"
    );
}
