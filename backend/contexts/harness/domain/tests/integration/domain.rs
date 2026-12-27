#![expect(
    clippy::expect_used,
    reason = "domain unit tests fail loudly on invalid fixture setup"
)]

use pcode_delta::{JsonObject, JsonValue};
use pcode_durable_core::{
    ContextEdit, ConversationId, EntryDraft, EntryHead, EntryId, EntryRecord, SubmissionId, TaskId,
};
use pcode_extension::{OutputRetain, ReplayPolicy, ToolCaller, ToolDescriptor, ToolOutputLimits};
use pcode_harness_domain::{
    AssistantContentBlock, AssistantMessage, AssistantStopReason, BoundaryKind,
    CompactionCheckpoint, ENTRY_ASSISTANT, ENTRY_COMPACTION, ENTRY_RESET, ENTRY_SYSTEM,
    ENTRY_TOOL_RESULT, ENTRY_USER, GenerationCheckpoint, InboxState, LiveGenerationMessage,
    ModelMessage, ModelToolDeclaration, SystemMessage, ThinkingBlock, ThresholdCompactionDecision,
    ToolCallBlock, ToolCheckpoint, ToolSlot, ToolSlotStatus, UserContentBlock, UserMessage,
    compute_system_prompt_diff, decode_entry_draft, derive_context, encode_entry_draft,
    estimate_message_tokens, evaluate_threshold_compaction, extract_summary_source_text,
    has_queued_reset, is_display_only_write, is_stale_head_write, messages_before_cut,
    order_sections, plan_system_prompt_diff, replay_sections, select_boundary,
    select_compaction_range, should_trigger_threshold_compaction, withdraw_on_abort,
};
use pcode_harness_public::{
    InboxItem, OnAbortPolicy, QueueMode, ResolvedCompactionPolicy, RetrySettings, ToolExecutionMode,
};
use pcode_model::ModelStreamEvent;
use serde_json::json;

fn sid(raw: u64) -> SubmissionId {
    SubmissionId::new(raw).expect("non-zero submission id")
}

fn eid(raw: u64) -> EntryId {
    EntryId::new(raw).expect("non-zero entry id")
}

fn cid(raw: u64) -> ConversationId {
    ConversationId::new(raw).expect("non-zero conversation id")
}

fn tid(raw: u64) -> TaskId {
    TaskId::new(raw).expect("non-zero task id")
}

fn make_entry(id: u64, kind: &str, msg: &ModelMessage) -> EntryRecord {
    EntryRecord {
        id: eid(id),
        conversation_id: cid(1),
        kind: kind.to_owned(),
        model: Some(vec![msg.clone()]),
        data: None,
        head: None,
        edits: Vec::new(),
        by_task_id: None,
    }
}

fn sample_tool(name: &str, desc: &str) -> ModelToolDeclaration {
    ModelToolDeclaration {
        name: name.to_owned(),
        description: desc.to_owned(),
        parameters_schema: json!({ "type": "object" }),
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
    let val = gen_cp.to_json().expect("encode generation checkpoint");
    assert_eq!(val.get("phase").and_then(JsonValue::as_str), Some("tools"));
    assert_eq!(GenerationCheckpoint::from_json(&val), Ok(gen_cp));

    let tool_cp = ToolCheckpoint::call_initial();
    let tool_val = tool_cp.to_json().expect("encode tool checkpoint");
    assert_eq!(ToolCheckpoint::from_json(&tool_val), Ok(tool_cp));

    let comp_cp = CompactionCheckpoint::Summarize {
        tail: eid(99),
        first_kept: eid(50),
        attempt: 1,
        model: pcode_model::ModelRef::default(),
        thinking_level: None,
    };
    let comp_val = comp_cp.to_json().expect("encode compaction checkpoint");
    assert_eq!(CompactionCheckpoint::from_json(&comp_val), Ok(comp_cp));

    let msg = ModelMessage::Assistant(AssistantMessage {
        api: "anthropic-messages".to_owned(),
        provider: "anthropic".to_owned(),
        model: "claude-sonnet".to_owned(),
        content: vec![
            AssistantContentBlock::thinking("plan"),
            AssistantContentBlock::tool_call("call_1", "read", JsonObject::new()),
        ],
        stop_reason: AssistantStopReason::ToolUse,
        ..AssistantMessage::default()
    });
    let json_msg = msg.to_json().expect("encode model message");
    assert_eq!(ModelMessage::from_json(&json_msg).expect("decode"), msg);
}

#[test]
fn live_generation_message_streams_blocks_and_converts_to_aborted_assistant() {
    let mut live = LiveGenerationMessage::new(
        "anthropic-messages",
        "anthropic",
        "claude-sonnet",
        Some("medium".to_owned()),
    );
    live.apply_stream_event(&ModelStreamEvent::ThinkingDelta {
        content_index: 0,
        delta: "step 1 ".to_owned(),
    });
    live.apply_stream_event(&ModelStreamEvent::ThinkingDelta {
        content_index: 0,
        delta: "step 2".to_owned(),
    });
    live.apply_stream_event(&ModelStreamEvent::ThinkingSignature {
        content_index: 0,
        signature: "sig-1".to_owned(),
    });
    live.apply_stream_event(&ModelStreamEvent::ThinkingEnd { content_index: 0 });
    live.apply_stream_event(&ModelStreamEvent::TextDelta {
        content_index: 1,
        delta: "hello ".to_owned(),
    });
    live.apply_stream_event(&ModelStreamEvent::TextDelta {
        content_index: 1,
        delta: "world".to_owned(),
    });
    live.apply_stream_event(&ModelStreamEvent::TextEnd { content_index: 1 });
    live.apply_stream_event(&ModelStreamEvent::ToolCallStart {
        content_index: 2,
        id: "c1".to_owned(),
        name: "read".to_owned(),
    });
    live.apply_stream_event(&ModelStreamEvent::ToolCallDelta {
        content_index: 2,
        id: "c1".to_owned(),
        arguments_delta: "{\"path\":\"a.rs\"}".to_owned(),
    });
    live.apply_stream_event(&ModelStreamEvent::ToolCallEnd {
        content_index: 2,
        id: "c1".to_owned(),
    });
    live.apply_stream_event(&ModelStreamEvent::ToolCallStart {
        content_index: 3,
        id: "c2".to_owned(),
        name: "write".to_owned(),
    });
    live.apply_stream_event(&ModelStreamEvent::ToolCallDelta {
        content_index: 3,
        id: "c2".to_owned(),
        arguments_delta: "{\"path\":".to_owned(),
    });

    assert_eq!(live.text_content(), "hello world");
    let aborted = live.into_aborted_assistant(Some("user abort".to_owned()));
    assert_eq!(aborted.stop_reason, AssistantStopReason::Aborted);
    assert_eq!(aborted.model, "claude-sonnet");
    assert_eq!(aborted.error_message.as_deref(), Some("user abort"));
    assert_eq!(aborted.content.len(), 4);
    assert_eq!(
        aborted.content.first(),
        Some(&AssistantContentBlock::Thinking(ThinkingBlock {
            thinking: "step 1 step 2".to_owned(),
            thinking_signature: Some("sig-1".to_owned()),
            redacted: false,
        }))
    );
    assert_eq!(
        aborted.content.get(2),
        Some(&AssistantContentBlock::ToolCall(ToolCallBlock {
            id: "c1".to_owned(),
            name: "read".to_owned(),
            arguments: serde_json::from_value(json!({"path": "a.rs"})).expect("object"),
            thought_signature: None,
            namespace: None,
            arguments_error: None,
        }))
    );
    match aborted.content.get(3) {
        Some(AssistantContentBlock::ToolCall(call)) => {
            assert_eq!(call.id, "c2");
            assert!(
                call.arguments_error.is_some(),
                "incomplete streamed arguments must record arguments_error on abort"
            );
        }
        other => panic!("expected tool call block, got {other:?}"),
    }
}

#[test]
fn tool_slot_roundtrips_details_field() {
    let slot = ToolSlot {
        task_id: Some(tid(7)),
        call_id: "c1".to_owned(),
        tool_name: "bash".to_owned(),
        status: ToolSlotStatus::Running,
        unoffered: false,
        output: "partial".to_owned(),
        details: Some(json!({"exitCode": 0})),
        result_entry_id: None,
        dropped_bytes: 0,
        dropped_lines: 0,
        duration_ms: Some(12),
        diagnostics: Vec::new(),
    };
    let encoded = serde_json::to_value(&slot).expect("encode tool slot");
    assert_eq!(encoded.get("details"), Some(&json!({"exitCode": 0})));
    assert_eq!(
        serde_json::from_value::<ToolSlot>(encoded).expect("decode tool slot"),
        slot
    );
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
fn post_tools_boundary_selects_writes_and_steers_leaving_follow_ups_with_multimodal_content() {
    let inbox = InboxState {
        items: vec![
            InboxItem::Write {
                id: sid(1),
                entry: JsonObject::new(),
            },
            InboxItem::FollowUp {
                id: sid(2),
                content: vec![UserContentBlock::text("later")],
                entry_kind: None,
                entry_data: None,
                on_abort: OnAbortPolicy::Withdraw,
            },
            InboxItem::Steer {
                id: sid(3),
                content: vec![
                    UserContentBlock::text("look at this"),
                    UserContentBlock::image("aW1hZ2U=", "image/png"),
                ],
                entry_kind: None,
                entry_data: None,
                on_abort: OnAbortPolicy::Withdraw,
            },
            InboxItem::Steer {
                id: sid(4),
                content: vec![UserContentBlock::text("second steer")],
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
                content: vec![UserContentBlock::text("f1")],
                entry_kind: None,
                entry_data: None,
                on_abort: OnAbortPolicy::Withdraw,
            },
            InboxItem::Steer {
                id: sid(2),
                content: vec![UserContentBlock::text("s1")],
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
    assert_eq!(sel.remaining, []);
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
                content: vec![UserContentBlock::text("drop me")],
                entry_kind: None,
                entry_data: None,
                on_abort: OnAbortPolicy::Withdraw,
            },
            InboxItem::FollowUp {
                id: sid(3),
                content: vec![UserContentBlock::text("keep me")],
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
        model: Some(vec![ModelMessage::user_text("hi")]),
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
fn prompt_diff_preserves_order_with_instructions_last_and_strips_tool_metadata() {
    let ordered = order_sections(&[
        ("instructions".to_owned(), "Be concise.".to_owned()),
        ("z_first".to_owned(), "v1".to_owned()),
        ("a_second".to_owned(), "v2".to_owned()),
        ("z_first".to_owned(), "v1_updated".to_owned()),
    ]);
    assert_eq!(
        ordered,
        vec![
            ("z_first".to_owned(), "v1_updated".to_owned()),
            ("a_second".to_owned(), "v2".to_owned()),
            ("instructions".to_owned(), "Be concise.".to_owned()),
        ]
    );

    let tool_v1 = ToolDescriptor {
        name: "read".to_owned(),
        description: "Read file".to_owned(),
        parameters_schema: json!({"type": "object"}),
        replay_policy: ReplayPolicy::Safe,
        callers: vec![ToolCaller::Model],
        deferred: false,
        namespace: Some("fs".to_owned()),
        structured_output_schema: None,
        execution_mode: Some(ToolExecutionMode::Parallel),
        output_limits: Some(ToolOutputLimits {
            max_bytes: Some(1024),
            max_lines: Some(100),
            retain: OutputRetain::Head,
        }),
    };
    let tool_v1_meta_changed = ToolDescriptor {
        replay_policy: ReplayPolicy::Unsafe,
        callers: vec![ToolCaller::Model, ToolCaller::Tools],
        deferred: true,
        namespace: Some("other".to_owned()),
        execution_mode: Some(ToolExecutionMode::Sequential),
        output_limits: None,
        ..tool_v1.clone()
    };

    let diff_meta_only = compute_system_prompt_diff(
        &ordered,
        &[
            ("a_second".to_owned(), "v2".to_owned()),
            ("z_first".to_owned(), "v1_updated".to_owned()),
            ("instructions".to_owned(), "Be concise.".to_owned()),
        ],
        &[
            tool_v1.to_model_declaration(),
            sample_tool("write", "Write"),
        ],
        &[
            sample_tool("write", "Write"),
            tool_v1_meta_changed.to_model_declaration(),
        ],
    );
    assert!(
        diff_meta_only.is_empty(),
        "order-only and metadata-only changes must not invalidate KV cache"
    );

    let diff_tool_changed = compute_system_prompt_diff(
        &ordered,
        &ordered,
        &[sample_tool("read", "Read v1")],
        &[sample_tool("read", "Read v2")],
    );
    assert_eq!(diff_tool_changed.removed_tools, vec!["read".to_owned()]);
    assert_eq!(
        diff_tool_changed.set_tools,
        vec![sample_tool("read", "Read v2")]
    );
}

#[test]
fn plan_system_prompt_diff_emits_baseline_and_omits_pre_head_system_entries() {
    let old_sys = make_entry(
        2,
        ENTRY_SYSTEM,
        &ModelMessage::System(SystemMessage {
            content: String::new(),
            sections: vec![("workspace".to_owned(), Some("pcode".to_owned()))],
            ..SystemMessage::default()
        }),
    );
    let mut head = make_entry(3, ENTRY_COMPACTION, &ModelMessage::user_text("summary"));
    head.head = Some(eid(2));

    let active = vec![head.clone(), old_sys.clone()];
    let ctx = derive_context(&[old_sys.clone(), head.clone()]);
    let sections = vec![
        ("instructions".to_owned(), "Be terse.".to_owned()),
        ("workspace".to_owned(), "pcode".to_owned()),
    ];
    let tools = vec![sample_tool("read", "Read")];
    let plan = plan_system_prompt_diff(&ctx, &active, &sections, &sections, &tools, &tools);
    assert!(plan.is_baseline);
    assert!(!plan.is_empty());
    assert_eq!(plan.omit_entries, vec![eid(2)]);
    assert_eq!(plan.to_edits(), vec![ContextEdit::Omit { target: eid(2) }]);
    assert_eq!(
        plan.set_sections,
        vec![
            ("workspace".to_owned(), "pcode".to_owned()),
            ("instructions".to_owned(), "Be terse.".to_owned()),
        ]
    );
    assert_eq!(plan.set_tools, tools);

    let post_sys = make_entry(
        4,
        ENTRY_SYSTEM,
        &ModelMessage::System(SystemMessage {
            content: String::new(),
            sections: plan.to_section_patches(),
            tools_added: tools.clone(),
            ..SystemMessage::default()
        }),
    );
    let replayed = replay_sections(&post_sys.model.clone().unwrap_or_default());
    assert_eq!(replayed, plan.set_sections);

    let active_with_post = vec![head, old_sys, post_sys];
    let steady = plan_system_prompt_diff(
        &ctx,
        &active_with_post,
        &replayed,
        &sections,
        &tools,
        &tools,
    );
    assert!(steady.is_empty());
}

#[test]
fn compaction_supports_multimodal_estimation_and_policy_thresholds() {
    let huge_image = ModelMessage::User(UserMessage {
        content: vec![
            UserContentBlock::text("caption"),
            UserContentBlock::image("A".repeat(200_000), "image/png"),
        ],
    });
    assert_eq!(
        estimate_message_tokens(&huge_image),
        (7 + 4_800) / 4,
        "image token estimation must ignore raw base64 payload size"
    );

    let thinking_asst = ModelMessage::Assistant(AssistantMessage {
        model: "m".to_owned(),
        content: vec![
            AssistantContentBlock::thinking("secret chain of thought"),
            AssistantContentBlock::text("visible answer"),
        ],
        stop_reason: AssistantStopReason::Stop,
        ..AssistantMessage::default()
    });
    let sys_msg = ModelMessage::system_text("system prompt");
    let summary_src = extract_summary_source_text(&[sys_msg, thinking_asst]);
    assert!(!summary_src.contains("system prompt"));
    assert!(!summary_src.contains("secret chain of thought"));
    assert!(summary_src.contains("visible answer"));

    let entries = vec![
        make_entry(1, ENTRY_USER, &ModelMessage::user_text("A".repeat(400))),
        make_entry(
            2,
            ENTRY_ASSISTANT,
            &ModelMessage::Assistant(AssistantMessage {
                model: "test-model".to_owned(),
                stop_reason: AssistantStopReason::ToolUse,
                content: vec![
                    AssistantContentBlock::text("calling"),
                    AssistantContentBlock::tool_call("c1", "read", JsonObject::new()),
                ],
                ..AssistantMessage::default()
            }),
        ),
        make_entry(3, ENTRY_USER, &ModelMessage::user_text("interleaved steer")),
        make_entry(
            4,
            ENTRY_TOOL_RESULT,
            &ModelMessage::tool_result_text("c1", "read", "B".repeat(200), false),
        ),
        make_entry(
            5,
            ENTRY_ASSISTANT,
            &ModelMessage::Assistant(AssistantMessage {
                model: "test-model".to_owned(),
                stop_reason: AssistantStopReason::Stop,
                content: vec![AssistantContentBlock::text("done")],
                ..AssistantMessage::default()
            }),
        ),
    ];

    let ctx = derive_context(&entries);
    let sel = select_compaction_range(&ctx, 55);
    assert!(sel.is_some());
    if let Some(s) = sel {
        assert_ne!(s.first_kept, eid(4));
        assert_eq!(s.first_kept, eid(3));
        assert_eq!(
            messages_before_cut(&ctx, s.first_kept),
            s.messages_to_summarize
        );
    }
    assert!(should_trigger_threshold_compaction(&ctx, 55, Some(50)));
    assert!(!should_trigger_threshold_compaction(
        &ctx,
        55,
        Some(100_000)
    ));

    let bg_policy = ResolvedCompactionPolicy {
        enabled: true,
        reserve_tokens: 100,
        keep_recent_tokens: 55,
        background_tokens: 100,
        threshold_tokens: None,
    };
    assert_eq!(
        evaluate_threshold_compaction(&ctx, bg_policy, Some(500)),
        ThresholdCompactionDecision::Background
    );
    assert_eq!(
        evaluate_threshold_compaction(&ctx, bg_policy, Some(200)),
        ThresholdCompactionDecision::Blocking
    );
    assert_eq!(
        evaluate_threshold_compaction(&ctx, bg_policy, Some(10_000)),
        ThresholdCompactionDecision::Background
    );
}

#[test]
fn entry_draft_encode_decode_roundtrips_heads_edits_and_detects_queued_reset() {
    let self_reset = EntryDraft {
        kind: ENTRY_RESET.to_owned(),
        model: Some(vec![ModelMessage::user_text("handoff")]),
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

#[test]
fn live_generation_message_equality_ignores_transient_stream_state() {
    let mut streamed = LiveGenerationMessage::new("messages", "anthropic", "claude", None);
    streamed.apply_stream_event(&ModelStreamEvent::TextDelta {
        content_index: 0,
        delta: "hello".to_owned(),
    });
    streamed.apply_stream_event(&ModelStreamEvent::TextEnd { content_index: 0 });

    let roundtripped: LiveGenerationMessage = serde_json::from_value(
        serde_json::to_value(&streamed).expect("serialize LiveGenerationMessage"),
    )
    .expect("deserialize LiveGenerationMessage");
    assert_eq!(
        streamed, roundtripped,
        "LiveGenerationMessage equality must ignore transient stream accumulator state"
    );
}
