use super::{bind_matrix_case, cid, eid, mk_model_entry};
use pcode_delta::{JsonObject, JsonValue, Op, apply_immutable};
use pcode_durable_core::{CheckpointInfo, ContextEdit, EntryRecord, TaskId};
use pcode_harness_domain::{
    AssistantContentBlock, AssistantMessage, AssistantStopReason, CompactionStatus,
    ContextWindowCache, ENTRY_SYSTEM, LiveGenerationMessage, LiveState, ModelMessage,
    ThinkingBlock, ToolCallBlock, ToolSlot, ToolSlotStatus, apply_stream_event_with_ops,
    derive_context, diff_json_objects, live_doc_spec, set_generation_message_with_ops,
    submission_settled_signal_spec,
};
use pcode_harness_public::CompactionReason;
use pcode_model::ModelStreamEvent;
use proptest::prelude::*;
use serde_json::json;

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
        Some(LiveGenerationMessage::new("fake", "default", "m1", None)),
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
        (
            0usize..4,
            prop_oneof![Just(String::new()), "[a-zA-Z0-9 🦀é中]{1,12}"]
        )
            .prop_map(|(content_index, delta)| ModelStreamEvent::TextDelta {
                content_index,
                delta,
            }),
        (0usize..4).prop_map(|content_index| ModelStreamEvent::TextEnd { content_index }),
        (
            0usize..4,
            prop_oneof![Just(String::new()), "[a-z0-9 思考]{1,12}"]
        )
            .prop_map(|(content_index, delta)| ModelStreamEvent::ThinkingDelta {
                content_index,
                delta,
            }),
        (
            0usize..4,
            prop_oneof![Just(String::new()), "[a-z0-9_-]{1,10}"]
        )
            .prop_map(
                |(content_index, signature)| ModelStreamEvent::ThinkingSignature {
                    content_index,
                    signature,
                }
            ),
        (0usize..4).prop_map(|content_index| ModelStreamEvent::ThinkingEnd { content_index }),
        (0usize..4, "[a-c]", "[a-z_]{1,8}").prop_map(|(content_index, id, name)| {
            ModelStreamEvent::ToolCallStart {
                content_index,
                id,
                name,
            }
        }),
        (
            0usize..4,
            "[a-c]",
            prop_oneof![
                Just("{\"x\":".to_owned()),
                Just("1}".to_owned()),
                Just("{\"k\":\"v\"}".to_owned()),
                Just("abc".to_owned()),
                Just(String::new()),
            ]
        )
            .prop_map(|(content_index, id, arguments_delta)| {
                ModelStreamEvent::ToolCallDelta {
                    content_index,
                    id,
                    arguments_delta,
                }
            }),
        (0usize..4, "[a-c]")
            .prop_map(|(content_index, id)| ModelStreamEvent::ToolCallEnd { content_index, id }),
    ]
}

proptest! {
    #[test]
    fn typed_delta_stream_events_roundtrip_strictly_under_apply_immutable(
        events in prop::collection::vec(arb_stream_event(), 1..30),
        clear_at_end in any::<bool>(),
    ) {
        bind_matrix_case("HARNESS-L1-TYPED-DELTA-ROUNDTRIP");
        let mut live = LiveState::default();
        let initial_msg = LiveGenerationMessage::new(
            "anthropic-messages",
            "anthropic",
            "claude",
            Some("high".to_owned()),
        );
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
                    messages: vec![ModelMessage::user_text(text.clone())],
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
        bind_matrix_case("HARNESS-L3-CONTEXT-CACHE-DIFFERENTIAL");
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
fn domain_live_docs_and_typed_delta_cover_boundaries() {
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
        content_index: 0,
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
            content_index: 0,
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

fn step_and_assert_delta(live: &mut LiveState, event: &ModelStreamEvent) {
    let before = serde_json::to_value(&*live).expect("encode live before event");
    let ops = apply_stream_event_with_ops(live, event).expect("emit ops for stream event");
    let after = serde_json::to_value(&*live).expect("encode live after event");
    let folded = apply_immutable(Some(&before), &ops).expect("apply emitted ops");
    assert_eq!(
        folded, after,
        "apply_immutable(before, ops) must equal after for event {event:?}"
    );
}

#[test]
fn interleaved_indexed_blocks_and_chunked_thinking_signature_fold_identically() {
    let mut live = LiveState {
        generation_message: Some(LiveGenerationMessage::new(
            "anthropic-messages",
            "anthropic",
            "claude-sonnet",
            Some("high".to_owned()),
        )),
        ..LiveState::default()
    };

    let events = [
        ModelStreamEvent::ThinkingDelta {
            content_index: 0,
            delta: "plan ".to_owned(),
        },
        ModelStreamEvent::TextDelta {
            content_index: 1,
            delta: "Hi ".to_owned(),
        },
        ModelStreamEvent::ThinkingSignature {
            content_index: 0,
            signature: "sig-a".to_owned(),
        },
        ModelStreamEvent::ToolCallStart {
            content_index: 2,
            id: "call_1".to_owned(),
            name: "read".to_owned(),
        },
        ModelStreamEvent::ThinkingDelta {
            content_index: 0,
            delta: "now".to_owned(),
        },
        ModelStreamEvent::ThinkingSignature {
            content_index: 0,
            signature: "-b-c".to_owned(),
        },
        ModelStreamEvent::ToolCallDelta {
            content_index: 2,
            id: "call_1".to_owned(),
            arguments_delta: "{\"path\":\"src/".to_owned(),
        },
        ModelStreamEvent::TextDelta {
            content_index: 1,
            delta: "there!".to_owned(),
        },
        ModelStreamEvent::ThinkingEnd { content_index: 0 },
        ModelStreamEvent::ToolCallDelta {
            content_index: 2,
            id: "call_1".to_owned(),
            arguments_delta: "main.rs\",\"lines\":[1,20]}".to_owned(),
        },
        ModelStreamEvent::TextEnd { content_index: 1 },
        ModelStreamEvent::ToolCallEnd {
            content_index: 2,
            id: "call_1".to_owned(),
        },
    ];

    for event in &events {
        step_and_assert_delta(&mut live, event);
    }

    let generation = live.generation_message.expect("generation present");
    assert!(
        generation.pending_tool_args.is_empty(),
        "completed tool call must clear pending_tool_args"
    );
    assert_eq!(
        generation.blocks.len(),
        3,
        "expected thinking, text, tool blocks"
    );
    assert_eq!(
        generation.blocks.first(),
        Some(&AssistantContentBlock::Thinking(ThinkingBlock {
            thinking: "plan now".to_owned(),
            thinking_signature: Some("sig-a-b-c".to_owned()),
            redacted: false,
        })),
        "thinking text and chunked signatures must concatenate in order"
    );
    assert_eq!(
        generation.blocks.get(1),
        Some(&AssistantContentBlock::text("Hi there!")),
        "interleaved text chunks must stay isolated on content_index 1"
    );
    let expected_args: JsonObject =
        serde_json::from_value(json!({ "path": "src/main.rs", "lines": [1, 20] }))
            .expect("valid expected object");
    assert_eq!(
        generation.blocks.get(2),
        Some(&AssistantContentBlock::ToolCall(ToolCallBlock {
            id: "call_1".to_owned(),
            name: "read".to_owned(),
            arguments: expected_args,
            thought_signature: None,
            namespace: None,
            arguments_error: None,
        })),
        "chunked tool call arguments must match parsed JSON object"
    );
}

#[test]
fn orphan_tool_call_delta_and_end_emit_no_ops_and_retain_nothing() {
    let mut live = LiveState {
        generation_message: Some(LiveGenerationMessage::new(
            "anthropic-messages",
            "anthropic",
            "claude-sonnet",
            None,
        )),
        ..LiveState::default()
    };

    let orphan_delta = ModelStreamEvent::ToolCallDelta {
        content_index: 5,
        id: "ghost".to_owned(),
        arguments_delta: "{\"a\":1}".to_owned(),
    };
    let ops = apply_stream_event_with_ops(&mut live, &orphan_delta).expect("orphan delta ops");
    assert!(ops.is_empty(), "orphan ToolCallDelta must emit empty ops");

    let orphan_end = ModelStreamEvent::ToolCallEnd {
        content_index: 5,
        id: "ghost".to_owned(),
    };
    let ops = apply_stream_event_with_ops(&mut live, &orphan_end).expect("orphan end ops");
    assert!(ops.is_empty(), "orphan ToolCallEnd must emit empty ops");

    {
        let generation = live
            .generation_message
            .as_ref()
            .expect("generation present");
        assert!(
            generation.blocks.is_empty(),
            "orphan events must leave blocks untouched"
        );
        assert!(
            generation.pending_tool_args.is_empty(),
            "orphan events must not retain pending_tool_args"
        );
    }

    step_and_assert_delta(
        &mut live,
        &ModelStreamEvent::ToolCallStart {
            content_index: 0,
            id: "real".to_owned(),
            name: "read".to_owned(),
        },
    );
    let wrong_id_delta = ModelStreamEvent::ToolCallDelta {
        content_index: 0,
        id: "wrong".to_owned(),
        arguments_delta: "{\"x\":1}".to_owned(),
    };
    let ops = apply_stream_event_with_ops(&mut live, &wrong_id_delta).expect("mismatch delta ops");
    assert!(
        ops.is_empty(),
        "mismatched id ToolCallDelta must emit empty ops"
    );

    let wrong_idx_delta = ModelStreamEvent::ToolCallDelta {
        content_index: 1,
        id: "real".to_owned(),
        arguments_delta: "{\"x\":1}".to_owned(),
    };
    let ops = apply_stream_event_with_ops(&mut live, &wrong_idx_delta).expect("wrong idx ops");
    assert!(
        ops.is_empty(),
        "mismatched content_index ToolCallDelta must emit empty ops"
    );

    let wrong_id_end = ModelStreamEvent::ToolCallEnd {
        content_index: 0,
        id: "wrong".to_owned(),
    };
    let ops = apply_stream_event_with_ops(&mut live, &wrong_id_end).expect("mismatch end ops");
    assert!(
        ops.is_empty(),
        "mismatched id ToolCallEnd must emit empty ops"
    );

    let generation = live
        .generation_message
        .as_ref()
        .expect("generation present");
    assert_eq!(
        generation.blocks.len(),
        1,
        "mismatched events must not alter blocks"
    );
    assert!(
        generation.pending_tool_args.is_empty(),
        "mismatched events must not populate pending_tool_args"
    );
}

#[test]
fn invalid_and_non_object_tool_arguments_fold_identically_and_set_error() {
    let mut live = LiveState {
        generation_message: Some(LiveGenerationMessage::new(
            "anthropic-messages",
            "anthropic",
            "claude-sonnet",
            None,
        )),
        ..LiveState::default()
    };

    for (idx, id, name, chunks) in [
        (0, "bad_json", "edit", &["{not valid"][..]),
        (1, "array_root", "list", &["[1,2]"][..]),
        (2, "call/with~esc", "ping", &["{\"a\":", "1}"][..]),
    ] {
        step_and_assert_delta(
            &mut live,
            &ModelStreamEvent::ToolCallStart {
                content_index: idx,
                id: id.to_owned(),
                name: name.to_owned(),
            },
        );
        for chunk in chunks {
            step_and_assert_delta(
                &mut live,
                &ModelStreamEvent::ToolCallDelta {
                    content_index: idx,
                    id: id.to_owned(),
                    arguments_delta: (*chunk).to_owned(),
                },
            );
        }
        step_and_assert_delta(
            &mut live,
            &ModelStreamEvent::ToolCallEnd {
                content_index: idx,
                id: id.to_owned(),
            },
        );
    }

    let generation = live.generation_message.expect("generation present");
    assert!(
        generation.pending_tool_args.is_empty(),
        "completed tool calls must drain pending_tool_args"
    );
    assert!(
        matches!(
            generation.blocks.first(),
            Some(AssistantContentBlock::ToolCall(call)) if call.arguments_error.is_some()
        ),
        "invalid tool JSON must set arguments_error"
    );
    assert!(
        matches!(
            generation.blocks.get(1),
            Some(AssistantContentBlock::ToolCall(call)) if call.arguments_error.is_some()
        ),
        "non-object root JSON must set arguments_error"
    );
    assert!(
        matches!(
            generation.blocks.get(2),
            Some(AssistantContentBlock::ToolCall(call))
                if call.arguments_error.is_none() && call.arguments.get("a") == Some(&json!(1))
        ),
        "escaped id call must succeed with parsed arguments"
    );
}

#[test]
fn aborted_assistant_marks_incomplete_tool_json_and_preserves_valid_json() {
    let mut live =
        LiveGenerationMessage::new("anthropic-messages", "anthropic", "claude-sonnet", None);
    live.apply_stream_event(&ModelStreamEvent::ToolCallStart {
        content_index: 0,
        id: "ok_call".to_owned(),
        name: "read".to_owned(),
    });
    live.apply_stream_event(&ModelStreamEvent::ToolCallDelta {
        content_index: 0,
        id: "ok_call".to_owned(),
        arguments_delta: "{\"path\":\"lib.rs\",\"ok\":true}".to_owned(),
    });
    live.apply_stream_event(&ModelStreamEvent::ToolCallStart {
        content_index: 1,
        id: "partial_call".to_owned(),
        name: "edit".to_owned(),
    });
    live.apply_stream_event(&ModelStreamEvent::ToolCallDelta {
        content_index: 1,
        id: "partial_call".to_owned(),
        arguments_delta: "{\"path\":\"lib.rs\",\"body\":\"unclosed".to_owned(),
    });

    let aborted = live.into_aborted_assistant(Some("cancelled".to_owned()));
    assert_eq!(
        aborted.stop_reason,
        AssistantStopReason::Aborted,
        "stop reason must be Aborted"
    );
    assert_eq!(
        aborted.content.first(),
        Some(&AssistantContentBlock::ToolCall(ToolCallBlock {
            id: "ok_call".to_owned(),
            name: "read".to_owned(),
            arguments: serde_json::from_value(json!({ "path": "lib.rs", "ok": true }))
                .expect("valid json object"),
            thought_signature: None,
            namespace: None,
            arguments_error: None,
        })),
        "valid complete tool JSON must survive abort without arguments_error"
    );
    match aborted.content.get(1) {
        Some(AssistantContentBlock::ToolCall(call)) => {
            assert_eq!(call.id, "partial_call", "second block must be partial_call");
            assert!(
                call.arguments_error.is_some(),
                "incomplete tool JSON must populate arguments_error on abort"
            );
        }
        other => assert!(
            matches!(other, Some(AssistantContentBlock::ToolCall(_))),
            "expected ToolCall block, got {other:?}"
        ),
    }
}

fn arb_json_leaf() -> impl Strategy<Value = JsonValue> {
    prop_oneof![
        Just(JsonValue::Null),
        any::<bool>().prop_map(JsonValue::Bool),
        (-1_000_000i64..1_000_000i64).prop_map(|n| JsonValue::Number(n.into())),
        prop_oneof![
            "[a-zA-Z0-9 _\\-\"\\\\\n\t]{0,16}",
            Just("🦀你好é café".to_owned()),
            Just("line1\n\"quoted\"\\slash".to_owned()),
        ]
        .prop_map(JsonValue::String),
    ]
}

fn arb_json_value() -> impl Strategy<Value = JsonValue> {
    arb_json_leaf().prop_recursive(3, 32, 4, |inner| {
        prop_oneof![
            prop::collection::vec(inner.clone(), 0..4).prop_map(JsonValue::Array),
            prop::collection::btree_map("[a-zA-Z_][a-zA-Z0-9_]{0,6}", inner, 0..4).prop_map(
                |map| {
                    let mut obj = JsonObject::new();
                    for (k, v) in map {
                        obj.insert(k, v);
                    }
                    JsonValue::Object(obj)
                }
            ),
        ]
    })
}

fn arb_tool_args_object() -> impl Strategy<Value = JsonObject> {
    prop::collection::btree_map("[a-zA-Z_][a-zA-Z0-9_]{0,6}", arb_json_value(), 0..5).prop_map(
        |map| {
            let mut obj = JsonObject::new();
            for (k, v) in map {
                obj.insert(k, v);
            }
            obj
        },
    )
}

fn split_utf8_by_cuts(input: &str, cut_weights: &[usize]) -> Vec<String> {
    let chars: Vec<char> = input.chars().collect();
    if chars.is_empty() {
        return Vec::new();
    }
    let mut chunks = Vec::new();
    let mut cursor = 0usize;
    let mut weights = cut_weights.iter().copied().cycle();
    while cursor < chars.len() {
        let step = weights.next().unwrap_or(1).max(1);
        let end = cursor.saturating_add(step).min(chars.len());
        if let Some(slice) = chars.get(cursor..end) {
            chunks.push(slice.iter().collect());
        }
        cursor = end;
    }
    chunks
}

proptest! {
    #[test]
    fn chunked_valid_json_tool_args_preserve_step_delta_identity_and_final_object(
        args in arb_tool_args_object(),
        cut_weights in prop::collection::vec(1usize..6, 1..24),
        leading_ws in prop_oneof![Just(""), Just(" "), Just("\n\t")],
        trailing_ws in prop_oneof![Just(""), Just(" "), Just("\r\n")],
    ) {
        let expected: JsonObject = args.clone();
        let raw_json = format!(
            "{leading_ws}{}{trailing_ws}",
            serde_json::to_string(&JsonValue::Object(args)).expect("serialize generated args")
        );
        let parsed_check: JsonObject =
            serde_json::from_str(&raw_json).expect("raw_json roundtrips as object");
        prop_assert_eq!(&parsed_check, &expected);

        let mut live = LiveState {
            generation_message: Some(LiveGenerationMessage::new(
                "anthropic-messages",
                "anthropic",
                "claude-sonnet",
                None,
            )),
            ..LiveState::default()
        };

        let mut doc = serde_json::to_value(&live).expect("encode initial live");
        let start_event = ModelStreamEvent::ToolCallStart {
            content_index: 0,
            id: "call_stream".to_owned(),
            name: "complex_tool".to_owned(),
        };
        let start_ops = apply_stream_event_with_ops(&mut live, &start_event).expect("start ops");
        doc = apply_immutable(Some(&doc), &start_ops).expect("apply start ops");
        prop_assert_eq!(&doc, &serde_json::to_value(&live).expect("encode after start"));

        for chunk in split_utf8_by_cuts(&raw_json, &cut_weights) {
            let delta_event = ModelStreamEvent::ToolCallDelta {
                content_index: 0,
                id: "call_stream".to_owned(),
                arguments_delta: chunk,
            };
            let ops = apply_stream_event_with_ops(&mut live, &delta_event).expect("delta ops");
            doc = apply_immutable(Some(&doc), &ops).expect("apply delta ops");
            prop_assert_eq!(
                &doc,
                &serde_json::to_value(&live).expect("encode after chunk"),
                "step delta diverged for raw_json={:?}",
                raw_json
            );
        }

        let end_event = ModelStreamEvent::ToolCallEnd {
            content_index: 0,
            id: "call_stream".to_owned(),
        };
        let end_ops = apply_stream_event_with_ops(&mut live, &end_event).expect("end ops");
        doc = apply_immutable(Some(&doc), &end_ops).expect("apply end ops");
        prop_assert_eq!(&doc, &serde_json::to_value(&live).expect("encode after end"));

        let generation = live.generation_message.expect("generation present");
        prop_assert!(
            generation.pending_tool_args.is_empty(),
            "ToolCallEnd must clear pending_tool_args"
        );
        match generation.blocks.first() {
            Some(AssistantContentBlock::ToolCall(call)) => {
                prop_assert_eq!(&call.arguments, &expected);
                prop_assert_eq!(&call.arguments_error, &None);
            }
            other => {
                prop_assert!(
                    matches!(other, Some(AssistantContentBlock::ToolCall(_))),
                    "expected ToolCall block, got {:?}",
                    other
                );
            }
        }
    }
}
