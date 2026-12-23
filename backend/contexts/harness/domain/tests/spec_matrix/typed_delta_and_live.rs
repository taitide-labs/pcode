use super::{bind_matrix_case, cid, eid, mk_model_entry};
use pcode_delta::{JsonObject, Op, apply_immutable};
use pcode_durable_core::{CheckpointInfo, ContextEdit, EntryRecord, TaskId};
use pcode_harness_domain::{
    AssistantContentBlock, AssistantMessage, AssistantStopReason, CompactionStatus,
    ContextWindowCache, ENTRY_SYSTEM, LiveGenerationMessage, LiveState, ModelMessage, ToolSlot,
    ToolSlotStatus, apply_stream_event_with_ops, derive_context, diff_json_objects, live_doc_spec,
    set_generation_message_with_ops, submission_settled_signal_spec,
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
        bind_matrix_case("HARNESS-L1-TYPED-DELTA-ROUNDTRIP");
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
