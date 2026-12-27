use pcode_delta::JsonObject;
use pcode_durable_core::{
    ContextEdit, ConversationId, ConversationParent, ConversationRecord, EntryId, EntryRecord,
    ROOT_CONVERSATION_ID, visible_entries,
};
use pcode_harness_domain::{
    AssistantContentBlock, AssistantMessage, AssistantStopReason, MessageRole, ModelMessage,
    SystemMessage, derive_context,
};
use serde_json::json;

fn cid(raw: u64) -> ConversationId {
    ConversationId::new(raw).unwrap_or(ROOT_CONVERSATION_ID)
}

fn eid(raw: u64) -> EntryId {
    EntryId::new(raw).unwrap_or_else(|| EntryId::new(1).unwrap_or_else(|| unreachable!()))
}

fn mk_entry(id: u64, conv: u64, kind: &str, model: Option<Vec<ModelMessage>>) -> EntryRecord {
    EntryRecord {
        id: eid(id),
        conversation_id: cid(conv),
        kind: kind.to_owned(),
        model,
        data: None,
        head: None,
        edits: Vec::new(),
        by_task_id: None,
    }
}

fn user_msg(text: &str) -> ModelMessage {
    ModelMessage::user_text(text)
}

fn asst_msg(stop_reason: AssistantStopReason, text: &str) -> ModelMessage {
    ModelMessage::Assistant(AssistantMessage {
        model: "test-model".to_owned(),
        stop_reason,
        content: vec![AssistantContentBlock::text(text)],
        ..AssistantMessage::default()
    })
}

fn tool_call_block(id: &str, name: &str) -> AssistantContentBlock {
    AssistantContentBlock::tool_call(id, name, JsonObject::new())
}

fn tool_result_msg(call_id: &str, tool_name: &str, text: &str, is_error: bool) -> ModelMessage {
    ModelMessage::tool_result_text(call_id, tool_name, text, is_error)
}

fn sys_section(key: &str, value: &str) -> ModelMessage {
    ModelMessage::System(SystemMessage {
        content: String::new(),
        sections: vec![(key.to_owned(), Some(value.to_owned()))],
        ..SystemMessage::default()
    })
}

#[test]
fn fork_traversal_respects_parent_at_cap_across_generations() {
    let convs = vec![
        ConversationRecord {
            id: cid(1),
            parent: None,
            owner: None,
            root_conversation_id: None,
        },
        ConversationRecord {
            id: cid(2),
            parent: Some(ConversationParent {
                conversation_id: cid(1),
                at: eid(2),
            }),
            owner: None,
            root_conversation_id: None,
        },
        ConversationRecord {
            id: cid(3),
            parent: Some(ConversationParent {
                conversation_id: cid(2),
                at: eid(4),
            }),
            owner: None,
            root_conversation_id: None,
        },
    ];
    let entries = vec![
        mk_entry(1, 1, "sys.user", Some(vec![user_msg("u1")])),
        mk_entry(
            2,
            1,
            "sys.assistant",
            Some(vec![asst_msg(AssistantStopReason::Stop, "a1")]),
        ),
        mk_entry(3, 1, "sys.user", Some(vec![user_msg("parent_after_fork")])),
        mk_entry(4, 2, "sys.user", Some(vec![user_msg("c2_u")])),
        mk_entry(
            5,
            2,
            "sys.assistant",
            Some(vec![asst_msg(AssistantStopReason::Stop, "c2_after_fork")]),
        ),
        mk_entry(6, 3, "sys.user", Some(vec![user_msg("c3_u")])),
    ];
    let vis = visible_entries(cid(3), &convs, &entries);
    let ids: Vec<u64> = vis.iter().map(|e| e.id.get()).collect();
    assert_eq!(ids, vec![1, 2, 4, 6]);
}

#[test]
fn head_truncation_and_latest_edits_apply_deterministically() {
    let mut e1 = mk_entry(1, 1, "sys.user", Some(vec![user_msg("old")]));
    let e2 = mk_entry(2, 1, "sys.user", Some(vec![user_msg("kept1")]));
    let e3 = mk_entry(3, 1, "sys.user", Some(vec![user_msg("secret")]));
    let mut e4 = mk_entry(4, 1, "sys.compaction", Some(vec![user_msg("summary")]));
    e4.head = Some(eid(2));
    let mut e5 = mk_entry(5, 1, "app.edit", None);
    e5.edits = vec![
        ContextEdit::Omit { target: eid(3) },
        ContextEdit::Replace {
            target: eid(2),
            messages: vec![user_msg("replaced")],
        },
    ];
    e1.data = Some(json!({"ignored": true}));

    let ctx = derive_context(&[e1, e2, e3, e4, e5]);
    assert_eq!(ctx.head, Some(eid(4)));
    assert_eq!(
        ctx.messages,
        vec![user_msg("summary"), user_msg("replaced")]
    );
}

#[test]
fn assistant_messages_missing_model_identifier_are_filtered_out() {
    let e1 = mk_entry(1, 1, "sys.user", Some(vec![user_msg("hello")]));
    let e2 = mk_entry(
        2,
        1,
        "sys.assistant",
        Some(vec![ModelMessage::Assistant(AssistantMessage {
            stop_reason: AssistantStopReason::Stop,
            content: vec![AssistantContentBlock::text("missing model")],
            ..AssistantMessage::default()
        })]),
    );
    let e3 = mk_entry(
        3,
        1,
        "sys.assistant",
        Some(vec![ModelMessage::Assistant(AssistantMessage {
            model: "   ".to_owned(),
            stop_reason: AssistantStopReason::Stop,
            content: vec![AssistantContentBlock::text("blank model")],
            ..AssistantMessage::default()
        })]),
    );
    let e4 = mk_entry(
        4,
        1,
        "sys.assistant",
        Some(vec![asst_msg(AssistantStopReason::Stop, "valid")]),
    );

    let ctx = derive_context(&[e1, e2, e3, e4]);
    assert_eq!(
        ctx.messages,
        vec![
            user_msg("hello"),
            asst_msg(AssistantStopReason::Stop, "valid")
        ]
    );
}

#[test]
fn tool_results_reordered_missing_synthesized_orphans_dropped_and_errors_filtered() {
    let e1 = mk_entry(
        1,
        1,
        "sys.assistant",
        Some(vec![ModelMessage::Assistant(AssistantMessage {
            model: "test-model".to_owned(),
            stop_reason: AssistantStopReason::ToolUse,
            content: vec![tool_call_block("c1", "read"), tool_call_block("c2", "edit")],
            ..AssistantMessage::default()
        })]),
    );
    let e2 = mk_entry(2, 1, "sys.user", Some(vec![user_msg("steer")]));
    let e3 = mk_entry(
        3,
        1,
        "sys.tool-result",
        Some(vec![tool_result_msg("c2", "edit", "ok2", false)]),
    );
    let e4 = mk_entry(
        4,
        1,
        "sys.tool-result",
        Some(vec![tool_result_msg("orphan", "x", "drop", false)]),
    );
    let e5 = mk_entry(
        5,
        1,
        "sys.assistant",
        Some(vec![asst_msg(AssistantStopReason::Aborted, "partial")]),
    );
    let e6 = mk_entry(
        6,
        1,
        "sys.assistant",
        Some(vec![asst_msg(AssistantStopReason::Stop, "final")]),
    );

    let ctx = derive_context(&[e1, e2, e3, e4, e5, e6]);
    assert_eq!(ctx.messages.len(), 5);
    assert_eq!(
        ctx.messages.first().map(ModelMessage::role),
        Some(MessageRole::Assistant)
    );
    assert_eq!(
        match ctx.messages.get(1) {
            Some(ModelMessage::ToolResult(res)) => Some((res.tool_call_id.as_str(), res.is_error)),
            _ => None,
        },
        Some(("c1", true))
    );
    assert_eq!(
        match ctx.messages.get(2) {
            Some(ModelMessage::ToolResult(res)) => Some((res.tool_call_id.as_str(), res.is_error)),
            _ => None,
        },
        Some(("c2", false))
    );
    assert_eq!(ctx.messages.get(3), Some(&user_msg("steer")));
    assert_eq!(
        ctx.messages.get(4),
        Some(&asst_msg(AssistantStopReason::Stop, "final"))
    );
}

#[test]
fn baseline_system_message_moves_to_front_while_mid_conversation_system_stays_in_place() {
    let e1 = mk_entry(1, 1, "sys.user", Some(vec![user_msg("u1")]));
    let e2 = mk_entry(2, 1, "sys.system", Some(vec![sys_section("base", "sys1")]));
    let e3 = mk_entry(
        3,
        1,
        "sys.assistant",
        Some(vec![asst_msg(AssistantStopReason::Stop, "a1")]),
    );
    let e4 = mk_entry(4, 1, "sys.system", Some(vec![sys_section("extra", "sys2")]));

    let ctx = derive_context(&[e1, e2, e3, e4]);
    let roles: Vec<MessageRole> = ctx.messages.iter().map(ModelMessage::role).collect();
    assert_eq!(
        roles,
        vec![
            MessageRole::System,
            MessageRole::User,
            MessageRole::Assistant,
            MessageRole::System,
        ]
    );
    assert_eq!(ctx.contributions.len(), 4);
    assert_eq!(ctx.contributions.first().map(|c| c.entry_id), Some(eid(2)));
}

#[test]
fn post_head_baseline_system_hoists_while_edited_system_and_older_heads_follow_spec() {
    let mut old_head = mk_entry(1, 1, "sys.compaction", Some(vec![user_msg("stale_head")]));
    old_head.head = Some(eid(1));
    let e2 = mk_entry(
        2,
        1,
        "sys.assistant",
        Some(vec![asst_msg(AssistantStopReason::Stop, "a_before_sys")]),
    );
    let e3 = mk_entry(
        3,
        1,
        "sys.system",
        Some(vec![ModelMessage::system_text("post_head_base")]),
    );
    let mut new_head = mk_entry(4, 1, "sys.compaction", Some(vec![user_msg("active_head")]));
    new_head.head = Some(eid(1));

    let ctx = derive_context(&[old_head.clone(), e2.clone(), e3.clone(), new_head.clone()]);
    assert_eq!(
        ctx.messages,
        vec![
            ModelMessage::system_text("post_head_base"),
            user_msg("active_head"),
            asst_msg(AssistantStopReason::Stop, "a_before_sys"),
        ]
    );

    let mut edit_sys = mk_entry(5, 1, "app.edit", None);
    edit_sys.edits = vec![ContextEdit::Replace {
        target: eid(3),
        messages: vec![ModelMessage::system_text("edited_sys")],
    }];
    let ctx_edited = derive_context(&[old_head, e2, e3, new_head, edit_sys]);
    assert_eq!(
        ctx_edited.messages,
        vec![
            user_msg("active_head"),
            asst_msg(AssistantStopReason::Stop, "a_before_sys"),
            ModelMessage::system_text("edited_sys"),
        ]
    );
}

#[test]
fn custom_entry_multi_message_group_hoists_together_only_when_preceded_solely_by_user() {
    let e1 = mk_entry(1, 1, "sys.user", Some(vec![user_msg("u1"), user_msg("u2")]));
    let e2 = mk_entry(
        2,
        1,
        "app.custom",
        Some(vec![
            user_msg("custom_prefix"),
            ModelMessage::system_text("custom_sys"),
            user_msg("custom_suffix"),
        ]),
    );
    let ctx_user_only = derive_context(&[e1.clone(), e2]);
    assert_eq!(
        ctx_user_only.messages,
        vec![
            user_msg("custom_prefix"),
            ModelMessage::system_text("custom_sys"),
            user_msg("custom_suffix"),
            user_msg("u1"),
            user_msg("u2"),
        ]
    );
    assert_eq!(ctx_user_only.contributions.len(), 2);
    assert_eq!(
        ctx_user_only
            .contributions
            .first()
            .map(|c| (c.entry_id, c.len())),
        Some((eid(2), 3))
    );
    assert_eq!(
        ctx_user_only
            .contributions
            .get(1)
            .map(|c| (c.entry_id, c.len())),
        Some((eid(1), 2))
    );

    let e_asst = mk_entry(
        2,
        1,
        "sys.assistant",
        Some(vec![asst_msg(AssistantStopReason::Stop, "a1")]),
    );
    let e_sys = mk_entry(
        3,
        1,
        "app.custom",
        Some(vec![
            ModelMessage::system_text("mid_sys"),
            user_msg("mid_extra"),
        ]),
    );
    let ctx_after_asst = derive_context(&[e1, e_asst, e_sys]);
    assert_eq!(
        ctx_after_asst.messages,
        vec![
            user_msg("u1"),
            user_msg("u2"),
            asst_msg(AssistantStopReason::Stop, "a1"),
            ModelMessage::system_text("mid_sys"),
            user_msg("mid_extra"),
        ]
    );
}

#[test]
fn back_to_back_tool_calling_assistants_keep_their_own_results_isolated() {
    let a1 = mk_entry(
        1,
        1,
        "sys.assistant",
        Some(vec![ModelMessage::Assistant(AssistantMessage {
            model: "test-model".to_owned(),
            stop_reason: AssistantStopReason::ToolUse,
            content: vec![tool_call_block("c1", "read")],
            ..AssistantMessage::default()
        })]),
    );
    let a2 = mk_entry(
        2,
        1,
        "sys.assistant",
        Some(vec![ModelMessage::Assistant(AssistantMessage {
            model: "test-model".to_owned(),
            stop_reason: AssistantStopReason::ToolUse,
            content: vec![tool_call_block("c2", "edit")],
            ..AssistantMessage::default()
        })]),
    );
    let r2 = mk_entry(
        3,
        1,
        "sys.tool-result",
        Some(vec![tool_result_msg("c2", "edit", "ok2", false)]),
    );
    let ctx = derive_context(&[a1, a2, r2]);
    assert_eq!(ctx.messages.len(), 4);
    assert_eq!(
        match ctx.messages.get(1) {
            Some(ModelMessage::ToolResult(res)) => Some((res.tool_call_id.as_str(), res.is_error)),
            _ => None,
        },
        Some(("c1", true))
    );
    assert_eq!(
        match ctx.messages.get(3) {
            Some(ModelMessage::ToolResult(res)) => Some((res.tool_call_id.as_str(), res.is_error)),
            _ => None,
        },
        Some(("c2", false))
    );
}

fn build_incremental_tool_loop_fixture() -> Vec<EntryRecord> {
    use pcode_harness_domain::ModelToolDeclaration;

    vec![
        mk_entry(
            1,
            1,
            "sys.system",
            Some(vec![ModelMessage::System(SystemMessage {
                content: String::new(),
                sections: vec![("base".to_owned(), Some("rules".to_owned()))],
                tools_added: vec![ModelToolDeclaration {
                    name: "read".to_owned(),
                    description: "read file".to_owned(),
                    parameters_schema: serde_json::json!({ "type": "object" }),
                }],
                tools_removed: Vec::new(),
            })]),
        ),
        mk_entry(
            2,
            1,
            "sys.tool-result",
            Some(vec![tool_result_msg("ghost", "read", "drop", false)]),
        ),
        mk_entry(
            3,
            1,
            "sys.assistant",
            Some(vec![ModelMessage::Assistant(AssistantMessage {
                model: "m1".to_owned(),
                stop_reason: AssistantStopReason::ToolUse,
                content: vec![tool_call_block("c1", "read"), tool_call_block("c2", "edit")],
                ..AssistantMessage::default()
            })]),
        ),
        mk_entry(4, 1, "sys.user", Some(vec![user_msg("intervening")])),
        mk_entry(
            5,
            1,
            "sys.tool-result",
            Some(vec![tool_result_msg("c2", "edit", "ok2", false)]),
        ),
        mk_entry(
            6,
            1,
            "sys.tool-result",
            Some(vec![tool_result_msg("c2", "edit", "dup", false)]),
        ),
        mk_entry(
            7,
            1,
            "sys.assistant",
            Some(vec![
                tool_result_msg("c1", "read", "ok1", false),
                ModelMessage::Assistant(AssistantMessage {
                    model: "m1".to_owned(),
                    stop_reason: AssistantStopReason::ToolUse,
                    content: vec![tool_call_block("c3", "bash")],
                    ..AssistantMessage::default()
                }),
            ]),
        ),
        mk_entry(8, 1, "sys.user", Some(vec![user_msg("steer")])),
        mk_entry(
            9,
            1,
            "sys.assistant",
            Some(vec![asst_msg(AssistantStopReason::Stop, "done")]),
        ),
    ]
}

#[test]
fn context_window_cache_incremental_tool_turns_and_metadata_match_stateless() {
    use pcode_harness_domain::{ContextWindowCache, replay_active_tools, replay_sections};

    let seq = build_incremental_tool_loop_fixture();
    let mut cache = ContextWindowCache::default();
    for i in 0..seq.len() {
        let item = seq.get(i).expect("item");
        cache.advance(std::slice::from_ref(item));
        let prefix = seq.get(..=i).expect("prefix");
        let expected = derive_context(prefix);
        assert_eq!(cache.derived(), &expected, "step {i} derived mismatch");
        assert_eq!(
            cache.shown_sections(),
            replay_sections(&expected.messages).as_slice(),
            "step {i} shown_sections mismatch"
        );
        assert_eq!(
            cache.active_tools(),
            replay_active_tools(&expected.messages).as_slice(),
            "step {i} active_tools mismatch"
        );
        assert_eq!(
            cache.get_entry(item.id).map(|e| e.id),
            Some(item.id),
            "step {i} get_entry hit mismatch"
        );
        assert!(
            cache.get_entry(eid(999)).is_none(),
            "step {i} get_entry miss mismatch"
        );
    }

    let unsorted = vec![
        seq.get(4).expect("4").clone(),
        seq.get(2).expect("2").clone(),
    ];
    let unsorted_cache = ContextWindowCache::from_active_entries(unsorted);
    assert_eq!(unsorted_cache.get_entry(eid(3)).map(|e| e.id), Some(eid(3)));
    assert_eq!(unsorted_cache.get_entry(eid(5)).map(|e| e.id), Some(eid(5)));
    assert!(unsorted_cache.get_entry(eid(999)).is_none());
}
