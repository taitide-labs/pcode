use pcode_durable_core::{
    ContextEdit, ConversationId, ConversationParent, ConversationRecord, EntryId, EntryRecord,
    ROOT_CONVERSATION_ID, visible_entries,
};
use pcode_harness_domain::derive_context;
use serde_json::json;

fn cid(raw: u64) -> ConversationId {
    ConversationId::new(raw).unwrap_or(ROOT_CONVERSATION_ID)
}

fn eid(raw: u64) -> EntryId {
    EntryId::new(raw).unwrap_or_else(|| EntryId::new(1).unwrap_or_else(|| unreachable!()))
}

fn mk_entry(id: u64, conv: u64, kind: &str, model: Option<Vec<serde_json::Value>>) -> EntryRecord {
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

fn user_msg(text: &str) -> serde_json::Value {
    json!({"role": "user", "content": [{"type": "text", "text": text}]})
}

fn asst_msg(stop_reason: &str, text: &str) -> serde_json::Value {
    json!({
        "role": "assistant",
        "model": "test-model",
        "stopReason": stop_reason,
        "content": [{"type": "text", "text": text}]
    })
}

fn tool_call_block(id: &str, name: &str) -> serde_json::Value {
    json!({"type": "toolCall", "id": id, "name": name, "arguments": {}})
}

fn tool_result_msg(
    call_id: &str,
    tool_name: &str,
    text: &str,
    is_error: bool,
) -> serde_json::Value {
    json!({
        "role": "toolResult",
        "toolCallId": call_id,
        "toolName": tool_name,
        "content": [{"type": "text", "text": text}],
        "isError": is_error
    })
}

#[test]
fn fork_traversal_respects_parent_at_cap_across_generations() {
    let convs = vec![
        ConversationRecord {
            id: cid(1),
            parent: None,
            owner: None,
        },
        ConversationRecord {
            id: cid(2),
            parent: Some(ConversationParent {
                conversation_id: cid(1),
                at: eid(2),
            }),
            owner: None,
        },
        ConversationRecord {
            id: cid(3),
            parent: Some(ConversationParent {
                conversation_id: cid(2),
                at: eid(4),
            }),
            owner: None,
        },
    ];
    let entries = vec![
        mk_entry(1, 1, "sys.user", Some(vec![user_msg("u1")])),
        mk_entry(2, 1, "sys.assistant", Some(vec![asst_msg("stop", "a1")])),
        mk_entry(3, 1, "sys.user", Some(vec![user_msg("parent_after_fork")])),
        mk_entry(4, 2, "sys.user", Some(vec![user_msg("c2_u")])),
        mk_entry(
            5,
            2,
            "sys.assistant",
            Some(vec![asst_msg("stop", "c2_after_fork")]),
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
        Some(vec![json!({
            "role": "assistant",
            "stopReason": "stop",
            "content": [{"type": "text", "text": "missing model"}]
        })]),
    );
    let e3 = mk_entry(
        3,
        1,
        "sys.assistant",
        Some(vec![json!({
            "role": "assistant",
            "model": "   ",
            "stopReason": "stop",
            "content": [{"type": "text", "text": "blank model"}]
        })]),
    );
    let e4 = mk_entry(4, 1, "sys.assistant", Some(vec![asst_msg("stop", "valid")]));

    let ctx = derive_context(&[e1, e2, e3, e4]);
    assert_eq!(
        ctx.messages,
        vec![user_msg("hello"), asst_msg("stop", "valid")]
    );
}

#[test]
fn tool_results_reordered_missing_synthesized_orphans_dropped_and_errors_filtered() {
    let e1 = mk_entry(
        1,
        1,
        "sys.assistant",
        Some(vec![json!({
            "role": "assistant",
            "model": "test-model",
            "stopReason": "toolUse",
            "content": [tool_call_block("c1", "read"), tool_call_block("c2", "edit")]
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
        Some(vec![asst_msg("aborted", "partial")]),
    );
    let e6 = mk_entry(6, 1, "sys.assistant", Some(vec![asst_msg("stop", "final")]));

    let ctx = derive_context(&[e1, e2, e3, e4, e5, e6]);
    assert_eq!(ctx.messages.len(), 5);
    assert_eq!(
        ctx.messages.first().and_then(|m| m.get("role")),
        Some(&json!("assistant"))
    );
    assert_eq!(
        ctx.messages.get(1).and_then(|m| m.get("toolCallId")),
        Some(&json!("c1"))
    );
    assert_eq!(
        ctx.messages.get(1).and_then(|m| m.get("isError")),
        Some(&json!(true))
    );
    assert_eq!(
        ctx.messages.get(2).and_then(|m| m.get("toolCallId")),
        Some(&json!("c2"))
    );
    assert_eq!(ctx.messages.get(3), Some(&user_msg("steer")));
    assert_eq!(ctx.messages.get(4), Some(&asst_msg("stop", "final")));
}

#[test]
fn baseline_system_message_moves_to_front_while_mid_conversation_system_stays_in_place() {
    let e1 = mk_entry(1, 1, "sys.user", Some(vec![user_msg("u1")]));
    let e2 = mk_entry(
        2,
        1,
        "sys.system",
        Some(vec![
            json!({"role": "system", "content": "", "sections": [["base", "sys1"]]}),
        ]),
    );
    let e3 = mk_entry(3, 1, "sys.assistant", Some(vec![asst_msg("stop", "a1")]));
    let e4 = mk_entry(
        4,
        1,
        "sys.system",
        Some(vec![
            json!({"role": "system", "content": "", "sections": [["extra", "sys2"]]}),
        ]),
    );

    let ctx = derive_context(&[e1, e2, e3, e4]);
    let roles: Vec<Option<&str>> = ctx
        .messages
        .iter()
        .map(|m| m.get("role").and_then(serde_json::Value::as_str))
        .collect();
    assert_eq!(
        roles,
        vec![
            Some("system"),
            Some("user"),
            Some("assistant"),
            Some("system")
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
        Some(vec![asst_msg("stop", "a_before_sys")]),
    );
    let e3 = mk_entry(
        3,
        1,
        "sys.system",
        Some(vec![json!({"role": "system", "content": "post_head_base"})]),
    );
    let mut new_head = mk_entry(4, 1, "sys.compaction", Some(vec![user_msg("active_head")]));
    new_head.head = Some(eid(1));

    let ctx = derive_context(&[old_head.clone(), e2.clone(), e3.clone(), new_head.clone()]);
    assert_eq!(
        ctx.messages,
        vec![
            json!({"role": "system", "content": "post_head_base"}),
            user_msg("active_head"),
            asst_msg("stop", "a_before_sys"),
        ]
    );

    let mut edit_sys = mk_entry(5, 1, "app.edit", None);
    edit_sys.edits = vec![ContextEdit::Replace {
        target: eid(3),
        messages: vec![json!({"role": "system", "content": "edited_sys"})],
    }];
    let ctx_edited = derive_context(&[old_head, e2, e3, new_head, edit_sys]);
    assert_eq!(
        ctx_edited.messages,
        vec![
            user_msg("active_head"),
            asst_msg("stop", "a_before_sys"),
            json!({"role": "system", "content": "edited_sys"}),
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
            json!({"role": "system", "content": "custom_sys"}),
            user_msg("custom_suffix"),
        ]),
    );
    let ctx_user_only = derive_context(&[e1.clone(), e2]);
    assert_eq!(
        ctx_user_only.messages,
        vec![
            user_msg("custom_prefix"),
            json!({"role": "system", "content": "custom_sys"}),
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
            .map(|c| (c.entry_id, c.messages.len())),
        Some((eid(2), 3))
    );
    assert_eq!(
        ctx_user_only
            .contributions
            .get(1)
            .map(|c| (c.entry_id, c.messages.len())),
        Some((eid(1), 2))
    );

    let e_asst = mk_entry(2, 1, "sys.assistant", Some(vec![asst_msg("stop", "a1")]));
    let e_sys = mk_entry(
        3,
        1,
        "app.custom",
        Some(vec![
            json!({"role": "system", "content": "mid_sys"}),
            user_msg("mid_extra"),
        ]),
    );
    let ctx_after_asst = derive_context(&[e1, e_asst, e_sys]);
    assert_eq!(
        ctx_after_asst.messages,
        vec![
            user_msg("u1"),
            user_msg("u2"),
            asst_msg("stop", "a1"),
            json!({"role": "system", "content": "mid_sys"}),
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
        Some(vec![json!({
            "role": "assistant",
            "model": "test-model",
            "stopReason": "toolUse",
            "content": [tool_call_block("c1", "read")]
        })]),
    );
    let a2 = mk_entry(
        2,
        1,
        "sys.assistant",
        Some(vec![json!({
            "role": "assistant",
            "model": "test-model",
            "stopReason": "toolUse",
            "content": [tool_call_block("c2", "edit")]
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
        ctx.messages.get(1).and_then(|m| m.get("toolCallId")),
        Some(&json!("c1"))
    );
    assert_eq!(
        ctx.messages.get(1).and_then(|m| m.get("isError")),
        Some(&json!(true))
    );
    assert_eq!(
        ctx.messages.get(3).and_then(|m| m.get("toolCallId")),
        Some(&json!("c2"))
    );
    assert_eq!(
        ctx.messages.get(3).and_then(|m| m.get("isError")),
        Some(&json!(false))
    );
}
