//! Intent-driven tests for all 10 deterministic context derivation rules (`spec.md §2.1`) and fork traversal.

use pcode_session::{
    ContextEdit, ConversationId, ConversationParent, ConversationRecord, EntryId, EntryRecord,
    ROOT_CONVERSATION_ID, derive_context, visible_entries,
};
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
        mk_entry(
            1,
            1,
            "pi.user",
            Some(vec![json!({"role":"user","content":"u1"})]),
        ),
        mk_entry(
            2,
            1,
            "pi.assistant",
            Some(vec![json!({"role":"assistant","content":"a1"})]),
        ),
        mk_entry(
            3,
            1,
            "pi.user",
            Some(vec![json!({"role":"user","content":"parent_after_fork"})]),
        ),
        mk_entry(
            4,
            2,
            "pi.user",
            Some(vec![json!({"role":"user","content":"c2_u"})]),
        ),
        mk_entry(
            5,
            2,
            "pi.assistant",
            Some(vec![json!({"role":"assistant","content":"c2_after_fork"})]),
        ),
        mk_entry(
            6,
            3,
            "pi.user",
            Some(vec![json!({"role":"user","content":"c3_u"})]),
        ),
    ];
    let vis = visible_entries(cid(3), &convs, &entries);
    let ids: Vec<u64> = vis.iter().map(|e| e.id.get()).collect();
    assert_eq!(ids, vec![1, 2, 4, 6]);
}

#[test]
fn head_truncation_and_latest_edits_apply_deterministically() {
    let mut e1 = mk_entry(
        1,
        1,
        "pi.user",
        Some(vec![json!({"role":"user","content":"old"})]),
    );
    let e2 = mk_entry(
        2,
        1,
        "pi.user",
        Some(vec![json!({"role":"user","content":"kept1"})]),
    );
    let e3 = mk_entry(
        3,
        1,
        "pi.user",
        Some(vec![json!({"role":"user","content":"secret"})]),
    );
    let mut e4 = mk_entry(
        4,
        1,
        "pi.compaction",
        Some(vec![json!({"role":"user","content":"summary"})]),
    );
    e4.head = Some(eid(2));
    let mut e5 = mk_entry(5, 1, "app.edit", None);
    e5.edits = vec![
        ContextEdit::Omit { target: eid(3) },
        ContextEdit::Replace {
            target: eid(2),
            messages: vec![json!({"role":"user","content":"replaced"})],
        },
    ];
    e1.data = Some(json!({"ignored": true}));

    let ctx = derive_context(&[e1, e2, e3, e4, e5]);
    assert_eq!(ctx.head, Some(eid(4)));
    assert_eq!(
        ctx.messages,
        vec![
            json!({"role":"user","content":"summary"}),
            json!({"role":"user","content":"replaced"}),
        ]
    );
}

#[test]
fn tool_results_reordered_missing_synthesized_orphans_dropped_and_errors_filtered() {
    let e1 = mk_entry(
        1,
        1,
        "pi.assistant",
        Some(vec![json!({
            "role": "assistant",
            "stopReason": "toolUse",
            "toolCalls": [{"id": "c1", "name": "read"}, {"id": "c2", "name": "edit"}]
        })]),
    );
    let e2 = mk_entry(
        2,
        1,
        "pi.user",
        Some(vec![json!({"role":"user","content":"steer"})]),
    );
    let e3 = mk_entry(
        3,
        1,
        "pi.tool-result",
        Some(vec![
            json!({"role":"toolResult","toolCallId":"c2","toolName":"edit","content":"ok2","isError":false}),
        ]),
    );
    let e4 = mk_entry(
        4,
        1,
        "pi.tool-result",
        Some(vec![
            json!({"role":"toolResult","toolCallId":"orphan","toolName":"x","content":"drop","isError":false}),
        ]),
    );
    let e5 = mk_entry(
        5,
        1,
        "pi.assistant",
        Some(vec![
            json!({"role":"assistant","stopReason":"aborted","content":"partial"}),
        ]),
    );
    let e6 = mk_entry(
        6,
        1,
        "pi.assistant",
        Some(vec![
            json!({"role":"assistant","stopReason":"stop","content":"final"}),
        ]),
    );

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
    assert_eq!(
        ctx.messages.get(3).and_then(|m| m.get("content")),
        Some(&json!("steer"))
    );
    assert_eq!(
        ctx.messages.get(4).and_then(|m| m.get("content")),
        Some(&json!("final"))
    );
}

#[test]
fn baseline_system_message_moves_to_front_while_mid_conversation_system_stays_in_place() {
    let e1 = mk_entry(
        1,
        1,
        "pi.user",
        Some(vec![json!({"role":"user","content":"u1"})]),
    );
    let e2 = mk_entry(
        2,
        1,
        "pi.system",
        Some(vec![
            json!({"role":"system","content":"","sections":{"base":"sys1"}}),
        ]),
    );
    let e3 = mk_entry(
        3,
        1,
        "pi.assistant",
        Some(vec![
            json!({"role":"assistant","stopReason":"stop","content":"a1"}),
        ]),
    );
    let e4 = mk_entry(
        4,
        1,
        "pi.system",
        Some(vec![
            json!({"role":"system","content":"","sections":{"extra":"sys2"}}),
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
}
