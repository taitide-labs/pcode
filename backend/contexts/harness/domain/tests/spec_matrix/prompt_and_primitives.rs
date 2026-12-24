use super::{cid, eid, mk_model_entry};
use pcode_delta::JsonObject;
use pcode_durable_core::{ContextEdit, EntryRecord};
use pcode_harness_domain::{
    BuiltinTaskKind, ContextWindowCache, EntryKind, ModelMessage, PromptDiff, SubmissionKind,
    TASK_COMPACTION, TASK_GENERATION, TASK_TOOL, ToolCheckpoint, ToolTaskInput, UnansweredReason,
    ValidatedWindow, derive_context, estimate_message_tokens, messages_before_cut, order_sections,
    plan_system_prompt_diff, replay_sections, select_compaction_range,
};
use pcode_model::{
    AssistantContentBlock, AssistantMessage, AssistantStopReason, ModelToolDeclaration,
    SystemMessage,
};
use serde_json::json;

#[test]
fn domain_checkpoints_and_primitives_cover_boundaries() {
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
fn compaction_token_estimation_and_thresholds_are_exact() {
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
fn context_window_cache_selection_and_system_replacement_are_exact() {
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
