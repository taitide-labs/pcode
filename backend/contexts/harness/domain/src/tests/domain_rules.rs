//! Intent-driven tests for Harness pure domain rules (`harness:INV-02, INV-05, INV-06, INV-07`).

use crate::{
    BoundaryKind, InboxState, compute_system_prompt_diff, estimate_message_tokens,
    has_queued_reset, is_display_only_write, is_stale_head_write, select_boundary,
    select_compaction_range, withdraw_on_abort,
};
use pcode_harness_public::{InboxItem, OnAbortPolicy, QueueMode};
use pcode_session::{
    ContextEdit, DerivedContext, EntryContribution, EntryDraft, EntryHead, EntryId, SubmissionId,
};
use serde_json::json;
use std::collections::BTreeMap;

fn eid(raw: u64) -> EntryId {
    EntryId::new(raw).unwrap_or_else(|| unreachable!())
}

fn sid(raw: u64) -> SubmissionId {
    SubmissionId::new(raw).unwrap_or_else(|| unreachable!())
}

#[test]
fn display_only_write_and_queued_reset_rules() {
    let display_only = EntryDraft {
        kind: "app.note".to_owned(),
        model: None,
        data: Some(json!({"info": "hi"})),
        head: None,
        edits: Vec::new(),
        by_task_id: None,
    };
    assert!(is_display_only_write(&display_only));

    let with_empty_model = EntryDraft {
        model: Some(Vec::new()),
        ..display_only.clone()
    };
    assert!(!is_display_only_write(&with_empty_model));

    let with_head = EntryDraft {
        head: Some(EntryHead::SelfEntry),
        ..display_only.clone()
    };
    assert!(!is_display_only_write(&with_head));

    let with_edit = EntryDraft {
        edits: vec![ContextEdit::Omit { target: eid(1) }],
        ..display_only
    };
    assert!(!is_display_only_write(&with_edit));

    let inbox_with_reset = InboxState {
        items: vec![InboxItem::Write {
            id: sid(1),
            entry: json!({"kind": "pi.reset", "head": "self"})
                .as_object()
                .cloned()
                .unwrap_or_default(),
        }],
    };
    assert!(has_queued_reset(&inbox_with_reset));
    assert!(!has_queued_reset(&InboxState::default()));
}

#[test]
fn boundary_selection_stale_head_and_abort_withdrawal() {
    let inbox = InboxState {
        items: vec![
            InboxItem::Steer {
                id: sid(1),
                content: "s1".to_owned(),
                entry_kind: None,
                entry_data: None,
                on_abort: OnAbortPolicy::Withdraw,
            },
            InboxItem::Write {
                id: sid(2),
                entry: json!({"kind": "app.log", "data": {"x": 1}})
                    .as_object()
                    .cloned()
                    .unwrap_or_default(),
            },
            InboxItem::Steer {
                id: sid(3),
                content: "s2".to_owned(),
                entry_kind: None,
                entry_data: None,
                on_abort: OnAbortPolicy::Keep,
            },
            InboxItem::FollowUp {
                id: sid(4),
                content: "f1".to_owned(),
                entry_kind: None,
                entry_data: None,
                on_abort: OnAbortPolicy::Withdraw,
            },
        ],
    };

    let post_tools = select_boundary(
        &inbox,
        BoundaryKind::PostTools,
        QueueMode::OneAtATime,
        QueueMode::OneAtATime,
    );
    assert_eq!(post_tools.writes.len(), 1);
    assert_eq!(post_tools.user_items.len(), 1);
    assert_eq!(
        post_tools.user_items.first().map(InboxItem::submission_id),
        Some(sid(1))
    );
    assert_eq!(post_tools.remaining.len(), 2);
    assert!(!post_tools.selected_reset);

    let final_all = select_boundary(&inbox, BoundaryKind::Final, QueueMode::All, QueueMode::All);
    assert_eq!(final_all.writes.len(), 1);
    assert_eq!(final_all.user_items.len(), 3);
    assert!(final_all.remaining.is_empty());

    let (withdrawn, retained) = withdraw_on_abort(&inbox);
    let withdrawn_ids: Vec<SubmissionId> = withdrawn.iter().map(InboxItem::submission_id).collect();
    let retained_ids: Vec<SubmissionId> = retained.iter().map(InboxItem::submission_id).collect();
    assert_eq!(withdrawn_ids, vec![sid(1), sid(4)]);
    assert_eq!(retained_ids, vec![sid(2), sid(3)]);

    assert!(!is_stale_head_write(
        Some(EntryHead::SelfEntry),
        Some(eid(10))
    ));
    assert!(is_stale_head_write(
        Some(EntryHead::Entry(eid(5))),
        Some(eid(10))
    ));
    assert!(!is_stale_head_write(
        Some(EntryHead::Entry(eid(10))),
        Some(eid(10))
    ));
    assert!(!is_stale_head_write(None, Some(eid(10))));
}

#[test]
fn system_prompt_diff_preserves_cache_stability() {
    let mut prev_sec = BTreeMap::new();
    prev_sec.insert("base".to_owned(), "You are PCode.".to_owned());
    prev_sec.insert("old".to_owned(), "drop me".to_owned());

    let mut prev_tools = BTreeMap::new();
    prev_tools.insert("read".to_owned(), json!({"name": "read", "version": 1}));

    let same = compute_system_prompt_diff(&prev_sec, &prev_sec, &prev_tools, &prev_tools);
    assert!(same.is_empty());

    let mut next_sec = BTreeMap::new();
    next_sec.insert("base".to_owned(), "You are PCode.".to_owned());
    next_sec.insert("cwd".to_owned(), "/repo".to_owned());

    let mut next_tools = BTreeMap::new();
    next_tools.insert("read".to_owned(), json!({"name": "read", "version": 2}));

    let diff = compute_system_prompt_diff(&prev_sec, &next_sec, &prev_tools, &next_tools);
    assert!(!diff.is_empty());
    assert_eq!(
        diff.set_sections.get("cwd").map(String::as_str),
        Some("/repo")
    );
    assert!(!diff.set_sections.contains_key("base"));
    assert_eq!(diff.removed_sections, vec!["old".to_owned()]);
    assert!(diff.set_tools.contains_key("read"));
}

#[test]
fn compaction_range_selection_never_splits_assistant_from_tool_results() {
    let big_result = "x".repeat(400);
    let m1 = json!({"role": "user", "content": "first question with enough content to summarize"});
    let m2 = json!({"role": "assistant", "stopReason": "toolUse", "toolCalls": [{"id": "c1", "name": "read"}]});
    let m3 = json!({"role": "toolResult", "toolCallId": "c1", "toolName": "read", "content": big_result, "isError": false});
    let m4 = json!({"role": "assistant", "stopReason": "stop", "content": "final short reply"});

    assert!(estimate_message_tokens(&m3) >= 100);

    let ctx = DerivedContext {
        head: None,
        messages: vec![m1.clone(), m2.clone(), m3.clone(), m4.clone()],
        contributions: vec![
            EntryContribution {
                entry_id: eid(1),
                messages: vec![m1],
            },
            EntryContribution {
                entry_id: eid(2),
                messages: vec![m2],
            },
            EntryContribution {
                entry_id: eid(3),
                messages: vec![m3],
            },
            EntryContribution {
                entry_id: eid(4),
                messages: vec![m4],
            },
        ],
    };

    assert_eq!(select_compaction_range(&ctx, 10_000), None);

    let selected = select_compaction_range(&ctx, 50);
    assert!(selected.is_some());
    if let Some(sel) = selected {
        assert_eq!(sel.tail, eid(4));
        assert_eq!(sel.first_kept, eid(4));
        assert_eq!(sel.messages_to_summarize.len(), 3);
    }
}
