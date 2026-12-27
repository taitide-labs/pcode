#![expect(
    clippy::expect_used,
    reason = "context cache black-box tests fail loudly on invalid fixture setup"
)]

use pcode_delta::JsonObject;
use pcode_durable_core::{ContextEdit, ConversationId, EntryId, EntryRecord, ROOT_CONVERSATION_ID};
use pcode_harness_domain::{
    AssistantContentBlock, AssistantMessage, AssistantStopReason, ContextWindowCache, ENTRY_SYSTEM,
    ModelMessage, SystemMessage, derive_context, replay_active_tools, replay_sections,
};
use pcode_model::ModelToolDeclaration;
use serde_json::json;
use std::sync::Arc;

fn cid() -> ConversationId {
    ROOT_CONVERSATION_ID
}

fn eid(raw: u64) -> EntryId {
    EntryId::new(raw).expect("non-zero entry id")
}

fn mk_entry(
    raw_id: u64,
    kind: &str,
    model: Option<Vec<ModelMessage>>,
    head: Option<EntryId>,
    edits: Vec<ContextEdit>,
) -> EntryRecord {
    EntryRecord {
        id: eid(raw_id),
        conversation_id: cid(),
        kind: kind.to_owned(),
        model,
        data: None,
        head,
        edits,
        by_task_id: None,
    }
}

fn asst_text(text: &str) -> ModelMessage {
    ModelMessage::Assistant(AssistantMessage {
        model: "m".to_owned(),
        stop_reason: AssistantStopReason::Stop,
        content: vec![AssistantContentBlock::text(text)],
        ..AssistantMessage::default()
    })
}

fn asst_excluded(text: &str) -> ModelMessage {
    ModelMessage::Assistant(AssistantMessage {
        model: "m".to_owned(),
        stop_reason: AssistantStopReason::Error,
        content: vec![AssistantContentBlock::text(text)],
        ..AssistantMessage::default()
    })
}

fn asst_calls(call_ids: &[&str]) -> ModelMessage {
    ModelMessage::Assistant(AssistantMessage {
        model: "m".to_owned(),
        stop_reason: AssistantStopReason::ToolUse,
        content: call_ids
            .iter()
            .map(|id| AssistantContentBlock::tool_call(*id, "echo", JsonObject::new()))
            .collect(),
        ..AssistantMessage::default()
    })
}

fn tool_res(call_id: &str, text: &str) -> ModelMessage {
    ModelMessage::tool_result_text(call_id, "echo", text, false)
}

fn sys_entry(raw_id: u64, key: &str, val: &str, tool_name: Option<&str>) -> EntryRecord {
    let tools_added = tool_name.map_or_default(|name| {
        vec![ModelToolDeclaration {
            name: name.to_owned(),
            description: format!("desc {name}"),
            parameters_schema: json!({ "type": "object" }),
        }]
    });
    mk_entry(
        raw_id,
        ENTRY_SYSTEM,
        Some(vec![ModelMessage::System(SystemMessage {
            content: String::new(),
            sections: vec![(key.to_owned(), Some(val.to_owned()))],
            tools_added,
            tools_removed: Vec::new(),
        })]),
        None,
        Vec::new(),
    )
}

fn assert_matches_stateless(cache: &ContextWindowCache, active: &[EntryRecord]) {
    let expected = derive_context(active);
    assert_eq!(
        cache.derived(),
        &expected,
        "cached derived context must match stateless derive_context"
    );
    assert_eq!(
        cache.derived().estimated_tokens,
        expected.estimated_tokens,
        "cached estimated_tokens must match stateless derive_context"
    );
    assert_eq!(
        cache.shown_sections(),
        replay_sections(&expected.messages).as_slice(),
        "cached shown_sections must match replay_sections"
    );
    assert_eq!(
        cache.active_tools(),
        replay_active_tools(&expected.messages).as_slice(),
        "cached active_tools must match replay_active_tools"
    );
    assert_eq!(
        cache.shown_sections_shared().as_ref(),
        cache.shown_sections(),
        "shown_sections_shared must match shown_sections"
    );
    assert_eq!(
        cache.active_tools_shared().as_ref(),
        cache.active_tools(),
        "active_tools_shared must match active_tools"
    );
}

#[test]
fn empty_cache_accessors_and_derive_at_behave_consistently() {
    let mut cache = ContextWindowCache::from_active_entries(Vec::new());
    assert_eq!(cache.head_start(), None, "empty cache has no head_start");
    assert_eq!(
        cache.active_start(),
        None,
        "empty cache has no active_start"
    );
    assert_eq!(cache.tail_id(), None, "empty cache has no tail_id");
    assert_eq!(
        cache.latest_entry_id(),
        None,
        "empty cache has no latest_entry_id"
    );
    assert_eq!(cache.head_id(), None, "empty cache has no head_id");
    assert!(
        !cache.has_system_after_head(),
        "empty cache has no system after head"
    );
    assert!(
        cache.pre_head_system_entries().is_empty(),
        "empty cache has no pre-head system entries"
    );
    assert_eq!(
        cache.baseline_system_omits(),
        None,
        "empty cache has no baseline system omits"
    );
    assert!(
        cache.active_entries().is_empty(),
        "empty cache has no active entries"
    );
    assert!(
        cache.get_entry(eid(1)).is_none(),
        "empty cache lookup must miss"
    );
    let derived_at_1 = cache.derive_at(eid(1)).expect("empty cache derive_at");
    assert_eq!(
        derived_at_1.as_ref(),
        &derive_context(&[]),
        "empty cache derive_at must return empty derived context"
    );
    cache.advance(&[]);
    assert_eq!(
        cache.tail_id(),
        None,
        "advancing empty slice must leave tail_id empty"
    );
}

#[test]
fn system_head_metadata_tracks_pre_and_post_head_system_boundaries() {
    let pre_sys_outside = sys_entry(1, "old", "drop", None);
    let pre_sys_start = sys_entry(2, "base", "keep", Some("read"));
    let pre_sys_mid = sys_entry(3, "extra", "v2", None);
    let non_sys = mk_entry(
        4,
        "sys.user",
        Some(vec![ModelMessage::user_text("u")]),
        None,
        Vec::new(),
    );
    let head_is_sys = mk_entry(
        5,
        ENTRY_SYSTEM,
        Some(vec![ModelMessage::user_text("summary")]),
        Some(eid(2)),
        Vec::new(),
    );

    let mut cache = ContextWindowCache::from_active_entries(vec![
        pre_sys_outside,
        pre_sys_start.clone(),
        pre_sys_mid.clone(),
        non_sys.clone(),
        head_is_sys.clone(),
    ]);
    assert_eq!(
        cache.head_start(),
        Some(eid(2)),
        "head_start must match head entry pointer"
    );
    assert_eq!(
        cache.active_start(),
        Some(eid(2)),
        "active_start must match head_start"
    );
    assert_eq!(
        cache.head_id(),
        Some(eid(5)),
        "head_id must match id of entry carrying head pointer"
    );
    assert_eq!(
        cache.tail_id(),
        Some(eid(5)),
        "tail_id must match last active entry"
    );
    assert_eq!(
        cache.latest_entry_id(),
        Some(eid(5)),
        "latest_entry_id must match tail_id"
    );
    assert_eq!(
        cache
            .active_entries()
            .iter()
            .map(|e| e.id)
            .collect::<Vec<_>>(),
        vec![eid(2), eid(3), eid(4), eid(5)],
        "entries before head_start must be trimmed"
    );
    assert!(
        !cache.has_system_after_head(),
        "system entry with id == head_id must not count as post-head"
    );
    assert_eq!(
        cache.pre_head_system_entries(),
        &[eid(2), eid(3)],
        "pre_head_system_entries must include id == head_start and exclude id == head_id"
    );
    assert_eq!(
        cache.baseline_system_omits(),
        Some(&[eid(2), eid(3)][..]),
        "baseline_system_omits must expose pre-head system entries when none follow head"
    );

    let post_sys = sys_entry(6, "post", "fresh", Some("write"));
    cache.advance(std::slice::from_ref(&post_sys));
    assert!(
        cache.has_system_after_head(),
        "system entry with id == head_id + 1 must flip has_system_after_head to true"
    );
    assert!(
        cache.pre_head_system_entries().is_empty(),
        "pre_head_system_entries must clear once a post-head system entry exists"
    );
    assert_eq!(
        cache.baseline_system_omits(),
        None,
        "baseline_system_omits must be None once a post-head system entry exists"
    );
    assert_matches_stateless(
        &cache,
        &[pre_sys_start, pre_sys_mid, non_sys, head_is_sys, post_sys],
    );
}

#[test]
fn system_head_metadata_handles_multiple_heads_and_model_less_post_head_system() {
    let older_head = mk_entry(
        4,
        "sys.compaction",
        Some(vec![ModelMessage::user_text("older summary")]),
        Some(eid(3)),
        Vec::new(),
    );
    let newer_head = mk_entry(
        5,
        "sys.compaction",
        Some(vec![ModelMessage::user_text("newer summary")]),
        Some(eid(2)),
        Vec::new(),
    );
    let multi_head_cache = ContextWindowCache::from_active_entries(vec![
        older_head,
        sys_entry(2, "base", "keep", None),
        sys_entry(3, "mid", "v", None),
        newer_head,
    ]);
    assert_eq!(
        multi_head_cache.pre_head_system_entries(),
        &[eid(2), eid(3)],
        "compute_system_head_metadata must read range_start from latest head_id rather than older head entries"
    );

    let mut head_no_post = ContextWindowCache::from_active_entries(vec![
        sys_entry(2, "base", "keep", None),
        mk_entry(
            3,
            "sys.compaction",
            Some(vec![ModelMessage::user_text("summary")]),
            Some(eid(2)),
            Vec::new(),
        ),
    ]);
    assert!(
        !head_no_post.has_system_after_head(),
        "system flag must start false before post-head ENTRY_SYSTEM arrives"
    );
    let post_sys_empty_model = mk_entry(4, ENTRY_SYSTEM, None, None, Vec::new());
    head_no_post.advance(std::slice::from_ref(&post_sys_empty_model));
    assert!(
        head_no_post.has_system_after_head(),
        "ENTRY_SYSTEM entry with empty model after head must trigger recompute and set has_system_after_head"
    );
    assert!(
        head_no_post.pre_head_system_entries().is_empty(),
        "pre_head_system_entries must clear after model-less post-head ENTRY_SYSTEM"
    );
}

#[test]
fn derive_at_handles_tail_hit_head_bounds_and_later_heads() {
    let e1 = mk_entry(
        1,
        "sys.user",
        Some(vec![ModelMessage::user_text("u1")]),
        None,
        Vec::new(),
    );
    let e2 = mk_entry(
        2,
        "sys.user",
        Some(vec![ModelMessage::user_text("u2")]),
        Some(eid(2)),
        Vec::new(),
    );
    let e3 = mk_entry(
        3,
        "sys.assistant",
        Some(vec![asst_text("a3")]),
        None,
        Vec::new(),
    );
    let e4 = mk_entry(
        4,
        "sys.user",
        Some(vec![ModelMessage::user_text("u4")]),
        Some(eid(3)),
        Vec::new(),
    );
    let e5 = mk_entry(
        5,
        "sys.assistant",
        Some(vec![asst_text("a5")]),
        None,
        Vec::new(),
    );

    let cache =
        ContextWindowCache::from_active_entries(vec![e1, e2, e3.clone(), e4.clone(), e5.clone()]);
    let shared = cache.derived_shared();
    let tail_hit = cache.derive_at(eid(5)).expect("tail hit must succeed");
    assert!(
        Arc::ptr_eq(&shared, &tail_hit),
        "derive_at(tail_id) must reuse the cached Arc without recomputing"
    );
    assert!(
        cache.derive_at(eid(2)).is_none(),
        "derive_at below head_start must return None"
    );
    assert!(
        cache.derive_at(eid(3)).is_none(),
        "derive_at before a later head entry must return None"
    );
    let at_head = cache
        .derive_at(eid(4))
        .expect("derive_at on latest head entry must succeed");
    assert_eq!(
        at_head.as_ref(),
        &derive_context(&[e3.clone(), e4]),
        "derive_at(head_id) must match stateless derive_context up to head_id"
    );

    let no_head_cache = ContextWindowCache::from_active_entries(vec![e3.clone(), e5]);
    let at_first = no_head_cache
        .derive_at(eid(3))
        .expect("derive_at without head must succeed");
    assert_eq!(
        at_first.as_ref(),
        &derive_context(&[e3]),
        "derive_at in middle of unheaded history must match prefix derivation"
    );
    let before_all = no_head_cache
        .derive_at(eid(1))
        .expect("derive_at before first entry without head must succeed");
    assert_eq!(
        before_all.as_ref(),
        &derive_context(&[]),
        "derive_at before first entry without head must return empty context"
    );
}

#[test]
fn get_entry_handles_sorted_binary_search_and_unsorted_duplicates() {
    let e2 = mk_entry(
        2,
        "sys.user",
        Some(vec![ModelMessage::user_text("u2")]),
        None,
        Vec::new(),
    );
    let e4 = mk_entry(
        4,
        "sys.user",
        Some(vec![ModelMessage::user_text("u4")]),
        None,
        Vec::new(),
    );
    let e6 = mk_entry(
        6,
        "sys.user",
        Some(vec![ModelMessage::user_text("u6")]),
        None,
        Vec::new(),
    );
    let sorted = ContextWindowCache::from_active_entries(vec![e2, e4, e6]);
    assert_eq!(
        sorted.get_entry(eid(2)).map(|e| e.id),
        Some(eid(2)),
        "binary search must find first entry"
    );
    assert_eq!(
        sorted.get_entry(eid(4)).map(|e| e.id),
        Some(eid(4)),
        "binary search must find middle entry"
    );
    assert_eq!(
        sorted.get_entry(eid(6)).map(|e| e.id),
        Some(eid(6)),
        "binary search must find last entry"
    );
    assert!(
        sorted.get_entry(eid(1)).is_none(),
        "binary search must miss below first id"
    );
    assert!(
        sorted.get_entry(eid(5)).is_none(),
        "binary search must miss between ids"
    );
    assert!(
        sorted.get_entry(eid(9)).is_none(),
        "binary search must miss above last id"
    );

    let mut dup_first = mk_entry(
        2,
        "sys.user",
        Some(vec![ModelMessage::user_text("first")]),
        None,
        Vec::new(),
    );
    dup_first.data = Some(json!("first"));
    let mut dup_second = mk_entry(
        2,
        "sys.user",
        Some(vec![ModelMessage::user_text("second")]),
        None,
        Vec::new(),
    );
    dup_second.data = Some(json!("second"));
    let dup_cache = ContextWindowCache::from_active_entries(vec![dup_first, dup_second]);
    assert_eq!(
        dup_cache
            .get_entry(eid(2))
            .and_then(|e| e.data.as_ref())
            .and_then(serde_json::Value::as_str),
        Some("second"),
        "duplicate ids must mark cache unsorted and return latest matching entry"
    );
    assert!(
        dup_cache.get_entry(eid(3)).is_none(),
        "unsorted cache lookup must return None for missing id"
    );
}

#[test]
fn advance_fast_append_and_trailing_turn_maintain_exact_tokens_and_boundaries() {
    let e1 = mk_entry(
        1,
        "sys.user",
        Some(vec![ModelMessage::user_text("hello world")]),
        None,
        Vec::new(),
    );
    let e2 = mk_entry(2, "ext.note", None, None, Vec::new());
    let e3 = mk_entry(
        3,
        "sys.assistant",
        Some(vec![asst_excluded("ignored error")]),
        None,
        Vec::new(),
    );
    let e4 = mk_entry(
        4,
        "sys.assistant",
        Some(vec![asst_text("first clean reply")]),
        None,
        Vec::new(),
    );
    let e5 = mk_entry(
        5,
        "sys.assistant",
        Some(vec![asst_calls(&["c1", "c2"])]),
        None,
        Vec::new(),
    );
    let e6 = mk_entry(
        6,
        "sys.tool_result",
        Some(vec![tool_res("c2", "result two longer text")]),
        None,
        Vec::new(),
    );
    let e7 = mk_entry(
        7,
        "sys.assistant",
        Some(vec![asst_calls(&["c3"])]),
        None,
        Vec::new(),
    );
    let e8 = mk_entry(
        8,
        "sys.user",
        Some(vec![ModelMessage::user_text(
            "after tool call without result",
        )]),
        None,
        Vec::new(),
    );

    let mut history = vec![e1.clone()];
    let mut cache = ContextWindowCache::from_active_entries(history.clone());
    assert_matches_stateless(&cache, &history);

    cache.advance(std::slice::from_ref(&e1));
    assert_eq!(
        cache.active_entries().len(),
        1,
        "advancing entry with id == tail_id must be ignored"
    );

    for next in [e2, e3, e4, e5, e6, e7, e8] {
        cache.advance(&[next.clone(), next.clone()]);
        history.push(next);
        assert_matches_stateless(&cache, &history);
    }

    let e9 = mk_entry(
        9,
        "sys.assistant",
        Some(vec![asst_excluded("bad"), asst_text("recovered")]),
        None,
        Vec::new(),
    );
    cache.advance(std::slice::from_ref(&e9));
    history.push(e9);
    assert_matches_stateless(&cache, &history);

    let e10 = mk_entry(
        10,
        "sys.tool_result",
        Some(vec![tool_res("orphan", "should vanish")]),
        None,
        Vec::new(),
    );
    cache.advance(std::slice::from_ref(&e10));
    history.push(e10);
    assert_matches_stateless(&cache, &history);

    let e11_empty_vec = mk_entry(11, "ext.empty_model", Some(Vec::new()), None, Vec::new());
    let contribs_before = cache.derived().contributions.len();
    cache.advance(std::slice::from_ref(&e11_empty_vec));
    history.push(e11_empty_vec);
    assert_eq!(
        cache.derived().contributions.len(),
        contribs_before,
        "fast-appending Some(vec![]) must not push an empty EntryContribution"
    );
    assert_matches_stateless(&cache, &history);
}

#[test]
fn advance_respects_forward_edits_system_messages_and_tail_turn_resets() {
    let e1 = mk_entry(
        1,
        "sys.user",
        Some(vec![ModelMessage::user_text("start")]),
        None,
        Vec::new(),
    );
    let e2 = mk_entry(
        2,
        "ext.edit",
        None,
        None,
        vec![ContextEdit::Omit { target: eid(4) }],
    );
    let e3 = mk_entry(
        3,
        "sys.assistant",
        Some(vec![asst_text("before forward edit")]),
        None,
        Vec::new(),
    );
    let e4 = mk_entry(
        4,
        "sys.assistant",
        Some(vec![asst_calls(&["c_omitted"])]),
        None,
        Vec::new(),
    );
    let e5 = mk_entry(
        5,
        "sys.tool_result",
        Some(vec![tool_res("c_omitted", "should not appear")]),
        None,
        Vec::new(),
    );
    let mut history = vec![e1, e2, e3];
    let mut cache = ContextWindowCache::from_active_entries(history.clone());
    assert_matches_stateless(&cache, &history);

    cache.advance(std::slice::from_ref(&e4));
    history.push(e4);
    assert_matches_stateless(&cache, &history);

    cache.advance(std::slice::from_ref(&e5));
    history.push(e5);
    assert_matches_stateless(&cache, &history);

    let mut no_asst_history = vec![
        mk_entry(
            1,
            "sys.user",
            Some(vec![ModelMessage::user_text("u1")]),
            None,
            Vec::new(),
        ),
        mk_entry(
            2,
            "ext.edit",
            None,
            None,
            vec![ContextEdit::Omit { target: eid(4) }],
        ),
    ];
    let mut no_asst_cache = ContextWindowCache::from_active_entries(no_asst_history.clone());
    let e4_omitted_user = mk_entry(
        4,
        "sys.user",
        Some(vec![ModelMessage::user_text("must be omitted")]),
        None,
        Vec::new(),
    );
    no_asst_cache.advance(std::slice::from_ref(&e4_omitted_user));
    no_asst_history.push(e4_omitted_user);
    assert_matches_stateless(&no_asst_cache, &no_asst_history);
    assert_eq!(
        no_asst_cache.derived().messages.len(),
        1,
        "advancing entry with id == max_edit_target must trigger full recompute and apply forward omit even with no prior assistant"
    );
}

#[test]
fn advance_resets_tail_turn_on_inline_system_and_trims_on_new_head() {
    let mut history = vec![
        mk_entry(
            1,
            "sys.user",
            Some(vec![ModelMessage::user_text("start")]),
            None,
            Vec::new(),
        ),
        mk_entry(
            3,
            "sys.assistant",
            Some(vec![asst_text("before system")]),
            None,
            Vec::new(),
        ),
    ];
    let mut cache = ContextWindowCache::from_active_entries(history.clone());

    let e6 = mk_entry(
        6,
        "ext.custom_sys",
        Some(vec![ModelMessage::system_text("inline system")]),
        None,
        Vec::new(),
    );
    cache.advance(std::slice::from_ref(&e6));
    history.push(e6);
    assert_matches_stateless(&cache, &history);

    let e7 = mk_entry(
        7,
        "sys.tool_result",
        Some(vec![tool_res("orphan_after_sys", "drop")]),
        None,
        Vec::new(),
    );
    cache.advance(std::slice::from_ref(&e7));
    history.push(e7);
    assert_matches_stateless(&cache, &history);

    let e8 = mk_entry(
        8,
        "sys.assistant",
        Some(vec![asst_text("turn after system")]),
        None,
        Vec::new(),
    );
    let e9 = mk_entry(
        9,
        "ext.mixed_tr_first",
        Some(vec![tool_res("x", "first"), asst_text("not clean start")]),
        None,
        Vec::new(),
    );
    cache.advance(&[e8.clone(), e9.clone()]);
    history.push(e8);
    history.push(e9);
    assert_matches_stateless(&cache, &history);

    let e10 = mk_entry(
        10,
        "sys.assistant",
        Some(vec![asst_text("new head")]),
        Some(eid(8)),
        Vec::new(),
    );
    cache.advance(std::slice::from_ref(&e10));
    let active_after_head: Vec<EntryRecord> = history
        .into_iter()
        .chain(std::iter::once(e10))
        .filter(|e| e.id >= eid(8))
        .collect();
    assert_eq!(
        cache.head_start(),
        Some(eid(8)),
        "advance with head entry must update head_start"
    );
    assert_eq!(
        cache
            .active_entries()
            .iter()
            .map(|e| e.id)
            .collect::<Vec<_>>(),
        vec![eid(8), eid(9), eid(10)],
        "advance with head entry must trim entries before new head_start"
    );
    assert_matches_stateless(&cache, &active_after_head);
}

#[test]
fn advance_trailing_turn_without_prior_assistant_and_non_monotonic_edits_match_oracle() {
    let e1 = mk_entry(
        1,
        "sys.user",
        Some(vec![ModelMessage::user_text("only user")]),
        None,
        Vec::new(),
    );
    let e2 = mk_entry(
        2,
        "sys.tool_result",
        Some(vec![tool_res("ghost", "drop")]),
        None,
        Vec::new(),
    );
    let e3 = mk_entry(
        3,
        "sys.assistant",
        Some(vec![asst_calls(&["c1"])]),
        None,
        Vec::new(),
    );
    let e4 = mk_entry(
        4,
        "sys.tool_result",
        Some(vec![tool_res("c1", "ok")]),
        None,
        Vec::new(),
    );
    let e5 = mk_entry(
        5,
        "ext.edit",
        None,
        None,
        vec![
            ContextEdit::Omit { target: eid(9) },
            ContextEdit::Replace {
                target: eid(3),
                messages: vec![asst_text("replaced")],
            },
        ],
    );
    let e6 = mk_entry(
        6,
        "sys.assistant",
        Some(vec![asst_calls(&["c_mid"])]),
        None,
        Vec::new(),
    );
    let e7 = mk_entry(
        7,
        "sys.tool_result",
        Some(vec![tool_res("c_mid", "mid ok")]),
        None,
        Vec::new(),
    );

    let mut history = vec![e1];
    let mut cache = ContextWindowCache::from_active_entries(history.clone());
    for next in [e2, e3, e4, e5, e6, e7] {
        cache.advance(std::slice::from_ref(&next));
        history.push(next);
        assert_matches_stateless(&cache, &history);
    }

    let mut full_after_unsorted = vec![
        mk_entry(
            4,
            "sys.user",
            Some(vec![ModelMessage::user_text("u4")]),
            None,
            Vec::new(),
        ),
        mk_entry(
            2,
            "sys.user",
            Some(vec![ModelMessage::user_text("u2")]),
            None,
            Vec::new(),
        ),
    ];
    let mut unsorted_cache = ContextWindowCache::from_active_entries(full_after_unsorted.clone());
    let e8 = mk_entry(
        8,
        "sys.tool_result",
        Some(vec![tool_res("orphan", "drop")]),
        None,
        Vec::new(),
    );
    unsorted_cache.advance(std::slice::from_ref(&e8));
    full_after_unsorted.push(e8);
    assert_matches_stateless(&unsorted_cache, &full_after_unsorted);
}
