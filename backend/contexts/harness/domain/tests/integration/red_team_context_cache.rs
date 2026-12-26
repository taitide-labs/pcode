#![expect(
    clippy::expect_used,
    reason = "red-team differential proptest fails loudly on oracle divergence"
)]

use pcode_delta::JsonObject;
use pcode_durable_core::{ContextEdit, ConversationId, EntryId, EntryRecord, ROOT_CONVERSATION_ID};
use pcode_harness_domain::{
    AssistantContentBlock, AssistantMessage, AssistantStopReason, ContextWindowCache, ENTRY_SYSTEM,
    ModelMessage, SystemMessage, derive_context, replay_active_tools, replay_sections,
};
use pcode_model::ModelToolDeclaration;
use proptest::prelude::*;
use serde_json::json;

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

fn asst_calls(call_ids: &[u8]) -> ModelMessage {
    ModelMessage::Assistant(AssistantMessage {
        model: "m".to_owned(),
        stop_reason: AssistantStopReason::ToolUse,
        content: call_ids
            .iter()
            .map(|c| AssistantContentBlock::tool_call(format!("c{c}"), "echo", JsonObject::new()))
            .collect(),
        ..AssistantMessage::default()
    })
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

fn tool_res(call_id: u8, tag: u8) -> ModelMessage {
    ModelMessage::tool_result_text(format!("c{call_id}"), "echo", format!("r{tag}"), false)
}

fn sys_msg(sec_idx: u8, val_opt: Option<u8>, tool_opt: Option<(u8, bool)>) -> ModelMessage {
    let sections = vec![(format!("s{sec_idx}"), val_opt.map(|v| format!("v{v}")))];
    let mut tools_added = Vec::new();
    let mut tools_removed = Vec::new();
    if let Some((t, add)) = tool_opt {
        if add {
            tools_added.push(ModelToolDeclaration {
                name: format!("t{t}"),
                description: format!("d{t}"),
                parameters_schema: json!({ "type": "object" }),
            });
        } else {
            tools_removed.push(format!("t{t}"));
        }
    }
    ModelMessage::System(SystemMessage {
        content: String::new(),
        sections,
        tools_added,
        tools_removed,
    })
}

#[derive(Debug, Clone)]
enum GenOp {
    User(u8),
    AsstText(u8),
    AsstCalls(Vec<u8>),
    AsstExcluded(u8),
    MixedAsstAndOldResult(u8, u8),
    ToolResult(u8, u8),
    OrphanToolResult(u8),
    System(u8, Option<u8>, Option<(u8, bool)>),
    EditOmit(usize),
    EditReplace(usize, u8),
    CompactHead(usize),
    EmptyData,
}

fn gen_op_strategy() -> impl Strategy<Value = GenOp> {
    prop_oneof![
        3 => (0u8..8).prop_map(GenOp::User),
        3 => (0u8..8).prop_map(GenOp::AsstText),
        3 => prop::collection::vec(0u8..5, 1..=3).prop_map(GenOp::AsstCalls),
        1 => (0u8..4).prop_map(GenOp::AsstExcluded),
        2 => (0u8..5, 0u8..5).prop_map(|(a, b)| GenOp::MixedAsstAndOldResult(a, b)),
        4 => (0u8..5, 0u8..8).prop_map(|(c, t)| GenOp::ToolResult(c, t)),
        2 => (90u8..95).prop_map(GenOp::OrphanToolResult),
        2 => (
            0u8..4,
            proptest::option::of(0u8..4),
            proptest::option::of((0u8..3, any::<bool>())),
        )
            .prop_map(|(s, v, t)| GenOp::System(s, v, t)),
        2 => (0usize..32).prop_map(GenOp::EditOmit),
        2 => (0usize..32, 0u8..6).prop_map(|(i, v)| GenOp::EditReplace(i, v)),
        1 => (0usize..32).prop_map(GenOp::CompactHead),
        1 => Just(GenOp::EmptyData),
    ]
}

fn materialize_op(raw_id: u64, op: &GenOp, prior_ids: &[EntryId]) -> EntryRecord {
    match op {
        GenOp::User(n) => mk_entry(
            raw_id,
            "sys.user",
            Some(vec![ModelMessage::user_text(format!("u{n}"))]),
            None,
            Vec::new(),
        ),
        GenOp::AsstText(n) => mk_entry(
            raw_id,
            "sys.assistant",
            Some(vec![asst_text(&format!("a{n}"))]),
            None,
            Vec::new(),
        ),
        GenOp::AsstCalls(ids) => mk_entry(
            raw_id,
            "sys.assistant",
            Some(vec![asst_calls(ids)]),
            None,
            Vec::new(),
        ),
        GenOp::AsstExcluded(n) => mk_entry(
            raw_id,
            "sys.assistant",
            Some(vec![asst_excluded(&format!("e{n}"))]),
            None,
            Vec::new(),
        ),
        GenOp::MixedAsstAndOldResult(a, r) => mk_entry(
            raw_id,
            "ext.mixed",
            Some(vec![asst_text(&format!("m{a}")), tool_res(*r, *a)]),
            None,
            Vec::new(),
        ),
        GenOp::ToolResult(c, t) => mk_entry(
            raw_id,
            "sys.tool_result",
            Some(vec![tool_res(*c, *t)]),
            None,
            Vec::new(),
        ),
        GenOp::OrphanToolResult(c) => mk_entry(
            raw_id,
            "sys.tool_result",
            Some(vec![tool_res(*c, 9)]),
            None,
            Vec::new(),
        ),
        GenOp::System(s, v, t) => mk_entry(
            raw_id,
            ENTRY_SYSTEM,
            Some(vec![sys_msg(*s, *v, *t)]),
            None,
            Vec::new(),
        ),
        GenOp::EditOmit(idx) => {
            let edits = prior_ids
                .get(idx.rem_euclid(prior_ids.len().max(1)))
                .copied()
                .map_or_default(|target| vec![ContextEdit::Omit { target }]);
            mk_entry(raw_id, "sys.edit", None, None, edits)
        }
        GenOp::EditReplace(idx, v) => {
            let edits = prior_ids
                .get(idx.rem_euclid(prior_ids.len().max(1)))
                .copied()
                .map_or_default(|target| {
                    vec![ContextEdit::Replace {
                        target,
                        messages: vec![ModelMessage::user_text(format!("rep{v}"))],
                    }]
                });
            mk_entry(raw_id, "sys.edit", None, None, edits)
        }
        GenOp::CompactHead(idx) => {
            let head = prior_ids
                .get(idx.rem_euclid(prior_ids.len().max(1)))
                .copied();
            mk_entry(
                raw_id,
                "sys.compaction",
                Some(vec![ModelMessage::user_text("summary")]),
                head,
                Vec::new(),
            )
        }
        GenOp::EmptyData => mk_entry(raw_id, "ext.note", None, None, Vec::new()),
    }
}

fn assert_cache_matches_oracle(cache: &ContextWindowCache, full_history: &[EntryRecord]) {
    let head_start = full_history.iter().rev().find_map(|entry| entry.head);
    let active: Vec<EntryRecord> = match head_start {
        Some(start) => full_history
            .iter()
            .filter(|entry| entry.id >= start)
            .cloned()
            .collect(),
        None => full_history.to_vec(),
    };
    let expected = derive_context(&active);
    let actual = cache.derived();

    assert_eq!(
        actual, &expected,
        "ContextWindowCache::advance diverged from stateless derive_context"
    );
    let actual_msgs = serde_json::to_vec(&actual.messages).expect("serialize actual messages");
    let expected_msgs =
        serde_json::to_vec(&expected.messages).expect("serialize expected messages");
    assert_eq!(
        actual_msgs, expected_msgs,
        "ContextWindowCache::advance messages bytes diverged from derive_context"
    );
    assert_eq!(
        cache.shown_sections(),
        replay_sections(&expected.messages).as_slice(),
        "ContextWindowCache::shown_sections diverged from replay_sections"
    );
    assert_eq!(
        cache.active_tools(),
        replay_active_tools(&expected.messages).as_slice(),
        "ContextWindowCache::active_tools diverged from replay_active_tools"
    );
}

#[test]
fn late_tool_result_after_intervening_assistant_matches_derive_context() {
    let e1 = mk_entry(
        1,
        "sys.user",
        Some(vec![ModelMessage::user_text("start")]),
        None,
        Vec::new(),
    );
    let e2 = mk_entry(
        2,
        "sys.assistant",
        Some(vec![asst_calls(&[1])]),
        None,
        Vec::new(),
    );
    let e3 = mk_entry(
        3,
        "sys.user",
        Some(vec![ModelMessage::user_text("intervene")]),
        None,
        Vec::new(),
    );
    let e4 = mk_entry(
        4,
        "sys.assistant",
        Some(vec![asst_text("done")]),
        None,
        Vec::new(),
    );
    let e5 = mk_entry(
        5,
        "sys.tool_result",
        Some(vec![tool_res(1, 1)]),
        None,
        Vec::new(),
    );

    let mut cache = ContextWindowCache::from_active_entries(vec![e1.clone()]);
    cache.advance(std::slice::from_ref(&e2));
    cache.advance(std::slice::from_ref(&e3));
    cache.advance(std::slice::from_ref(&e4));
    cache.advance(std::slice::from_ref(&e5));

    assert_cache_matches_oracle(&cache, &[e1, e2, e3, e4, e5]);
}

fn bind_matrix_case(id: &str) {
    assert_ne!(id, "", "matrix case ID must be non-empty");
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    #[test]
    fn incremental_context_cache_differential_adversarial_histories(
        ops in prop::collection::vec(gen_op_strategy(), 1..=28),
        split in 1usize..=8,
        batch_sizes in prop::collection::vec(1usize..=4, 1..=16),
    ) {
        bind_matrix_case("HARNESS-L3-CONTEXT-CACHE-ADVERSARIAL-PBT");
        let mut history = Vec::with_capacity(ops.len());
        let mut prior_ids = Vec::with_capacity(ops.len());
        let mut current_head: Option<EntryId> = None;
        for (idx, op) in ops.iter().enumerate() {
            let raw_id = u64::try_from(idx).expect("idx fits u64").saturating_add(1);
            let mut entry = materialize_op(raw_id, op, &prior_ids);
            if let Some(candidate_head) = entry.head {
                if current_head.is_some_and(|hs| candidate_head < hs) {
                    entry.head = current_head;
                } else {
                    current_head = Some(candidate_head);
                }
            }
            prior_ids.push(entry.id);
            history.push(entry);
        }

        let init_len = split.min(history.len());
        let mut cache = ContextWindowCache::from_active_entries(
            history.iter().take(init_len).cloned().collect(),
        );
        assert_cache_matches_oracle(
            &cache,
            &history.iter().take(init_len).cloned().collect::<Vec<_>>(),
        );

        let mut cursor = init_len;
        let mut b_idx = 0usize;
        while cursor < history.len() {
            let step = batch_sizes.get(b_idx).copied().unwrap_or(1);
            b_idx = b_idx.saturating_add(1);
            let end = cursor.saturating_add(step).min(history.len());
            let batch: Vec<EntryRecord> = history
                .iter()
                .skip(cursor)
                .take(end.saturating_sub(cursor))
                .cloned()
                .collect();
            cache.advance(&batch);
            cursor = end;
            let prefix: Vec<EntryRecord> = history.iter().take(cursor).cloned().collect();
            assert_cache_matches_oracle(&cache, &prefix);
        }
    }
}
