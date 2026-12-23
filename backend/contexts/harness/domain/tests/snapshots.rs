use insta::assert_json_snapshot;
use pcode_durable_core::{ContextEdit, ConversationId, EntryId, EntryRecord};
use pcode_harness_domain::{
    ENTRY_ASSISTANT, ENTRY_COMPACTION, ENTRY_SYSTEM, ENTRY_TOOL_RESULT, ENTRY_USER,
    ModelToolDeclaration, compute_system_prompt_diff, derive_context,
};
use serde_json::json;

fn make_entry(
    id: u64,
    conv: ConversationId,
    kind: &str,
    model: Option<Vec<serde_json::Value>>,
    head: Option<u64>,
    edits: Vec<ContextEdit>,
) -> Option<EntryRecord> {
    Some(EntryRecord {
        id: EntryId::new(id)?,
        conversation_id: conv,
        kind: kind.to_owned(),
        model,
        data: None,
        head: match head {
            Some(h) => Some(EntryId::new(h)?),
            None => None,
        },
        edits,
        by_task_id: None,
    })
}

fn build_context_snapshot_entries() -> Option<Vec<EntryRecord>> {
    let conv = ConversationId::new(1)?;
    let target_kept = EntryId::new(2)?;
    let user_msg =
        |text: &str| json!({ "role": "user", "content": [{ "type": "text", "text": text }] });
    Some(vec![
        make_entry(
            1,
            conv,
            ENTRY_USER,
            Some(vec![user_msg("ancient")]),
            None,
            Vec::new(),
        )?,
        make_entry(
            2,
            conv,
            ENTRY_USER,
            Some(vec![user_msg("kept prompt")]),
            None,
            Vec::new(),
        )?,
        make_entry(
            3,
            conv,
            ENTRY_COMPACTION,
            Some(vec![user_msg("[summary]")]),
            Some(2),
            Vec::new(),
        )?,
        make_entry(
            4,
            conv,
            ENTRY_SYSTEM,
            Some(vec![json!({ "role": "system", "content": "baseline sys" })]),
            None,
            Vec::new(),
        )?,
        make_entry(
            5,
            conv,
            ENTRY_ASSISTANT,
            Some(vec![json!({
                "role": "assistant",
                "model": "test-model",
                "stopReason": "aborted",
                "content": [{ "type": "text", "text": "partial aborted" }]
            })]),
            None,
            Vec::new(),
        )?,
        make_entry(
            6,
            conv,
            ENTRY_ASSISTANT,
            Some(vec![json!({
                "role": "assistant",
                "model": "test-model",
                "stopReason": "toolUse",
                "content": [
                    { "type": "toolCall", "id": "call-a", "name": "read", "arguments": { "path": "a.rs" } },
                    { "type": "toolCall", "id": "call-b", "name": "grep", "arguments": { "q": "foo" } }
                ]
            })]),
            None,
            Vec::new(),
        )?,
        make_entry(
            7,
            conv,
            ENTRY_TOOL_RESULT,
            Some(vec![json!({
                "role": "toolResult",
                "toolCallId": "call-b",
                "toolName": "grep",
                "content": [{ "type": "text", "text": "hit" }],
                "isError": false
            })]),
            None,
            Vec::new(),
        )?,
        make_entry(
            8,
            conv,
            "ext.edit",
            None,
            None,
            vec![ContextEdit::Replace {
                target: target_kept,
                messages: vec![user_msg("edited kept prompt")],
            }],
        )?,
    ])
}

#[test]
fn derive_context_snapshot_covers_head_edits_baseline_hoist_and_tool_alignment() {
    let entries = build_context_snapshot_entries().expect("valid fixture entries");
    let derived = derive_context(&entries);
    assert_json_snapshot!(
        "derive_context_head_edits_baseline_hoist_tool_alignment",
        json!({
            "head": derived.head.map(EntryId::get),
            "messages": derived.messages,
        })
    );
}

#[test]
fn system_prompt_diff_snapshot_covers_initial_addition_update_and_removal() {
    let empty_sections = Vec::new();
    let empty_tools = Vec::new();

    let sections_v1 = vec![
        ("instructions".to_owned(), "Be concise.".to_owned()),
        ("workspace".to_owned(), "Repo: pcode".to_owned()),
    ];

    let tools_v1 = vec![
        ModelToolDeclaration {
            name: "read".to_owned(),
            description: "Read a file".to_owned(),
            parameters_schema: json!({ "type": "object" }),
        },
        ModelToolDeclaration {
            name: "write".to_owned(),
            description: "Write a file".to_owned(),
            parameters_schema: json!({ "type": "object" }),
        },
    ];

    let initial =
        compute_system_prompt_diff(&empty_sections, &sections_v1, &empty_tools, &tools_v1);
    let unchanged = compute_system_prompt_diff(&sections_v1, &sections_v1, &tools_v1, &tools_v1);
    assert!(
        unchanged.is_empty(),
        "identical sections and tool declarations must produce an empty diff"
    );

    let sections_v2 = vec![
        ("instructions".to_owned(), "Be concise.".to_owned()),
        ("workspace".to_owned(), "Repo: pcode (updated)".to_owned()),
    ];

    let tools_v2 = vec![ModelToolDeclaration {
        name: "read".to_owned(),
        description: "Read a file".to_owned(),
        parameters_schema: json!({ "type": "object" }),
    }];

    let delta = compute_system_prompt_diff(&sections_v1, &sections_v2, &tools_v1, &tools_v2);

    assert_json_snapshot!(
        "system_prompt_diff_lifecycle",
        json!({
            "initial": initial,
            "delta": delta,
        })
    );
}
