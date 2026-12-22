use insta::assert_json_snapshot;
use pcode_harness_domain::{
    ENTRY_ASSISTANT, ENTRY_COMPACTION, ENTRY_SYSTEM, ENTRY_TOOL_RESULT, ENTRY_USER,
    compute_system_prompt_diff, derive_context,
};
use pcode_harness_session::{ContextEdit, ConversationId, EntryId, EntryRecord};
use serde_json::json;
use std::collections::BTreeMap;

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
    Some(vec![
        make_entry(
            1,
            conv,
            ENTRY_USER,
            Some(vec![json!({ "role": "user", "content": "ancient" })]),
            None,
            Vec::new(),
        )?,
        make_entry(
            2,
            conv,
            ENTRY_USER,
            Some(vec![json!({ "role": "user", "content": "kept prompt" })]),
            None,
            Vec::new(),
        )?,
        make_entry(
            3,
            conv,
            ENTRY_COMPACTION,
            Some(vec![json!({ "role": "user", "content": "[summary]" })]),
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
                "stopReason": "aborted",
                "content": "partial aborted"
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
                "stopReason": "toolUse",
                "content": "",
                "toolCalls": [
                    { "id": "call-a", "name": "read", "arguments": { "path": "a.rs" } },
                    { "id": "call-b", "name": "grep", "arguments": { "q": "foo" } }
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
                "content": "hit",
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
                messages: vec![json!({ "role": "user", "content": "edited kept prompt" })],
            }],
        )?,
    ])
}

#[test]
fn derive_context_snapshot_covers_head_edits_baseline_hoist_and_tool_alignment() {
    let entries = build_context_snapshot_entries().expect("valid fixture entries");
    let derived = derive_context(&entries);
    assert_json_snapshot!(
        json!({
            "head": derived.head.map(EntryId::get),
            "messages": derived.messages,
        }),
        @r###"
    {
      "head": 3,
      "messages": [
        {
          "content": "baseline sys",
          "role": "system"
        },
        {
          "content": "[summary]",
          "role": "user"
        },
        {
          "content": "edited kept prompt",
          "role": "user"
        },
        {
          "content": "",
          "role": "assistant",
          "stopReason": "toolUse",
          "toolCalls": [
            {
              "arguments": {
                "path": "a.rs"
              },
              "id": "call-a",
              "name": "read"
            },
            {
              "arguments": {
                "q": "foo"
              },
              "id": "call-b",
              "name": "grep"
            }
          ]
        },
        {
          "content": "Tool execution interrupted or missing result",
          "isError": true,
          "role": "toolResult",
          "toolCallId": "call-a",
          "toolName": "read"
        },
        {
          "content": "hit",
          "isError": false,
          "role": "toolResult",
          "toolCallId": "call-b",
          "toolName": "grep"
        }
      ]
    }
    "###
    );
}

#[test]
fn system_prompt_diff_snapshot_tracks_section_and_tool_changes() {
    let empty_sections = BTreeMap::new();
    let empty_tools = BTreeMap::new();

    let mut sections_v1 = BTreeMap::new();
    sections_v1.insert("instructions".to_owned(), "Be concise.".to_owned());
    sections_v1.insert("workspace".to_owned(), "Repo: pcode".to_owned());

    let mut tools_v1 = BTreeMap::new();
    tools_v1.insert(
        "read".to_owned(),
        json!({ "description": "Read a file", "parameters": { "type": "object" } }),
    );
    tools_v1.insert(
        "write".to_owned(),
        json!({ "description": "Write a file", "parameters": { "type": "object" } }),
    );

    let initial =
        compute_system_prompt_diff(&empty_sections, &sections_v1, &empty_tools, &tools_v1);
    let unchanged = compute_system_prompt_diff(&sections_v1, &sections_v1, &tools_v1, &tools_v1);
    assert!(
        unchanged.is_empty(),
        "identical sections and tool declarations must produce an empty diff"
    );

    let mut sections_v2 = BTreeMap::new();
    sections_v2.insert("instructions".to_owned(), "Be concise.".to_owned());
    sections_v2.insert("workspace".to_owned(), "Repo: pcode (updated)".to_owned());

    let mut tools_v2 = BTreeMap::new();
    tools_v2.insert(
        "read".to_owned(),
        json!({ "description": "Read a file", "parameters": { "type": "object" } }),
    );

    let delta = compute_system_prompt_diff(&sections_v1, &sections_v2, &tools_v1, &tools_v2);

    assert_json_snapshot!(
        json!({
            "initial": initial,
            "delta": delta,
        }),
        @r###"
    {
      "delta": {
        "removedSections": [],
        "removedTools": [
          "write"
        ],
        "setSections": {
          "workspace": "Repo: pcode (updated)"
        },
        "setTools": {}
      },
      "initial": {
        "removedSections": [],
        "removedTools": [],
        "setSections": {
          "instructions": "Be concise.",
          "workspace": "Repo: pcode"
        },
        "setTools": {
          "read": {
            "description": "Read a file",
            "parameters": {
              "type": "object"
            }
          },
          "write": {
            "description": "Write a file",
            "parameters": {
              "type": "object"
            }
          }
        }
      }
    }
    "###
    );
}
