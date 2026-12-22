//! Pure model-context derivation implementing the 10 deterministic rules of.

use pcode_delta::JsonValue;
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};

use crate::{ContextEdit, ConversationId, ConversationRecord, EntryId, EntryRecord};

/// One active entry's contributed model messages after applying edits and filtering.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EntryContribution {
    /// Source entry identifier.
    pub entry_id: EntryId,
    /// Effective model messages contributed by this entry.
    pub messages: Vec<JsonValue>,
}

/// Materialized active model context derived from a conversation's visible transcript.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DerivedContext {
    /// Newest active `head` marker entry, if any.
    pub head: Option<EntryId>,
    /// Final ordered messages ready for model consumption.
    pub messages: Vec<JsonValue>,
    /// Per-entry effective contributions in committed order.
    pub contributions: Vec<EntryContribution>,
}

#[derive(Debug, Clone)]
struct TaggedMessage {
    entry_id: EntryId,
    message: JsonValue,
}

/// Resolves visible entries in ascending ID order across fork chains (`child` capped by each `parent.at`).
#[must_use]
pub fn visible_entries(
    conversation_id: ConversationId,
    conversations: &[ConversationRecord],
    entries: &[EntryRecord],
) -> Vec<EntryRecord> {
    let conv_map: BTreeMap<ConversationId, &ConversationRecord> =
        conversations.iter().map(|c| (c.id, c)).collect();

    let mut chain: BTreeMap<ConversationId, Option<EntryId>> = BTreeMap::new();
    let mut visited = BTreeSet::new();
    let mut current_id = conversation_id;
    let mut current_cap: Option<EntryId> = None;

    while visited.insert(current_id) {
        chain.insert(current_id, current_cap);
        let Some(conv) = conv_map.get(&current_id) else {
            break;
        };
        let Some(ref parent) = conv.parent else {
            break;
        };
        current_cap = Some(match current_cap {
            Some(existing) => existing.min(parent.at),
            None => parent.at,
        });
        current_id = parent.conversation_id;
    }

    let mut out: Vec<EntryRecord> = entries
        .iter()
        .filter(|entry| {
            chain
                .get(&entry.conversation_id)
                .is_some_and(|cap| cap.is_none_or(|max_id| entry.id <= max_id))
        })
        .cloned()
        .collect();
    out.sort_by_key(|entry| entry.id);
    out.dedup_by_key(|entry| entry.id);
    out
}

fn msg_role(msg: &JsonValue) -> Option<&str> {
    msg.get("role").and_then(JsonValue::as_str)
}

fn is_excluded_assistant(msg: &JsonValue) -> bool {
    if msg_role(msg) != Some("assistant") {
        return false;
    }
    matches!(
        msg.get("stopReason").and_then(JsonValue::as_str),
        Some("aborted" | "error" | "deferred")
    )
}

fn extract_tool_calls(msg: &JsonValue) -> Vec<(String, String)> {
    let Some(calls) = msg.get("toolCalls").and_then(JsonValue::as_array) else {
        return Vec::new();
    };
    calls
        .iter()
        .filter_map(|call| {
            let id = call.get("id").and_then(JsonValue::as_str)?;
            let name = call
                .get("name")
                .and_then(JsonValue::as_str)
                .unwrap_or("unknown");
            Some((id.to_owned(), name.to_owned()))
        })
        .collect()
}

fn synthesize_missing_tool_result(call_id: &str, call_name: &str) -> JsonValue {
    json!({
        "role": "toolResult",
        "toolCallId": call_id,
        "toolName": call_name,
        "content": "Tool execution interrupted or missing result",
        "isError": true,
    })
}

fn collect_edits<'a>(range: &[&'a EntryRecord]) -> BTreeMap<EntryId, &'a ContextEdit> {
    let mut map = BTreeMap::new();
    for entry in range {
        for edit in &entry.edits {
            let target = match edit {
                ContextEdit::Omit { target } | ContextEdit::Replace { target, .. } => *target,
            };
            map.insert(target, edit);
        }
    }
    map
}

fn entry_effective_messages(
    entry: &EntryRecord,
    edits: &BTreeMap<EntryId, &ContextEdit>,
) -> Vec<JsonValue> {
    let raw = match edits.get(&entry.id) {
        Some(ContextEdit::Omit { .. }) => return Vec::new(),
        Some(ContextEdit::Replace { messages, .. }) => messages.as_slice(),
        None => match entry.model {
            Some(ref messages) => messages.as_slice(),
            None => return Vec::new(),
        },
    };
    raw.iter()
        .filter(|msg| !is_excluded_assistant(msg))
        .cloned()
        .collect()
}

fn reorder_tool_results(raw: &[TaggedMessage]) -> Vec<TaggedMessage> {
    let mut out = Vec::with_capacity(raw.len());
    let mut idx = 0usize;
    while let Some(item) = raw.get(idx) {
        let role = msg_role(&item.message);
        if role == Some("toolResult") {
            idx = idx.saturating_add(1);
            continue;
        }
        if role != Some("assistant") {
            out.push(item.clone());
            idx = idx.saturating_add(1);
            continue;
        }

        let calls = extract_tool_calls(&item.message);
        let assistant_entry_id = item.entry_id;
        out.push(item.clone());
        idx = idx.saturating_add(1);

        if calls.is_empty() {
            continue;
        }

        let mut results_by_call: BTreeMap<String, TaggedMessage> = BTreeMap::new();
        let mut intervening: Vec<TaggedMessage> = Vec::new();
        while let Some(next_item) = raw.get(idx) {
            if msg_role(&next_item.message) == Some("assistant") {
                break;
            }
            if msg_role(&next_item.message) == Some("toolResult") {
                if let Some(call_id) = next_item
                    .message
                    .get("toolCallId")
                    .and_then(JsonValue::as_str)
                {
                    results_by_call.insert(call_id.to_owned(), next_item.clone());
                }
            } else {
                intervening.push(next_item.clone());
            }
            idx = idx.saturating_add(1);
        }

        for (call_id, call_name) in calls {
            if let Some(matched) = results_by_call.remove(&call_id) {
                out.push(matched);
            } else {
                out.push(TaggedMessage {
                    entry_id: assistant_entry_id,
                    message: synthesize_missing_tool_result(&call_id, &call_name),
                });
            }
        }
        out.extend(intervening);
    }
    out
}

fn entry_ever_carried_system(entry: &EntryRecord, all_range: &[&EntryRecord]) -> bool {
    if entry
        .model
        .as_ref()
        .is_some_and(|msgs| msgs.iter().any(|m| msg_role(m) == Some("system")))
    {
        return true;
    }
    all_range.iter().any(|other| {
        other.edits.iter().any(|edit| match edit {
            ContextEdit::Replace { target, messages } if *target == entry.id => {
                messages.iter().any(|m| msg_role(m) == Some("system"))
            }
            ContextEdit::Omit { .. } | ContextEdit::Replace { .. } => false,
        })
    })
}

fn find_baseline_system_entry(
    selected: &[&EntryRecord],
    all_range: &[&EntryRecord],
    head_entry: Option<&EntryRecord>,
    edits: &BTreeMap<EntryId, &ContextEdit>,
) -> Option<EntryId> {
    if let Some(head) = head_entry {
        return selected
            .iter()
            .filter(|e| e.id != head.id && e.kind == "pcode.system")
            .find(|e| !edits.contains_key(&e.id))
            .map(|e| e.id);
    }
    for entry in selected {
        if entry.kind == "pcode.system" {
            if edits.contains_key(&entry.id) {
                return None;
            }
            return Some(entry.id);
        }
        if entry_ever_carried_system(entry, all_range) {
            return None;
        }
    }
    None
}

fn hoist_baseline_system(messages: &mut Vec<TaggedMessage>, baseline_entry: Option<EntryId>) {
    let target_idx = if let Some(base_id) = baseline_entry {
        messages
            .iter()
            .position(|item| item.entry_id == base_id && msg_role(&item.message) == Some("system"))
    } else {
        let first_sys = messages
            .iter()
            .position(|item| msg_role(&item.message) == Some("system"));
        match first_sys {
            Some(idx)
                if messages.get(..idx).is_some_and(|prefix| {
                    prefix.iter().all(|m| msg_role(&m.message) == Some("user"))
                }) =>
            {
                Some(idx)
            }
            Some(_) | None => None,
        }
    };

    if let Some(idx) = target_idx
        && idx > 0
    {
        let sys_msg = messages.remove(idx);
        messages.insert(0, sys_msg);
    }
}

fn build_contributions(messages: &[TaggedMessage]) -> Vec<EntryContribution> {
    let mut grouped: Vec<EntryContribution> = Vec::new();
    for item in messages {
        if let Some(last) = grouped.last_mut()
            && last.entry_id == item.entry_id
        {
            last.messages.push(item.message.clone());
        } else {
            grouped.push(EntryContribution {
                entry_id: item.entry_id,
                messages: vec![item.message.clone()],
            });
        }
    }
    grouped
}

/// Derives model context from visible entries (ordered ascending by `EntryId`).
#[must_use]
pub fn derive_context(visible_asc: &[EntryRecord]) -> DerivedContext {
    let head_entry = visible_asc.iter().rev().find(|e| e.head.is_some());
    let from_id = head_entry.and_then(|h| h.head);

    let range: Vec<&EntryRecord> = visible_asc
        .iter()
        .filter(|e| from_id.is_none_or(|from| e.id >= from))
        .collect();
    let edits = collect_edits(&range);

    let mut selected: Vec<&EntryRecord> = Vec::with_capacity(range.len());
    if let Some(head) = head_entry {
        selected.push(head);
        for entry in &range {
            if entry.id != head.id && entry.head.is_none() {
                selected.push(entry);
            }
        }
    } else {
        selected.extend(range.iter().copied());
    }

    let baseline_entry = find_baseline_system_entry(&selected, &range, head_entry, &edits);

    let mut raw_messages = Vec::new();
    for entry in &selected {
        for message in entry_effective_messages(entry, &edits) {
            raw_messages.push(TaggedMessage {
                entry_id: entry.id,
                message,
            });
        }
    }

    let mut ordered = reorder_tool_results(&raw_messages);
    hoist_baseline_system(&mut ordered, baseline_entry);

    let contributions = build_contributions(&ordered);
    let messages = ordered.into_iter().map(|item| item.message).collect();
    DerivedContext {
        head: head_entry.map(|h| h.id),
        messages,
        contributions,
    }
}
