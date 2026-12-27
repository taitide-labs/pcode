mod cache;

use pcode_durable_core::{ContextEdit, EntryId, EntryRecord};
use std::collections::{BTreeMap, BTreeSet};

use crate::compaction::estimate_message_tokens;
use crate::docs::ENTRY_SYSTEM;
use crate::messages::{MessageRole, ModelMessage, ToolCallRef};

pub use cache::ContextWindowCache;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EntryContribution {
    pub entry_id: EntryId,
    pub start: usize,
    pub end: usize,
}

impl EntryContribution {
    #[must_use]
    pub const fn len(&self) -> usize {
        self.end.saturating_sub(self.start)
    }

    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.end <= self.start
    }

    #[must_use]
    pub fn slice<'a>(&self, messages: &'a [ModelMessage]) -> &'a [ModelMessage] {
        messages.get(self.start..self.end).unwrap_or(&[])
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DerivedContext {
    pub head: Option<EntryId>,
    pub messages: Vec<ModelMessage>,
    pub contributions: Vec<EntryContribution>,
    pub estimated_tokens: usize,
}

#[derive(Debug, Clone)]
pub(super) struct TaggedMessage {
    pub(super) entry_id: EntryId,
    pub(super) message: ModelMessage,
}

pub(super) fn is_excluded_assistant(message: &ModelMessage) -> bool {
    matches!(
        message,
        ModelMessage::Assistant(assistant) if assistant.is_excluded_from_context()
    )
}

pub(super) fn is_fast_appendable_message(message: &ModelMessage) -> bool {
    matches!(message, ModelMessage::User(_))
        || matches!(
            message,
            ModelMessage::Assistant(assistant)
                if !assistant.is_excluded_from_context() && !assistant.has_tool_calls()
        )
}

fn synthesize_missing_tool_result(
    entry_id: EntryId,
    call_id: &str,
    call_name: &str,
) -> TaggedMessage {
    TaggedMessage {
        entry_id,
        message: ModelMessage::tool_result_text(
            call_id,
            call_name,
            "Tool execution interrupted or missing result",
            true,
        ),
    }
}

fn collect_edits<'a>(range: &[&'a EntryRecord]) -> BTreeMap<EntryId, &'a ContextEdit> {
    let mut map = BTreeMap::new();
    for entry in range {
        for edit in &entry.edits {
            let target = match edit {
                ContextEdit::Omit { target } | ContextEdit::Replace { target, .. } => *target,
                _ => continue,
            };
            map.insert(target, edit);
        }
    }
    map
}

fn push_entry_effective_messages(
    entry: &EntryRecord,
    edits: &BTreeMap<EntryId, &ContextEdit>,
    out: &mut Vec<TaggedMessage>,
) {
    let effective = match edits.get(&entry.id) {
        Some(ContextEdit::Omit { .. }) => return,
        Some(ContextEdit::Replace { messages, .. }) => messages.as_slice(),
        Some(_) | None => match entry.model {
            Some(ref messages) => messages.as_slice(),
            None => return,
        },
    };
    for msg in effective {
        if !is_excluded_assistant(msg) {
            out.push(TaggedMessage {
                entry_id: entry.id,
                message: msg.clone(),
            });
        }
    }
}

fn collect_tool_results_until_next_assistant(
    iter: &mut std::iter::Peekable<std::vec::IntoIter<TaggedMessage>>,
) -> (BTreeMap<String, TaggedMessage>, Vec<TaggedMessage>) {
    let mut results_by_call: BTreeMap<String, TaggedMessage> = BTreeMap::new();
    let mut intervening: Vec<TaggedMessage> = Vec::new();
    while let Some(next_item) = iter.peek() {
        if matches!(next_item.message, ModelMessage::Assistant(_)) {
            break;
        }
        let Some(next_item) = iter.next() else {
            break;
        };
        if let ModelMessage::ToolResult(result) = &next_item.message {
            results_by_call
                .entry(result.tool_call_id.clone())
                .or_insert(next_item);
        } else {
            intervening.push(next_item);
        }
    }
    (results_by_call, intervening)
}

pub(super) fn reorder_tool_results(raw: Vec<TaggedMessage>) -> Vec<TaggedMessage> {
    let mut out = Vec::with_capacity(raw.len());
    let mut iter = raw.into_iter().peekable();
    while let Some(item) = iter.next() {
        match &item.message {
            ModelMessage::ToolResult(_) => {}
            ModelMessage::Assistant(assistant) => {
                let assistant_entry_id = item.entry_id;
                let tool_calls: Vec<ToolCallRef> = assistant
                    .tool_calls()
                    .map(|call| ToolCallRef {
                        id: call.id.clone(),
                        name: call.name.clone(),
                    })
                    .collect();
                out.push(item);
                if tool_calls.is_empty() {
                    continue;
                }
                let (mut results_by_call, intervening) =
                    collect_tool_results_until_next_assistant(&mut iter);
                for call in tool_calls {
                    match results_by_call.remove(&call.id) {
                        Some(matched) => out.push(matched),
                        None => out.push(synthesize_missing_tool_result(
                            assistant_entry_id,
                            &call.id,
                            &call.name,
                        )),
                    }
                }
                out.extend(intervening);
            }
            ModelMessage::System(_) | ModelMessage::User(_) | _ => {
                out.push(item);
            }
        }
    }
    out
}

fn collect_system_replacement_targets(all_range: &[&EntryRecord]) -> BTreeSet<EntryId> {
    let mut targets = BTreeSet::new();
    for other in all_range {
        for edit in &other.edits {
            if let ContextEdit::Replace { target, messages } = edit
                && messages.iter().any(ModelMessage::is_system)
            {
                targets.insert(*target);
            }
        }
    }
    targets
}

fn entry_ever_carried_system(
    entry: &EntryRecord,
    system_replacement_targets: &BTreeSet<EntryId>,
) -> bool {
    system_replacement_targets.contains(&entry.id)
        || entry
            .model
            .as_ref()
            .is_some_and(|msgs| msgs.iter().any(ModelMessage::is_system))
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
            .filter(|e| e.id != head.id && e.kind == ENTRY_SYSTEM)
            .find(|e| !edits.contains_key(&e.id))
            .map(|e| e.id);
    }
    let system_replacement_targets = collect_system_replacement_targets(all_range);
    for entry in selected {
        if entry.kind == ENTRY_SYSTEM {
            return (!edits.contains_key(&entry.id)).then_some(entry.id);
        }
        if entry_ever_carried_system(entry, &system_replacement_targets) {
            return None;
        }
    }
    None
}

fn contribution_bounds(
    messages: &[TaggedMessage],
    idx: usize,
    entry_id: EntryId,
) -> (usize, usize) {
    let mut start = idx;
    while let Some(prev_idx) = start.checked_sub(1) {
        if messages
            .get(prev_idx)
            .is_some_and(|m| m.entry_id == entry_id)
        {
            start = prev_idx;
        } else {
            break;
        }
    }
    let mut end = idx.saturating_add(1);
    while messages.get(end).is_some_and(|m| m.entry_id == entry_id) {
        end = end.saturating_add(1);
    }
    (start, end)
}

fn hoist_baseline_system(messages: &mut [TaggedMessage], baseline_entry: Option<EntryId>) {
    let target_idx = match baseline_entry {
        Some(base_id) => messages
            .iter()
            .position(|item| item.entry_id == base_id && item.message.is_system()),
        None => messages
            .iter()
            .position(|item| item.message.is_system())
            .filter(|&idx| {
                messages.get(..idx).is_some_and(|prefix| {
                    prefix.iter().all(|m| m.message.role() == MessageRole::User)
                })
            }),
    };

    let Some(idx) = target_idx else {
        return;
    };
    let Some(entry_id) = messages.get(idx).map(|m| m.entry_id) else {
        return;
    };
    let (start, end) = contribution_bounds(messages, idx, entry_id);
    if start == 0 {
        return;
    }
    let group_len = end.saturating_sub(start);
    if let Some(prefix) = messages.get_mut(..end) {
        prefix.rotate_right(group_len);
    }
}

pub(super) fn build_contributions_with_offset(
    messages: &[TaggedMessage],
    offset: usize,
) -> Vec<EntryContribution> {
    let mut grouped: Vec<EntryContribution> = Vec::new();
    for (idx, item) in messages.iter().enumerate() {
        let pos = offset.saturating_add(idx);
        if let Some(last) = grouped.last_mut()
            && last.entry_id == item.entry_id
        {
            last.end = pos.saturating_add(1);
        } else {
            grouped.push(EntryContribution {
                entry_id: item.entry_id,
                start: pos,
                end: pos.saturating_add(1),
            });
        }
    }
    grouped
}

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
    match head_entry {
        Some(head) => {
            selected.push(head);
            for entry in &range {
                if entry.id != head.id && entry.head.is_none() {
                    selected.push(entry);
                }
            }
        }
        None => selected.extend(range.iter().copied()),
    }

    let baseline_entry = find_baseline_system_entry(&selected, &range, head_entry, &edits);

    let mut raw_messages = Vec::with_capacity(selected.len());
    for entry in &selected {
        push_entry_effective_messages(entry, &edits, &mut raw_messages);
    }

    let mut ordered = reorder_tool_results(raw_messages);
    hoist_baseline_system(&mut ordered, baseline_entry);

    let contributions = build_contributions_with_offset(&ordered, 0);
    let messages: Vec<ModelMessage> = ordered.into_iter().map(|item| item.message).collect();
    let estimated_tokens = messages
        .iter()
        .map(estimate_message_tokens)
        .fold(0usize, usize::saturating_add);
    DerivedContext {
        head: head_entry.map(|h| h.id),
        messages,
        contributions,
        estimated_tokens,
    }
}
