use pcode_delta::JsonValue;
use pcode_durable_core::{ContextEdit, EntryId, EntryRecord};
use std::collections::{BTreeMap, BTreeSet};

use crate::docs::ENTRY_SYSTEM;
use crate::messages::{MessageRole, ModelMessage, ParsedMessage};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EntryContribution {
    pub entry_id: EntryId,
    pub messages: Vec<JsonValue>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DerivedContext {
    pub head: Option<EntryId>,
    pub messages: Vec<JsonValue>,
    pub contributions: Vec<EntryContribution>,
}

#[derive(Debug, Clone)]
struct TaggedMessage {
    entry_id: EntryId,
    parsed: ParsedMessage,
    raw: JsonValue,
}

impl TaggedMessage {
    fn from_raw(entry_id: EntryId, raw: JsonValue) -> Self {
        let parsed = ParsedMessage::parse(&raw);
        Self {
            entry_id,
            parsed,
            raw,
        }
    }
}

fn synthesize_missing_tool_result(
    entry_id: EntryId,
    call_id: &str,
    call_name: &str,
) -> TaggedMessage {
    let raw = ModelMessage::tool_result_text(
        call_id,
        call_name,
        "Tool execution interrupted or missing result",
        true,
    )
    .to_json()
    .unwrap_or(JsonValue::Null);
    TaggedMessage::from_raw(entry_id, raw)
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
    let raw = match edits.get(&entry.id) {
        Some(ContextEdit::Omit { .. }) => return,
        Some(ContextEdit::Replace { messages, .. }) => messages.as_slice(),
        Some(_) | None => match entry.model {
            Some(ref messages) => messages.as_slice(),
            None => return,
        },
    };
    for msg in raw {
        let parsed = ParsedMessage::parse(msg);
        if !parsed.is_excluded_assistant() {
            out.push(TaggedMessage {
                entry_id: entry.id,
                parsed,
                raw: msg.clone(),
            });
        }
    }
}

fn reorder_tool_results(raw: Vec<TaggedMessage>) -> Vec<TaggedMessage> {
    let mut out = Vec::with_capacity(raw.len());
    let mut iter = raw.into_iter().peekable();
    while let Some(item) = iter.next() {
        match item.parsed {
            ParsedMessage::ToolResult { .. } => {}
            ParsedMessage::System | ParsedMessage::User | ParsedMessage::Other => {
                out.push(item);
            }
            ParsedMessage::Assistant {
                stop_reason,
                has_model,
                tool_calls,
            } => {
                let assistant_entry_id = item.entry_id;
                if tool_calls.is_empty() {
                    out.push(TaggedMessage {
                        entry_id: assistant_entry_id,
                        parsed: ParsedMessage::Assistant {
                            stop_reason,
                            has_model,
                            tool_calls,
                        },
                        raw: item.raw,
                    });
                    continue;
                }
                out.push(TaggedMessage {
                    entry_id: assistant_entry_id,
                    parsed: ParsedMessage::Assistant {
                        stop_reason,
                        has_model,
                        tool_calls: Vec::new(),
                    },
                    raw: item.raw,
                });

                let mut results_by_call: BTreeMap<String, TaggedMessage> = BTreeMap::new();
                let mut intervening: Vec<TaggedMessage> = Vec::new();
                while let Some(next_item) = iter.peek() {
                    if matches!(next_item.parsed, ParsedMessage::Assistant { .. }) {
                        break;
                    }
                    let Some(next_item) = iter.next() else {
                        break;
                    };
                    match &next_item.parsed {
                        ParsedMessage::ToolResult { call_id } => {
                            if let Some(cid) = call_id {
                                results_by_call.entry(cid.clone()).or_insert(next_item);
                            }
                        }
                        ParsedMessage::System
                        | ParsedMessage::User
                        | ParsedMessage::Other
                        | ParsedMessage::Assistant { .. } => {
                            intervening.push(next_item);
                        }
                    }
                }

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
        }
    }
    out
}

fn collect_system_replacement_targets(all_range: &[&EntryRecord]) -> BTreeSet<EntryId> {
    let mut targets = BTreeSet::new();
    for other in all_range {
        for edit in &other.edits {
            if let ContextEdit::Replace { target, messages } = edit
                && messages
                    .iter()
                    .any(|m| ParsedMessage::parse_role(m) == MessageRole::System)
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
        || entry.model.as_ref().is_some_and(|msgs| {
            msgs.iter()
                .any(|m| ParsedMessage::parse_role(m) == MessageRole::System)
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
    while start > 0 {
        let prev_idx = start.saturating_sub(1);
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
            .position(|item| item.entry_id == base_id && item.parsed.role() == MessageRole::System),
        None => messages
            .iter()
            .position(|item| item.parsed.role() == MessageRole::System)
            .filter(|&idx| {
                messages.get(..idx).is_some_and(|prefix| {
                    prefix.iter().all(|m| m.parsed.role() == MessageRole::User)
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

fn build_contributions(messages: &[TaggedMessage]) -> Vec<EntryContribution> {
    let mut grouped: Vec<EntryContribution> = Vec::new();
    for item in messages {
        if let Some(last) = grouped.last_mut()
            && last.entry_id == item.entry_id
        {
            last.messages.push(item.raw.clone());
        } else {
            grouped.push(EntryContribution {
                entry_id: item.entry_id,
                messages: vec![item.raw.clone()],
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

    let contributions = build_contributions(&ordered);
    let messages = ordered.into_iter().map(|item| item.raw).collect();
    DerivedContext {
        head: head_entry.map(|h| h.id),
        messages,
        contributions,
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ContextWindowCache {
    head_start: Option<EntryId>,
    tail_id: Option<EntryId>,
    active_entries: Vec<EntryRecord>,
    derived: DerivedContext,
}

impl ContextWindowCache {
    #[must_use]
    pub fn from_active_entries(entries_asc: Vec<EntryRecord>) -> Self {
        let head_start = entries_asc.iter().rev().find_map(|entry| entry.head);
        let trimmed: Vec<EntryRecord> = match head_start {
            Some(start) => entries_asc
                .into_iter()
                .filter(|entry| entry.id >= start)
                .collect(),
            None => entries_asc,
        };
        let tail_id = trimmed.last().map(|entry| entry.id);
        let derived = derive_context(&trimmed);
        Self {
            head_start,
            tail_id,
            active_entries: trimmed,
            derived,
        }
    }

    #[must_use]
    pub const fn head_start(&self) -> Option<EntryId> {
        self.head_start
    }

    #[must_use]
    pub const fn tail_id(&self) -> Option<EntryId> {
        self.tail_id
    }

    #[must_use]
    pub fn active_entries(&self) -> &[EntryRecord] {
        &self.active_entries
    }

    #[must_use]
    pub const fn derived(&self) -> &DerivedContext {
        &self.derived
    }

    pub fn advance(&mut self, new_entries_asc: &[EntryRecord]) {
        if new_entries_asc.is_empty() {
            return;
        }
        let mut needs_full_recompute = false;
        let mut appended = Vec::with_capacity(new_entries_asc.len());
        for entry in new_entries_asc {
            if self.tail_id.is_some_and(|tail| entry.id <= tail) {
                continue;
            }
            if entry.head.is_some() || !entry.edits.is_empty() || entry.kind == ENTRY_SYSTEM {
                needs_full_recompute = true;
            }
            appended.push(entry.clone());
        }
        if appended.is_empty() {
            return;
        }

        let can_fast_append =
            !needs_full_recompute
                && !self.active_entries.is_empty()
                && appended.iter().all(|entry| {
                    entry.model.as_ref().is_none_or(|msgs| {
                        msgs.iter().all(|m| {
                            matches!(
                                ParsedMessage::parse_role(m),
                                MessageRole::User | MessageRole::Other
                            ) || matches!(
                                ParsedMessage::parse(m),
                                ParsedMessage::Assistant {
                                    has_model: true,
                                    stop_reason: Some(reason),
                                    ref tool_calls,
                                } if !reason.is_excluded_from_context() && tool_calls.is_empty()
                            )
                        })
                    })
                })
                && self.derived.messages.last().is_none_or(|last| {
                    match ParsedMessage::parse(last) {
                        ParsedMessage::Assistant { tool_calls, .. } => tool_calls.is_empty(),
                        ParsedMessage::System
                        | ParsedMessage::User
                        | ParsedMessage::ToolResult { .. }
                        | ParsedMessage::Other => true,
                    }
                });

        self.tail_id = appended.last().map(|entry| entry.id);
        if can_fast_append {
            for entry in appended {
                if let Some(ref msgs) = entry.model {
                    let mut contrib_msgs = Vec::with_capacity(msgs.len());
                    for msg in msgs {
                        let parsed = ParsedMessage::parse(msg);
                        if !parsed.is_excluded_assistant() {
                            self.derived.messages.push(msg.clone());
                            contrib_msgs.push(msg.clone());
                        }
                    }
                    if !contrib_msgs.is_empty() {
                        self.derived.contributions.push(EntryContribution {
                            entry_id: entry.id,
                            messages: contrib_msgs,
                        });
                    }
                }
                self.active_entries.push(entry);
            }
            return;
        }

        self.active_entries.extend(appended);
        if let Some(new_head_start) = self.active_entries.iter().rev().find_map(|e| e.head) {
            self.head_start = Some(new_head_start);
            self.active_entries
                .retain(|entry| entry.id >= new_head_start);
        }
        self.derived = derive_context(&self.active_entries);
    }
}
