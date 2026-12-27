use pcode_durable_core::{ContextEdit, EntryId, EntryRecord};
use pcode_model::ModelToolDeclaration;
use std::sync::Arc;

use crate::compaction::estimate_message_tokens;
use crate::docs::ENTRY_SYSTEM;
use crate::messages::ModelMessage;
use crate::prompt::{replay_active_tools, replay_sections};

use super::{
    DerivedContext, EntryContribution, TaggedMessage, build_contributions_with_offset,
    derive_context, is_excluded_assistant, is_fast_appendable_message, reorder_tool_results,
};

fn compute_system_head_metadata(
    head: Option<EntryId>,
    entries: &[EntryRecord],
) -> (bool, Vec<EntryId>) {
    let Some(head_id) = head else {
        return (false, Vec::new());
    };
    let has_post_head = entries
        .iter()
        .any(|entry| entry.kind == ENTRY_SYSTEM && entry.id > head_id);
    if has_post_head {
        return (true, Vec::new());
    }
    let range_start = entries
        .iter()
        .find(|entry| entry.id == head_id)
        .and_then(|head_entry| head_entry.head);
    let pre_head = entries
        .iter()
        .filter(|entry| {
            entry.kind == ENTRY_SYSTEM
                && entry.id != head_id
                && range_start.is_none_or(|start| entry.id >= start)
        })
        .map(|entry| entry.id)
        .collect();
    (false, pre_head)
}

fn is_strictly_sorted_by_id(entries: &[EntryRecord]) -> bool {
    entries
        .windows(2)
        .all(|pair| matches!((pair.first(), pair.get(1)), (Some(a), Some(b)) if a.id < b.id))
}

fn compute_max_edit_target(entries: &[EntryRecord]) -> Option<EntryId> {
    let mut max_target: Option<EntryId> = None;
    for entry in entries {
        for edit in &entry.edits {
            let target = match edit {
                ContextEdit::Omit { target } | ContextEdit::Replace { target, .. } => *target,
                _ => continue,
            };
            max_target = Some(max_target.map_or(target, |cur| cur.max(target)));
        }
    }
    max_target
}

fn entry_starts_clean_assistant_turn(msgs: &[ModelMessage]) -> bool {
    for msg in msgs {
        match msg {
            ModelMessage::ToolResult(_) => return false,
            ModelMessage::Assistant(asst) if !asst.is_excluded_from_context() => return true,
            ModelMessage::System(_) | ModelMessage::User(_) | ModelMessage::Assistant(_) | _ => {}
        }
    }
    false
}

fn compute_tail_turn(
    entries: &[EntryRecord],
    derived: &DerivedContext,
    max_edit_target: Option<EntryId>,
    entries_sorted: bool,
) -> Option<(usize, usize, usize)> {
    if !entries_sorted {
        return None;
    }
    let head_pos = derived
        .head
        .and_then(|hid| entries.iter().position(|entry| entry.id == hid));
    let mut candidate: Option<usize> = None;
    for (idx, entry) in entries.iter().enumerate() {
        if head_pos.is_some_and(|hp| idx <= hp) {
            continue;
        }
        if entry.head.is_some()
            || entry.kind == ENTRY_SYSTEM
            || entry
                .model
                .as_ref()
                .is_some_and(|msgs| msgs.iter().any(ModelMessage::is_system))
            || max_edit_target.is_some_and(|target| entry.id <= target)
        {
            candidate = None;
            continue;
        }
        if let Some(ref msgs) = entry.model
            && entry_starts_clean_assistant_turn(msgs)
        {
            candidate = Some(idx);
        }
    }
    let turn_idx = candidate?;
    let target_id = entries.get(turn_idx)?.id;
    let (contrib_idx, contrib) = derived
        .contributions
        .iter()
        .enumerate()
        .find(|(_, item)| item.entry_id == target_id)?;
    Some((turn_idx, contrib.start, contrib_idx))
}

fn push_raw_entries(entries: &[EntryRecord], out: &mut Vec<TaggedMessage>) {
    for entry in entries {
        if let Some(ref msgs) = entry.model {
            for msg in msgs {
                if !is_excluded_assistant(msg) {
                    out.push(TaggedMessage {
                        entry_id: entry.id,
                        message: msg.clone(),
                    });
                }
            }
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ContextWindowCache {
    head_start: Option<EntryId>,
    tail_id: Option<EntryId>,
    entries_sorted: bool,
    max_edit_target: Option<EntryId>,
    has_system_after_head: bool,
    pre_head_system_entries: Vec<EntryId>,
    shown_sections: Arc<[(String, String)]>,
    active_tools: Arc<[ModelToolDeclaration]>,
    tail_turn_active_idx: Option<usize>,
    tail_turn_msg_start: usize,
    tail_turn_contrib_start: usize,
    active_entries: Vec<EntryRecord>,
    derived: Arc<DerivedContext>,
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
        let entries_sorted = is_strictly_sorted_by_id(&trimmed);
        let max_edit_target = compute_max_edit_target(&trimmed);
        let derived = derive_context(&trimmed);
        let (has_system_after_head, pre_head_system_entries) =
            compute_system_head_metadata(derived.head, &trimmed);
        let shown_sections: Arc<[(String, String)]> = Arc::from(replay_sections(&derived.messages));
        let active_tools: Arc<[ModelToolDeclaration]> =
            Arc::from(replay_active_tools(&derived.messages));
        let tail_turn = compute_tail_turn(&trimmed, &derived, max_edit_target, entries_sorted);
        let (tail_turn_active_idx, tail_turn_msg_start, tail_turn_contrib_start) = match tail_turn {
            Some((t_idx, msg_start, contrib_idx)) => (Some(t_idx), msg_start, contrib_idx),
            None => (None, 0, 0),
        };
        Self {
            head_start,
            tail_id,
            entries_sorted,
            max_edit_target,
            has_system_after_head,
            pre_head_system_entries,
            shown_sections,
            active_tools,
            tail_turn_active_idx,
            tail_turn_msg_start,
            tail_turn_contrib_start,
            active_entries: trimmed,
            derived: Arc::new(derived),
        }
    }

    #[must_use]
    pub const fn head_start(&self) -> Option<EntryId> {
        self.head_start
    }

    #[must_use]
    pub const fn active_start(&self) -> Option<EntryId> {
        self.head_start
    }

    #[must_use]
    pub const fn tail_id(&self) -> Option<EntryId> {
        self.tail_id
    }

    #[must_use]
    pub const fn latest_entry_id(&self) -> Option<EntryId> {
        self.tail_id
    }

    #[must_use]
    pub fn head_id(&self) -> Option<EntryId> {
        self.derived.head
    }

    #[must_use]
    pub const fn has_system_after_head(&self) -> bool {
        self.has_system_after_head
    }

    #[must_use]
    pub fn pre_head_system_entries(&self) -> &[EntryId] {
        &self.pre_head_system_entries
    }

    #[must_use]
    pub fn baseline_system_omits(&self) -> Option<&[EntryId]> {
        (self.derived.head.is_some() && !self.has_system_after_head)
            .then_some(self.pre_head_system_entries.as_slice())
    }

    #[must_use]
    pub fn shown_sections(&self) -> &[(String, String)] {
        &self.shown_sections
    }

    #[must_use]
    pub fn shown_sections_shared(&self) -> Arc<[(String, String)]> {
        Arc::clone(&self.shown_sections)
    }

    #[must_use]
    pub fn active_tools(&self) -> &[ModelToolDeclaration] {
        &self.active_tools
    }

    #[must_use]
    pub fn active_tools_shared(&self) -> Arc<[ModelToolDeclaration]> {
        Arc::clone(&self.active_tools)
    }

    #[must_use]
    pub fn active_entries(&self) -> &[EntryRecord] {
        &self.active_entries
    }

    #[must_use]
    pub fn derived(&self) -> &DerivedContext {
        self.derived.as_ref()
    }

    #[must_use]
    pub fn derived_shared(&self) -> Arc<DerivedContext> {
        Arc::clone(&self.derived)
    }

    #[must_use]
    pub fn get_entry(&self, entry_id: EntryId) -> Option<&EntryRecord> {
        if self.entries_sorted {
            return self
                .active_entries
                .binary_search_by_key(&entry_id, |entry| entry.id)
                .ok()
                .and_then(|idx| self.active_entries.get(idx));
        }
        self.active_entries
            .iter()
            .rev()
            .find(|entry| entry.id == entry_id)
    }

    #[must_use]
    pub fn derive_at(&self, cutoff: EntryId) -> Option<Arc<DerivedContext>> {
        if self.tail_id == Some(cutoff) {
            return Some(Arc::clone(&self.derived));
        }
        let head_ok = self.head_start.is_none_or(|hs| hs <= cutoff);
        let no_later_head = !self
            .active_entries
            .iter()
            .any(|entry| entry.id > cutoff && entry.head.is_some());
        if head_ok && no_later_head {
            let sliced: Vec<EntryRecord> = self
                .active_entries
                .iter()
                .filter(|entry| entry.id <= cutoff)
                .cloned()
                .collect();
            return Some(Arc::new(derive_context(&sliced)));
        }
        None
    }

    fn apply_fast_append(&mut self, appended: Vec<EntryRecord>) {
        let derived = Arc::make_mut(&mut self.derived);
        for entry in appended {
            let entry_idx = self.active_entries.len();
            if let Some(ref msgs) = entry.model {
                let start = derived.messages.len();
                for msg in msgs {
                    if !is_excluded_assistant(msg) {
                        derived.estimated_tokens = derived
                            .estimated_tokens
                            .saturating_add(estimate_message_tokens(msg));
                        derived.messages.push(msg.clone());
                    }
                }
                let end = derived.messages.len();
                if end > start {
                    let contrib_idx = derived.contributions.len();
                    derived.contributions.push(EntryContribution {
                        entry_id: entry.id,
                        start,
                        end,
                    });
                    if entry_starts_clean_assistant_turn(msgs) {
                        self.tail_turn_active_idx = Some(entry_idx);
                        self.tail_turn_msg_start = start;
                        self.tail_turn_contrib_start = contrib_idx;
                    }
                }
            }
            self.active_entries.push(entry);
        }
    }

    fn try_advance_trailing_turn(&mut self, appended: &[EntryRecord]) -> bool {
        let (msg_start, contrib_start, scan_start, tail_slice) =
            if let Some(turn_idx) = self.tail_turn_active_idx {
                let Some(slice) = self.active_entries.get(turn_idx..) else {
                    return false;
                };
                (
                    self.tail_turn_msg_start,
                    self.tail_turn_contrib_start,
                    turn_idx,
                    slice,
                )
            } else {
                let has_assistant = self
                    .derived
                    .messages
                    .iter()
                    .any(|msg| matches!(msg, ModelMessage::Assistant(_)));
                if has_assistant {
                    return false;
                }
                (
                    self.derived.messages.len(),
                    self.derived.contributions.len(),
                    self.active_entries.len(),
                    &[][..],
                )
            };

        let mut raw_tail = Vec::with_capacity(tail_slice.len().saturating_add(appended.len()));
        push_raw_entries(tail_slice, &mut raw_tail);
        push_raw_entries(appended, &mut raw_tail);
        let ordered_tail = reorder_tool_results(raw_tail);
        let tail_contribs = build_contributions_with_offset(&ordered_tail, msg_start);

        let derived = Arc::make_mut(&mut self.derived);
        let removed_tokens = derived.messages.get(msg_start..).map_or(0usize, |slice| {
            slice
                .iter()
                .map(estimate_message_tokens)
                .fold(0usize, usize::saturating_add)
        });
        let added_tokens = ordered_tail
            .iter()
            .map(|item| estimate_message_tokens(&item.message))
            .fold(0usize, usize::saturating_add);
        derived.estimated_tokens = derived
            .estimated_tokens
            .saturating_sub(removed_tokens)
            .saturating_add(added_tokens);
        derived.messages.truncate(msg_start);
        derived.contributions.truncate(contrib_start);
        derived.contributions.extend(tail_contribs);
        derived
            .messages
            .extend(ordered_tail.into_iter().map(|item| item.message));

        self.active_entries.extend_from_slice(appended);

        let mut new_turn_idx: Option<usize> = None;
        if let Some(slice) = self.active_entries.get(scan_start..) {
            for (rel_idx, entry) in slice.iter().enumerate() {
                if let Some(ref msgs) = entry.model
                    && entry_starts_clean_assistant_turn(msgs)
                {
                    new_turn_idx = Some(scan_start.saturating_add(rel_idx));
                }
            }
        }
        if let Some(turn_idx) = new_turn_idx
            && let Some(target_id) = self.active_entries.get(turn_idx).map(|entry| entry.id)
            && let Some((rel_c_idx, contrib)) = self
                .derived
                .contributions
                .get(contrib_start..)
                .and_then(|slice| {
                    slice
                        .iter()
                        .enumerate()
                        .find(|(_, item)| item.entry_id == target_id)
                })
        {
            self.tail_turn_active_idx = Some(turn_idx);
            self.tail_turn_msg_start = contrib.start;
            self.tail_turn_contrib_start = contrib_start.saturating_add(rel_c_idx);
        } else {
            self.tail_turn_active_idx = None;
            self.tail_turn_msg_start = 0;
            self.tail_turn_contrib_start = 0;
        }
        true
    }

    pub fn advance(&mut self, new_entries_asc: &[EntryRecord]) {
        if new_entries_asc.is_empty() {
            return;
        }
        let mut needs_full_recompute = false;
        let mut appended = Vec::with_capacity(new_entries_asc.len());
        let mut last_seen = self.tail_id;
        for entry in new_entries_asc {
            if last_seen.is_some_and(|tail| entry.id <= tail) {
                continue;
            }
            last_seen = Some(entry.id);
            if entry.head.is_some()
                || !entry.edits.is_empty()
                || entry.kind == ENTRY_SYSTEM
                || entry
                    .model
                    .as_ref()
                    .is_some_and(|msgs| msgs.iter().any(ModelMessage::is_system))
                || self
                    .max_edit_target
                    .is_some_and(|target| entry.id <= target)
            {
                needs_full_recompute = true;
            }
            appended.push(entry.clone());
        }
        if appended.is_empty() {
            return;
        }

        let incremental_eligible =
            !needs_full_recompute && self.entries_sorted && !self.active_entries.is_empty();
        let can_fast_append = incremental_eligible
            && appended.iter().all(|entry| {
                entry
                    .model
                    .as_ref()
                    .is_none_or(|msgs| msgs.iter().all(is_fast_appendable_message))
            })
            && self.derived.messages.last().is_none_or(
                |last| !matches!(last, ModelMessage::Assistant(asst) if asst.has_tool_calls()),
            );

        self.tail_id = appended.last().map(|entry| entry.id);
        if can_fast_append {
            self.apply_fast_append(appended);
            return;
        }

        if incremental_eligible && self.try_advance_trailing_turn(&appended) {
            return;
        }

        self.active_entries.extend(appended);
        if let Some(new_head_start) = self.active_entries.iter().rev().find_map(|e| e.head) {
            self.head_start = Some(new_head_start);
            self.active_entries
                .retain(|entry| entry.id >= new_head_start);
        }
        self.entries_sorted = is_strictly_sorted_by_id(&self.active_entries);
        self.max_edit_target = compute_max_edit_target(&self.active_entries);
        let next_derived = derive_context(&self.active_entries);
        let (has_system_after_head, pre_head_system_entries) =
            compute_system_head_metadata(next_derived.head, &self.active_entries);
        self.has_system_after_head = has_system_after_head;
        self.pre_head_system_entries = pre_head_system_entries;
        self.shown_sections = Arc::from(replay_sections(&next_derived.messages));
        self.active_tools = Arc::from(replay_active_tools(&next_derived.messages));
        let tail_turn = compute_tail_turn(
            &self.active_entries,
            &next_derived,
            self.max_edit_target,
            self.entries_sorted,
        );
        let (tail_turn_active_idx, tail_turn_msg_start, tail_turn_contrib_start) = match tail_turn {
            Some((t_idx, msg_start, contrib_idx)) => (Some(t_idx), msg_start, contrib_idx),
            None => (None, 0, 0),
        };
        self.tail_turn_active_idx = tail_turn_active_idx;
        self.tail_turn_msg_start = tail_turn_msg_start;
        self.tail_turn_contrib_start = tail_turn_contrib_start;
        self.derived = Arc::new(next_derived);
    }
}
