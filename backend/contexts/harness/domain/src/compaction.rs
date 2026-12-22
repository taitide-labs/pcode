use pcode_delta::JsonValue;
use pcode_durable_core::EntryId;

use crate::context::{DerivedContext, EntryContribution};
use crate::messages::{MessageRole, ParsedMessage};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactionSelection {
    pub tail: EntryId,
    pub first_kept: EntryId,
    pub messages_to_summarize: Vec<JsonValue>,
}

struct ByteCounter(usize);

impl std::io::Write for ByteCounter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0 = self.0.saturating_add(buf.len());
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[must_use]
pub fn estimate_message_tokens(message: &JsonValue) -> usize {
    let mut counter = ByteCounter(0);
    let _written = serde_json::to_writer(&mut counter, message);
    (counter.0 / 4).max(1)
}

#[must_use]
pub fn estimate_context_tokens(context: &DerivedContext) -> usize {
    context
        .messages
        .iter()
        .map(estimate_message_tokens)
        .fold(0usize, usize::saturating_add)
}

#[must_use]
pub fn should_trigger_threshold_compaction(
    context: &DerivedContext,
    keep_recent_tokens: usize,
    threshold_tokens: Option<usize>,
) -> bool {
    let Some(threshold) = threshold_tokens else {
        return false;
    };
    estimate_context_tokens(context) >= threshold
        && select_compaction_range(context, keep_recent_tokens).is_some()
}

fn contribution_first_role(contrib: &EntryContribution) -> Option<MessageRole> {
    contrib
        .messages
        .first()
        .map(|msg| ParsedMessage::parse(msg).role())
}

fn is_cut_candidate(non_markers: &[&EntryContribution], idx: usize) -> bool {
    let Some(contrib) = non_markers.get(idx) else {
        return false;
    };
    match contribution_first_role(contrib) {
        Some(MessageRole::Assistant) => true,
        Some(MessageRole::User) => {
            let mut cursor = idx.saturating_add(1);
            while let Some(later) = non_markers.get(cursor) {
                match contribution_first_role(later) {
                    Some(MessageRole::Assistant) => break,
                    Some(MessageRole::ToolResult) => return false,
                    Some(MessageRole::System | MessageRole::User | MessageRole::Other) | None => {
                        cursor = cursor.saturating_add(1);
                    }
                }
            }
            true
        }
        Some(MessageRole::System | MessageRole::ToolResult | MessageRole::Other) | None => false,
    }
}

#[must_use]
pub fn messages_before_cut(context: &DerivedContext, first_kept: EntryId) -> Vec<JsonValue> {
    let head_id = context.head;
    let non_markers: Vec<&EntryContribution> = context
        .contributions
        .iter()
        .filter(|c| Some(c.entry_id) != head_id && !c.messages.is_empty())
        .collect();
    let Some(cut_idx) = non_markers.iter().position(|c| c.entry_id == first_kept) else {
        return Vec::new();
    };
    let is_non_system = |msg: &JsonValue| ParsedMessage::parse(msg).role() != MessageRole::System;
    let mut messages = Vec::new();
    if let Some(hid) = head_id
        && let Some(head_contrib) = context.contributions.iter().find(|c| c.entry_id == hid)
    {
        messages.extend(
            head_contrib
                .messages
                .iter()
                .filter(|m| is_non_system(m))
                .cloned(),
        );
    }
    if let Some(prefix) = non_markers.get(..cut_idx) {
        for contrib in prefix {
            messages.extend(
                contrib
                    .messages
                    .iter()
                    .filter(|m| is_non_system(m))
                    .cloned(),
            );
        }
    }
    messages
}

#[must_use]
pub fn select_compaction_range(
    context: &DerivedContext,
    keep_recent_tokens: usize,
) -> Option<CompactionSelection> {
    let head_id = context.head;
    let non_markers: Vec<&EntryContribution> = context
        .contributions
        .iter()
        .filter(|c| Some(c.entry_id) != head_id && !c.messages.is_empty())
        .collect();
    if non_markers.is_empty() {
        return None;
    }
    let tail = non_markers.last().map(|c| c.entry_id)?;

    let mut sum_tokens = 0usize;
    let mut threshold_idx = None;
    for (idx, contrib) in non_markers.iter().enumerate().rev() {
        let tokens: usize = contrib.messages.iter().map(estimate_message_tokens).sum();
        sum_tokens = sum_tokens.saturating_add(tokens);
        if sum_tokens >= keep_recent_tokens {
            threshold_idx = Some(idx);
            break;
        }
    }
    let start_idx = threshold_idx?;

    let cut_idx = (start_idx..non_markers.len())
        .find(|&i| is_cut_candidate(&non_markers, i))
        .or_else(|| (0..non_markers.len()).rfind(|&i| is_cut_candidate(&non_markers, i)))?;

    if cut_idx == 0 {
        return None;
    }
    let first_kept = non_markers.get(cut_idx)?.entry_id;
    let messages_to_summarize = messages_before_cut(context, first_kept);
    if messages_to_summarize.is_empty() {
        return None;
    }

    Some(CompactionSelection {
        tail,
        first_kept,
        messages_to_summarize,
    })
}
