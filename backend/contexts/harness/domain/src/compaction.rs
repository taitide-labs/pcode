use pcode_delta::JsonValue;
use pcode_durable_core::EntryId;
use pcode_harness_public::ResolvedCompactionPolicy;
use pcode_model::{
    AssistantContentBlock, MessageRole, ModelMessage, ParsedMessage, ToolResultContentBlock,
    UserContentBlock,
};
use serde::Serialize;

use crate::context::{DerivedContext, EntryContribution};

const ESTIMATED_IMAGE_CHARS: usize = 4_800;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactionSelection {
    pub tail: EntryId,
    pub first_kept: EntryId,
    pub messages_to_summarize: Vec<JsonValue>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ThresholdCompactionDecision {
    None,
    Background,
    Blocking,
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

fn serialized_len<T: Serialize + ?Sized>(value: &T) -> usize {
    let mut counter = ByteCounter(0);
    let _written = serde_json::to_writer(&mut counter, value);
    counter.0
}

fn user_blocks_chars(blocks: &[UserContentBlock]) -> usize {
    blocks
        .iter()
        .map(|block| match block {
            UserContentBlock::Text(text) => text.text.len(),
            UserContentBlock::Image(_) => ESTIMATED_IMAGE_CHARS,
            _ => 0,
        })
        .fold(0usize, usize::saturating_add)
}

fn tool_result_blocks_chars(blocks: &[ToolResultContentBlock]) -> usize {
    blocks
        .iter()
        .map(|block| match block {
            ToolResultContentBlock::Text(text) => text.text.len(),
            ToolResultContentBlock::Image(_) => ESTIMATED_IMAGE_CHARS,
            _ => 0,
        })
        .fold(0usize, usize::saturating_add)
}

fn assistant_blocks_chars(blocks: &[AssistantContentBlock]) -> usize {
    blocks
        .iter()
        .map(|block| match block {
            AssistantContentBlock::Text(text) => text.text.len(),
            AssistantContentBlock::Thinking(thinking) => thinking.thinking.len(),
            AssistantContentBlock::ToolCall(call) => call
                .name
                .len()
                .saturating_add(serialized_len(&call.arguments)),
            _ => 0,
        })
        .fold(0usize, usize::saturating_add)
}

#[must_use]
pub fn estimate_message_tokens(message: &JsonValue) -> usize {
    let chars = match ModelMessage::from_json(message) {
        Ok(ModelMessage::System(system)) => {
            let section_chars = system
                .sections
                .iter()
                .map(|(k, v)| k.len().saturating_add(v.as_ref().map_or(0, String::len)))
                .fold(0usize, usize::saturating_add);
            let tool_chars = if system.tools_added.is_empty() {
                0
            } else {
                serialized_len(&system.tools_added)
            };
            let removed_chars = system
                .tools_removed
                .iter()
                .map(String::len)
                .fold(0usize, usize::saturating_add);
            system
                .content
                .len()
                .saturating_add(section_chars)
                .saturating_add(tool_chars)
                .saturating_add(removed_chars)
        }
        Ok(ModelMessage::User(user)) => user_blocks_chars(&user.content),
        Ok(ModelMessage::Assistant(assistant)) => assistant_blocks_chars(&assistant.content),
        Ok(ModelMessage::ToolResult(result)) => tool_result_blocks_chars(&result.content),
        Ok(_) | Err(_) => serialized_len(message),
    };
    (chars / 4).max(1)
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
pub const fn blocking_compaction_threshold(
    policy: ResolvedCompactionPolicy,
    context_window: Option<usize>,
) -> Option<usize> {
    if !policy.enabled {
        return None;
    }
    if let Some(explicit) = policy.threshold_tokens {
        return Some(explicit);
    }
    match context_window {
        Some(window) => Some(window.saturating_sub(policy.reserve_tokens)),
        None => None,
    }
}

#[must_use]
pub fn background_compaction_threshold(
    policy: ResolvedCompactionPolicy,
    context_window: Option<usize>,
) -> Option<usize> {
    if !policy.enabled || policy.background_tokens == 0 {
        return None;
    }
    match blocking_compaction_threshold(policy, context_window) {
        Some(limit) if policy.background_tokens >= limit => None,
        Some(_) | None => Some(policy.background_tokens),
    }
}

#[must_use]
pub fn evaluate_threshold_compaction(
    context: &DerivedContext,
    policy: ResolvedCompactionPolicy,
    context_window: Option<usize>,
) -> ThresholdCompactionDecision {
    if !policy.enabled || select_compaction_range(context, policy.keep_recent_tokens).is_none() {
        return ThresholdCompactionDecision::None;
    }
    let tokens = estimate_context_tokens(context);
    if let Some(blocking) = blocking_compaction_threshold(policy, context_window)
        && tokens >= blocking
    {
        return ThresholdCompactionDecision::Blocking;
    }
    if let Some(background) = background_compaction_threshold(policy, context_window)
        && tokens >= background
    {
        return ThresholdCompactionDecision::Background;
    }
    ThresholdCompactionDecision::None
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

#[must_use]
pub fn extract_summary_source_text(messages: &[JsonValue]) -> String {
    let mut lines = Vec::new();
    for raw in messages {
        match ModelMessage::from_json(raw) {
            Ok(ModelMessage::System(_)) => {}
            Ok(ModelMessage::User(user)) => {
                let text = user.text_content();
                if !text.is_empty() {
                    lines.push(format!("[User]: {text}"));
                }
            }
            Ok(ModelMessage::Assistant(assistant)) => {
                let text = assistant.text_content();
                if !text.is_empty() {
                    lines.push(format!("[Assistant]: {text}"));
                }
                for call in assistant.tool_calls() {
                    lines.push(format!(
                        "[Assistant tool call]: {}({})",
                        call.name,
                        serde_json::to_string(&call.arguments).unwrap_or_default()
                    ));
                }
            }
            Ok(ModelMessage::ToolResult(result)) => {
                let text = result.text_content();
                if !text.is_empty() {
                    lines.push(format!("[Tool result {}]: {text}", result.tool_name));
                }
            }
            Ok(_) | Err(_) => match ParsedMessage::parse(raw).role() {
                MessageRole::User | MessageRole::Assistant | MessageRole::ToolResult => {
                    if let Some(content) = raw.get("content").and_then(JsonValue::as_str)
                        && !content.is_empty()
                    {
                        lines.push(content.to_owned());
                    }
                }
                MessageRole::System | MessageRole::Other => {}
            },
        }
    }
    lines.join("\n")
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
