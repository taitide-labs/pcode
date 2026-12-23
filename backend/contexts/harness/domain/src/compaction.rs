use pcode_delta::JsonValue;
use pcode_durable_core::EntryId;
use pcode_harness_public::ResolvedCompactionPolicy;
use pcode_model::{MessageRole, ModelMessage, ParsedMessage};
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

fn estimate_text_or_image_blocks_chars(blocks: &[JsonValue]) -> Option<usize> {
    let mut chars = 0usize;
    for block in blocks {
        let block_type = block.get("type").and_then(JsonValue::as_str)?;
        match block_type {
            "text" => {
                let text = block.get("text").and_then(JsonValue::as_str)?;
                chars = chars.saturating_add(text.len());
            }
            "image" => {
                let _ = block.get("data").and_then(JsonValue::as_str)?;
                let _ = block.get("mimeType").and_then(JsonValue::as_str)?;
                chars = chars.saturating_add(ESTIMATED_IMAGE_CHARS);
            }
            _ => return None,
        }
    }
    Some(chars)
}

fn estimate_assistant_blocks_chars(blocks: &[JsonValue]) -> Option<usize> {
    let mut chars = 0usize;
    for block in blocks {
        let block_type = block.get("type").and_then(JsonValue::as_str)?;
        match block_type {
            "text" => {
                let text = block.get("text").and_then(JsonValue::as_str)?;
                chars = chars.saturating_add(text.len());
            }
            "thinking" => {
                let thinking = block.get("thinking").and_then(JsonValue::as_str)?;
                chars = chars.saturating_add(thinking.len());
            }
            "toolCall" => {
                let name = block.get("name").and_then(JsonValue::as_str)?;
                chars = chars.saturating_add(name.len());
                if let Some(args) = block.get("arguments") {
                    if !args.is_object() {
                        return None;
                    }
                    chars = chars.saturating_add(serialized_len(args));
                } else {
                    chars = chars.saturating_add(2);
                }
            }
            _ => return None,
        }
    }
    Some(chars)
}

fn estimate_system_message_chars(obj: &serde_json::Map<String, JsonValue>) -> Option<usize> {
    let mut chars = match obj.get("content") {
        None => 0usize,
        Some(v) => v.as_str()?.len(),
    };
    if let Some(sections) = obj.get("sections") {
        for pair in sections.as_array()? {
            let arr = pair.as_array()?;
            if arr.len() != 2 {
                return None;
            }
            let key = arr.first()?.as_str()?;
            chars = chars.saturating_add(key.len());
            match arr.get(1)? {
                JsonValue::Null => {}
                JsonValue::String(val) => chars = chars.saturating_add(val.len()),
                JsonValue::Bool(_)
                | JsonValue::Number(_)
                | JsonValue::Array(_)
                | JsonValue::Object(_) => return None,
            }
        }
    }
    if let Some(tools_added) = obj.get("toolsAdded") {
        let arr = tools_added.as_array()?;
        if !arr.is_empty() {
            chars = chars.saturating_add(serialized_len(tools_added));
        }
    }
    if let Some(tools_removed) = obj.get("toolsRemoved") {
        for item in tools_removed.as_array()? {
            chars = chars.saturating_add(item.as_str()?.len());
        }
    }
    Some(chars)
}

fn estimate_message_chars_fast(message: &JsonValue) -> Option<usize> {
    let obj = message.as_object()?;
    let role = obj.get("role")?.as_str()?;
    match role {
        "system" => estimate_system_message_chars(obj),
        "user" => match obj.get("content") {
            None => Some(0),
            Some(v) => estimate_text_or_image_blocks_chars(v.as_array()?),
        },
        "toolResult" => {
            let _ = obj.get("toolCallId")?.as_str()?;
            let _ = obj.get("toolName")?.as_str()?;
            match obj.get("content") {
                None => Some(0),
                Some(v) => estimate_text_or_image_blocks_chars(v.as_array()?),
            }
        }
        "assistant" => match obj.get("content") {
            None => Some(0),
            Some(v) => estimate_assistant_blocks_chars(v.as_array()?),
        },
        _ => None,
    }
}

#[must_use]
pub fn estimate_message_tokens(message: &JsonValue) -> usize {
    let chars = estimate_message_chars_fast(message).unwrap_or_else(|| serialized_len(message));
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
    evaluate_threshold_compaction_with_extra_tokens(context, 0, policy, context_window)
}

#[must_use]
pub fn evaluate_threshold_compaction_with_extra_tokens(
    context: &DerivedContext,
    extra_tokens: usize,
    policy: ResolvedCompactionPolicy,
    context_window: Option<usize>,
) -> ThresholdCompactionDecision {
    if !policy.enabled {
        return ThresholdCompactionDecision::None;
    }
    let blocking = blocking_compaction_threshold(policy, context_window);
    let background = background_compaction_threshold(policy, context_window);
    if blocking.is_none() && background.is_none() {
        return ThresholdCompactionDecision::None;
    }
    let tokens = estimate_context_tokens(context).saturating_add(extra_tokens);
    let candidate = if blocking.is_some_and(|limit| tokens >= limit) {
        ThresholdCompactionDecision::Blocking
    } else if background.is_some_and(|limit| tokens >= limit) {
        ThresholdCompactionDecision::Background
    } else {
        return ThresholdCompactionDecision::None;
    };
    if has_compaction_cut(context, policy.keep_recent_tokens) {
        candidate
    } else {
        ThresholdCompactionDecision::None
    }
}

#[must_use]
pub fn wrap_compaction_summary(summary: &str) -> String {
    let trimmed = summary.trim();
    if trimmed.starts_with("<summary>") && trimmed.ends_with("</summary>") {
        return trimmed.to_owned();
    }
    format!("<summary>\n{trimmed}\n</summary>")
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
    estimate_context_tokens(context) >= threshold && has_compaction_cut(context, keep_recent_tokens)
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
            Ok(_) | Err(_) => match ParsedMessage::parse_role(raw) {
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
    contrib.messages.first().map(ParsedMessage::parse_role)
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
    let is_non_system = |msg: &JsonValue| ParsedMessage::parse_role(msg) != MessageRole::System;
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

fn has_compaction_cut(context: &DerivedContext, keep_recent_tokens: usize) -> bool {
    let head_id = context.head;
    let non_markers: Vec<&EntryContribution> = context
        .contributions
        .iter()
        .filter(|c| Some(c.entry_id) != head_id && !c.messages.is_empty())
        .collect();
    if non_markers.is_empty() {
        return false;
    }
    let Some(cut_idx) = find_cut_index(&non_markers, keep_recent_tokens) else {
        return false;
    };
    if cut_idx == 0 {
        return false;
    }
    let is_non_system = |msg: &JsonValue| ParsedMessage::parse_role(msg) != MessageRole::System;
    if let Some(hid) = head_id
        && let Some(head_contrib) = context.contributions.iter().find(|c| c.entry_id == hid)
        && head_contrib.messages.iter().any(is_non_system)
    {
        return true;
    }
    non_markers
        .get(..cut_idx)
        .is_some_and(|prefix| prefix.iter().any(|c| c.messages.iter().any(is_non_system)))
}

fn find_cut_index(non_markers: &[&EntryContribution], keep_recent_tokens: usize) -> Option<usize> {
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

    (start_idx..non_markers.len())
        .find(|&i| is_cut_candidate(non_markers, i))
        .or_else(|| (0..non_markers.len()).rfind(|&i| is_cut_candidate(non_markers, i)))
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
    let cut_idx = find_cut_index(&non_markers, keep_recent_tokens)?;

    if cut_idx == 0 {
        return None;
    }
    let first_kept = non_markers.get(cut_idx)?.entry_id;
    let is_non_system = |msg: &JsonValue| ParsedMessage::parse_role(msg) != MessageRole::System;
    let mut messages_to_summarize = Vec::with_capacity(cut_idx);
    if let Some(hid) = head_id
        && let Some(head_contrib) = context.contributions.iter().find(|c| c.entry_id == hid)
    {
        messages_to_summarize.extend(
            head_contrib
                .messages
                .iter()
                .filter(|m| is_non_system(m))
                .cloned(),
        );
    }
    if let Some(prefix) = non_markers.get(..cut_idx) {
        for contrib in prefix {
            messages_to_summarize.extend(
                contrib
                    .messages
                    .iter()
                    .filter(|m| is_non_system(m))
                    .cloned(),
            );
        }
    }
    if messages_to_summarize.is_empty() {
        return None;
    }

    Some(CompactionSelection {
        tail,
        first_kept,
        messages_to_summarize,
    })
}
