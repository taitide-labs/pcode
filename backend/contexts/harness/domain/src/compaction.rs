//! Pure compaction cut-point selection, token estimation, and O(1)-checkpoint range extraction (`spec.md §8.7`).

use pcode_delta::JsonValue;
use pcode_session::{DerivedContext, EntryContribution, EntryId};

/// Result of selecting a prefix to summarize during `pi.compaction`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactionSelection {
    /// Newest entry included in the context from which this cut was chosen.
    pub tail: EntryId,
    /// First kept verbatim entry; written as the summary entry's `head`.
    pub first_kept: EntryId,
    /// Ordered messages from the summarized prefix (including any prior head marker).
    pub messages_to_summarize: Vec<JsonValue>,
}

/// Deterministic lightweight token estimator for one model message (`chars / 4`, min 1).
#[must_use]
pub fn estimate_message_tokens(message: &JsonValue) -> usize {
    let serialized_len = serde_json::to_string(message).map_or(0, |s| s.len());
    (serialized_len / 4).max(1)
}

/// Estimates total active context tokens across all messages in `context`.
#[must_use]
pub fn estimate_context_tokens(context: &DerivedContext) -> usize {
    context
        .messages
        .iter()
        .map(estimate_message_tokens)
        .fold(0usize, usize::saturating_add)
}

/// Returns true when `threshold_tokens` is configured and `context` meets or exceeds it
/// with a valid compactable prefix.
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

fn contribution_first_role(contrib: &EntryContribution) -> Option<&str> {
    contrib
        .messages
        .first()
        .and_then(|m| m.get("role"))
        .and_then(JsonValue::as_str)
}

fn is_cut_candidate(non_markers: &[&EntryContribution], idx: usize) -> bool {
    let Some(contrib) = non_markers.get(idx) else {
        return false;
    };
    let role = contribution_first_role(contrib);
    if !matches!(role, Some("user" | "assistant")) {
        return false;
    }
    if role == Some("user") {
        let mut cursor = idx.saturating_add(1);
        while let Some(later) = non_markers.get(cursor) {
            let later_role = contribution_first_role(later);
            if later_role == Some("assistant") {
                break;
            }
            if later_role == Some("toolResult") {
                return false;
            }
            cursor = cursor.saturating_add(1);
        }
    }
    true
}

/// Re-extracts the exact prefix messages before `first_kept` from an immutable context snapshot
/// (`at: tail`), keeping `CompactionCheckpoint::Summarize` O(1) in size (`spec.md §8.7`).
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
    let mut messages = Vec::new();
    if let Some(hid) = head_id
        && let Some(head_contrib) = context.contributions.iter().find(|c| c.entry_id == hid)
    {
        messages.extend(head_contrib.messages.clone());
    }
    if let Some(prefix) = non_markers.get(..cut_idx) {
        for contrib in prefix {
            messages.extend(contrib.messages.clone());
        }
    }
    messages
}

/// Pure range selection per `spec.md §8.7` (rules 1–3). Returns `None` if nothing should be compacted.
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
