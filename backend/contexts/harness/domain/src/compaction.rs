//! Pure compaction cut-point selection preserving assistant/tool-result integrity (`spec.md §8.7`).

use pcode_delta::JsonValue;
use pcode_session::{DerivedContext, EntryId};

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
    let _ = message;
    0
}

/// Pure range selection per `spec.md §8.7` (rules 1–3). Returns `None` if nothing should be compacted.
#[must_use]
pub fn select_compaction_range(
    context: &DerivedContext,
    keep_recent_tokens: usize,
) -> Option<CompactionSelection> {
    let _ = (context, keep_recent_tokens);
    None
}
