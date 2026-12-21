//! Pure model-context derivation implementing the 10 deterministic rules of `spec.md §2.1`.

use pcode_delta::JsonValue;

use crate::{ConversationId, ConversationRecord, EntryId, EntryRecord};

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

/// Resolves visible entries in ascending ID order across fork chains (`child` capped by each `parent.at`).
#[must_use]
pub fn visible_entries(
    conversation_id: ConversationId,
    conversations: &[ConversationRecord],
    entries: &[EntryRecord],
) -> Vec<EntryRecord> {
    let _ = (conversation_id, conversations, entries);
    Vec::new()
}

/// Derives model context from visible entries (ordered ascending by `EntryId`) per `spec.md §2.1`.
#[must_use]
pub fn derive_context(visible_asc: &[EntryRecord]) -> DerivedContext {
    let _ = visible_asc;
    DerivedContext {
        head: None,
        messages: Vec::new(),
        contributions: Vec::new(),
    }
}
