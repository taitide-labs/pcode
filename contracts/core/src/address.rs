//! Normalized document scope keys and live document addresses shared across contracts and backend.

use serde::{Deserialize, Serialize};

use crate::{ConversationId, TaskId};

/// Normalized scope identity for addressing a live document incarnation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", content = "id", rename_all = "camelCase")]
pub enum DocumentScopeKey {
    /// Session scope.
    Session,
    /// Specific conversation scope.
    Conversation(ConversationId),
    /// Specific task scope.
    Task(TaskId),
}

/// Unique live address of a document (`kind + scope + optional family key`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct DocumentAddress {
    /// Stable document definition kind name (e.g., `pcode.live`, `pcode.inbox`).
    pub kind: String,
    /// Owning scope key.
    pub scope: DocumentScopeKey,
    /// Optional family member key.
    pub key: Option<String>,
}
