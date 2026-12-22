use serde::{Deserialize, Serialize};

use crate::{ConversationId, TaskId};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", content = "id", rename_all = "camelCase")]
pub enum DocumentScopeKey {
    Session,
    Conversation(ConversationId),
    Task(TaskId),
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct DocumentAddress {
    pub kind: String,
    pub scope: DocumentScopeKey,
    pub key: Option<String>,
}
