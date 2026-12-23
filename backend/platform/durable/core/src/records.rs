use pcode_delta::JsonValue;
use serde::{Deserialize, Serialize};

use crate::{ConversationId, EntryId, SubmissionId, TaskId};

pub use pcode_contracts_core::{
    ContextEdit, EntryDraft, EntryHead, EntryRecord, SubmissionStatus, TaskRecord, TaskStatus,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConversationParent {
    pub conversation_id: ConversationId,
    pub at: EntryId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConversationOwner {
    pub conversation_id: ConversationId,
    pub task_id: TaskId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ConversationOwnership {
    Ownerless,
    Task(ConversationOwner),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConversationRecord {
    pub id: ConversationId,
    pub parent: Option<ConversationParent>,
    pub owner: Option<ConversationOwner>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubmissionRecord {
    pub id: SubmissionId,
    pub conversation_id: ConversationId,
    pub request_id: Option<String>,
    pub kind: String,
    pub status: SubmissionStatus,
    pub data: JsonValue,
}
