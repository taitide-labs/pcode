use pcode_delta::JsonValue;
use serde::{Deserialize, Serialize};

use crate::{ConversationId, EntryId, SubmissionId, TaskId};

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
#[serde(tag = "action", rename_all = "camelCase")]
pub enum ContextEdit {
    Omit {
        target: EntryId,
    },
    Replace {
        target: EntryId,
        messages: Vec<JsonValue>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EntryRecord {
    pub id: EntryId,
    pub conversation_id: ConversationId,
    pub kind: String,
    pub model: Option<Vec<JsonValue>>,
    pub data: Option<JsonValue>,
    pub head: Option<EntryId>,
    pub edits: Vec<ContextEdit>,
    pub by_task_id: Option<TaskId>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EntryHead {
    Entry(EntryId),
    SelfEntry,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EntryDraft {
    pub kind: String,
    pub model: Option<Vec<JsonValue>>,
    pub data: Option<JsonValue>,
    pub head: Option<EntryHead>,
    pub edits: Vec<ContextEdit>,
    pub by_task_id: Option<TaskId>,
}

pub use pcode_contracts_core::TaskStatus;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskRecord {
    pub id: TaskId,
    pub conversation_id: ConversationId,
    pub kind: String,
    pub version: u32,
    pub input: JsonValue,
    pub status: TaskStatus,
    pub state_data: JsonValue,
    pub owner_task_id: Option<TaskId>,
    pub background: bool,
    pub abort_requested: bool,
    pub restarts: u32,
    pub started_at: Option<u64>,
    pub ended_at: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SubmissionStatus {
    Queued,
    Placed,
    Done,
    Unanswered,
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
