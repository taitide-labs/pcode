use pcode_delta::JsonValue;
use serde::{Deserialize, Serialize};

use crate::{ConversationId, SubmissionId};

pub use pcode_contracts_core::{
    CompactString, ContextEdit, ConversationOwner, ConversationOwnership, ConversationParent,
    ConversationRecord, EntryDraft, EntryHead, EntryRecord, ModelMessage, SmallVec,
    SubmissionStatus, TaskRecord, TaskStatus,
};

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
