use pcode_delta::JsonValue;
use serde::{Deserialize, Serialize};

use crate::{ConversationId, EntryId, TaskId, TaskStatus};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "camelCase")]
#[non_exhaustive]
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[expect(
    clippy::exhaustive_enums,
    reason = "closed two-way entry head target: explicit entry id or self"
)]
pub enum EntryHead {
    Entry(EntryId),
    SelfEntry,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EntryDraft {
    pub kind: String,
    pub model: Option<Vec<JsonValue>>,
    pub data: Option<JsonValue>,
    pub head: Option<EntryHead>,
    pub edits: Vec<ContextEdit>,
    pub by_task_id: Option<TaskId>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[expect(clippy::exhaustive_enums, reason = "closed binary scan direction")]
pub enum ScanOrder {
    #[default]
    Ascending,
    Descending,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Cursor(pub u64);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Page<T> {
    pub items: Vec<T>,
    pub next: Option<Cursor>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EntryPageQuery {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_entry_id: Option<EntryId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_entry_id: Option<EntryId>,
    #[serde(default)]
    pub order: ScanOrder,
    pub limit: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<Cursor>,
}

impl Default for EntryPageQuery {
    fn default() -> Self {
        Self {
            min_entry_id: None,
            max_entry_id: None,
            order: ScanOrder::Ascending,
            limit: 50,
            cursor: None,
        }
    }
}

/// Lifecycle status of a durable external submission.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[expect(
    clippy::exhaustive_enums,
    reason = "closed four-state durable submission lifecycle"
)]
pub enum SubmissionStatus {
    /// Persisted in the conversation inbox awaiting placement.
    Queued,
    /// Placed into the conversation transcript and awaiting answer settlement.
    Placed,
    /// Answered and settled successfully.
    Done,
    /// Settled without an answer (for example aborted, reset, or failed).
    Unanswered,
}

impl SubmissionStatus {
    /// Returns the canonical unquoted lowercase storage representation.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Placed => "placed",
            Self::Done => "done",
            Self::Unanswered => "unanswered",
        }
    }

    /// Parses the canonical unquoted lowercase storage representation.
    #[must_use]
    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "queued" => Some(Self::Queued),
            "placed" => Some(Self::Placed),
            "done" => Some(Self::Done),
            "unanswered" => Some(Self::Unanswered),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubmissionNotify {
    pub task_id: TaskId,
    pub key: String,
}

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
