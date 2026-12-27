mod serde_arc_memos;

use pcode_delta::JsonValue;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::Arc;

use crate::{
    AbortReason, ContractError, ConversationId, EntryId, ModelMessage, SignalMemoEntry, TaskId,
    TaskStatus, signal_memo_key, task::TaskEnvelopeState,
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
#[expect(
    clippy::exhaustive_enums,
    reason = "closed two-way conversation ownership: ownerless or task-owned"
)]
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root_conversation_id: Option<ConversationId>,
}

impl ConversationRecord {
    /// Returns the immutable root conversation identifier for this lineage,
    /// defaulting to [`Self::id`] when this conversation is itself a root.
    #[must_use]
    pub const fn effective_root_id(&self) -> ConversationId {
        match self.root_conversation_id {
            Some(root_id) => root_id,
            None => self.id,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "camelCase")]
#[non_exhaustive]
pub enum ContextEdit {
    Omit {
        target: EntryId,
    },
    Replace {
        target: EntryId,
        messages: Vec<ModelMessage>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EntryRecord {
    pub id: EntryId,
    pub conversation_id: ConversationId,
    pub kind: String,
    pub model: Option<Vec<ModelMessage>>,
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
    pub model: Option<Vec<ModelMessage>>,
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

/// Durable persisted state record for a structured-concurrency task.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskRecord {
    pub id: TaskId,
    pub conversation_id: ConversationId,
    pub kind: String,
    pub version: u32,
    pub input: JsonValue,
    pub envelope: TaskEnvelopeState,
    #[serde(
        default,
        skip_serializing_if = "BTreeMap::is_empty",
        with = "serde_arc_memos"
    )]
    pub memos: Arc<BTreeMap<String, JsonValue>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub abort_reason: Option<AbortReason>,
    #[serde(default)]
    pub abandon_on_restart: bool,
    pub owner_task_id: Option<TaskId>,
    pub background: bool,
    pub abort_requested: bool,
    pub restarts: u32,
    pub started_at: Option<u64>,
    pub ended_at: Option<u64>,
}

impl TaskRecord {
    /// Returns the coarse [`TaskStatus`] derived from [`Self::envelope`].
    #[must_use]
    pub const fn status(&self) -> TaskStatus {
        self.envelope.status()
    }

    /// Reads and decodes a structured signal memo entry for `(signal, key)` if present.
    pub fn get_signal_memo(
        &self,
        signal: &str,
        key: &str,
    ) -> Result<Option<SignalMemoEntry>, ContractError> {
        let memo_key = signal_memo_key(signal, key);
        let Some(raw) = self.memos.get(&memo_key) else {
            return Ok(None);
        };
        SignalMemoEntry::deserialize(raw).map(Some).map_err(|err| {
            ContractError::InvalidSignalPayload {
                detail: format!("invalid signal memo `{memo_key}`: {err}"),
            }
        })
    }

    /// Encodes and stores a structured signal memo entry for `(signal, key)`.
    pub fn set_signal_memo(
        &mut self,
        signal: &str,
        key: &str,
        entry: &SignalMemoEntry,
    ) -> Result<(), ContractError> {
        let memo_key = signal_memo_key(signal, key);
        let encoded =
            serde_json::to_value(entry).map_err(|err| ContractError::InvalidSignalPayload {
                detail: err.to_string(),
            })?;
        Arc::make_mut(&mut self.memos).insert(memo_key, encoded);
        Ok(())
    }
}
