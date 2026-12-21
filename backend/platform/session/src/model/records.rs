//! Core immutable and durable records owned by the Session engine.

use pcode_delta::JsonValue;
use serde::{Deserialize, Serialize};

use crate::{ConversationId, EntryId, SubmissionId, TaskId};

/// Identifies the parent conversation and cutoff entry of a forked conversation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConversationParent {
    /// Source conversation being forked.
    pub conversation_id: ConversationId,
    /// Last entry in the parent history visible to the fork.
    pub at: EntryId,
}

/// Identifies the owning task of a task-owned conversation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConversationOwner {
    /// Conversation where the owning task lives.
    pub conversation_id: ConversationId,
    /// Task that owns this conversation in the ownership tree.
    pub task_id: TaskId,
}

/// Ownership declaration when creating or forking a conversation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ConversationOwnership {
    /// Root or user-managed conversation with no owning task.
    Ownerless,
    /// Sub-conversation owned by a live task.
    Task(ConversationOwner),
}

/// Durable conversation scope record (`parent` history tree is strictly separate from `owner` tree).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConversationRecord {
    /// Globally unique conversation identifier.
    pub id: ConversationId,
    /// Optional history parent for forked conversations.
    pub parent: Option<ConversationParent>,
    /// Optional runtime task owner for structured concurrency.
    pub owner: Option<ConversationOwner>,
}

/// Append-only logical edit targeting an earlier entry during model context derivation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "camelCase")]
pub enum ContextEdit {
    /// Excludes the target entry's messages from derived context.
    Omit { target: EntryId },
    /// Replaces the target entry's messages with `messages` in derived context.
    Replace {
        target: EntryId,
        messages: Vec<JsonValue>,
    },
}

/// Immutable transcript entry record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EntryRecord {
    /// Globally unique, never-reused entry identifier.
    pub id: EntryId,
    /// Owning conversation scope.
    pub conversation_id: ConversationId,
    /// Entry kind token (e.g., `pi.user`, `pi.assistant`, `pi.system`, `pi.compaction`).
    pub kind: String,
    /// Optional model messages contributed by this entry.
    pub model: Option<Vec<JsonValue>>,
    /// Optional structured JSON payload.
    pub data: Option<JsonValue>,
    /// Optional logical head pointer truncating active context to `head..`.
    pub head: Option<EntryId>,
    /// Append-only edits targeting earlier entries.
    pub edits: Vec<ContextEdit>,
    /// Optional task that wrote this entry.
    pub by_task_id: Option<TaskId>,
}

/// Head pointer option when drafting a new entry before its ID is assigned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EntryHead {
    /// Points to an existing entry ID.
    Entry(EntryId),
    /// Points to the newly assigned ID of this entry itself (used by `pi.reset`).
    SelfEntry,
}

/// Unassigned entry payload passed to [`crate::WriteTx::append_entry`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EntryDraft {
    /// Entry kind token.
    pub kind: String,
    /// Optional model messages.
    pub model: Option<Vec<JsonValue>>,
    /// Optional structured payload.
    pub data: Option<JsonValue>,
    /// Optional logical head pointer.
    pub head: Option<EntryHead>,
    /// Optional append-only context edits.
    pub edits: Vec<ContextEdit>,
    /// Optional writing task identifier.
    pub by_task_id: Option<TaskId>,
}

/// Persisted lifecycle state discriminant of a durable task (`spec.md §5`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum TaskStatus {
    /// Created and ready for scheduler reservation.
    Pending,
    /// Reserved and running a phase handler off the commit line.
    Running,
    /// Parked waiting for other tasks to reach terminal state.
    Waiting,
    /// Parked waiting for time and/or external signals.
    Sleeping,
    /// Outcome recorded, holding until ordinary owned children finish.
    Completing,
    /// Final immutable result receipt.
    Terminal,
}

/// Durable task record envelope persisted atomically by [`crate::Storage`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskRecord {
    /// Globally unique task identifier.
    pub id: TaskId,
    /// Conversation this task is attached to.
    pub conversation_id: ConversationId,
    /// Task definition kind name.
    pub kind: String,
    /// Positive schema version of the task definition.
    pub version: u32,
    /// Durable input JSON payload.
    pub input: JsonValue,
    /// Current persisted lifecycle status.
    pub status: TaskStatus,
    /// Serialized state details (checkpoint, waits, sleep deadline/signals, outcome).
    pub state_data: JsonValue,
    /// Optional owning task (None means conversation-owned).
    pub owner_task_id: Option<TaskId>,
    /// Whether this task forms a background boundary for abort and idle traversal.
    pub background: bool,
    /// Persisted cancellation intent mark.
    pub abort_requested: bool,
    /// Consecutive host-crash restart counter.
    pub restarts: u32,
    /// Timestamp when the task first entered `Running`.
    pub started_at: Option<u64>,
    /// Timestamp when the task reached `Terminal`.
    pub ended_at: Option<u64>,
}

/// Persisted lifecycle status of a submission record (`spec.md §6`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SubmissionStatus {
    /// Admitted and waiting in `pi.inbox`.
    Queued,
    /// Placed into the conversation transcript and awaiting settlement.
    Placed,
    /// Answered or written successfully.
    Done,
    /// Run failed or aborted before answering this submission.
    Unanswered,
    /// Withdrawn from `pi.inbox` by a conversation abort.
    Withdrawn,
}

/// Durable submission record persisted atomically by [`crate::Storage`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubmissionRecord {
    /// Globally unique submission identifier.
    pub id: SubmissionId,
    /// Owning conversation scope.
    pub conversation_id: ConversationId,
    /// Optional conversation-scoped idempotency key.
    pub request_id: Option<String>,
    /// Submission kind (`input`, `write`, `continue`).
    pub kind: String,
    /// Current persisted lifecycle status.
    pub status: SubmissionStatus,
    /// Serialized payload and settlement metadata.
    pub data: JsonValue,
}
