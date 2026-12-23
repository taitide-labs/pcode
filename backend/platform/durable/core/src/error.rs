use pcode_delta::DeltaError;
use thiserror::Error;

use crate::{ConversationId, DocumentId, EntryId, SubmissionId, TaskId};

#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum StorageRefusal {
    #[error("storage commit batch must contain at least one write")]
    EmptyBatch,

    #[error("duplicate conversation id: {}", id.get())]
    DuplicateConversationId { id: ConversationId },

    #[error("duplicate entry id: {}", id.get())]
    DuplicateEntryId { id: EntryId },

    #[error("duplicate document id: {}", id.get())]
    DuplicateDocumentId { id: DocumentId },

    #[error("live document already exists at address: {kind}")]
    DuplicateDocumentAddress { kind: String },

    #[error("duplicate request id `{request_id}` in conversation {}", conversation_id.get())]
    DuplicateRequestId {
        conversation_id: ConversationId,
        request_id: String,
    },

    #[error("document not found: {}", id.get())]
    DocumentNotFound { id: DocumentId },

    #[error("document already retired: {}", id.get())]
    DocumentRetired { id: DocumentId },

    #[error("document copy source unavailable: {}", source_id.get())]
    CopySourceNotFound { source_id: DocumentId },

    #[error("invalid reference: {detail}")]
    InvalidReference { detail: String },

    #[error("document delta error: {0}")]
    Delta(#[from] DeltaError),
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum StorageError {
    #[error("storage backend error: {detail}")]
    Backend { detail: String },

    #[error("corrupted storage data: {detail}")]
    Corrupted { detail: String },

    #[error("invalid storage request: {detail}")]
    InvalidRequest { detail: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum SessionError {
    #[error("fatal storage failure: {0}")]
    Storage(#[from] StorageError),

    #[error("storage refused batch: {0}")]
    Refused(#[from] StorageRefusal),

    #[error("session failed and must be reopened")]
    SessionFailed,

    #[error("session is closed")]
    SessionClosed,

    #[error("session was opened read-only")]
    ReadOnlySession,

    #[error("conversation not found: {}", id.get())]
    ConversationNotFound { id: ConversationId },

    #[error("task not found: {}", id.get())]
    TaskNotFound { id: TaskId },

    #[error("submission not found: {}", id.get())]
    SubmissionNotFound { id: SubmissionId },

    #[error(
        "fork entry {} is not visible in conversation {}",
        entry_id.get(),
        conversation_id.get()
    )]
    InvalidForkPoint {
        conversation_id: ConversationId,
        entry_id: EntryId,
    },

    #[error("document semantics mismatch for `{kind}`")]
    DocumentMismatch { kind: String },

    #[error("transaction callback failed: {detail}")]
    Callback { detail: String },

    #[error("invalid task state: {detail}")]
    InvalidTaskState { detail: String },

    #[error("wait-for cycle detected involving {} tasks", cycle.len())]
    WaitCycle { cycle: Vec<TaskId> },

    #[error("invalid task owner: {detail}")]
    InvalidOwner { detail: String },

    #[error("invalid signal spec: {detail}")]
    InvalidSignalSpec { detail: String },

    #[error("task invocation ended")]
    InvocationEnded,

    #[error("task {} is not terminal", id.get())]
    TaskNotTerminal { id: TaskId },

    #[error("monotonic counter overflow: {detail}")]
    CounterOverflow { detail: String },

    #[error("scheduler mode conflict: {detail}")]
    SchedulerModeConflict { detail: String },

    #[error("contract error: {0}")]
    Contract(#[from] pcode_contracts_core::ContractError),

    #[error("delta error: {0}")]
    Delta(#[from] DeltaError),
}
