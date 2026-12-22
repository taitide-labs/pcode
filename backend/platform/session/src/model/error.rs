//! Error taxonomy separating deterministic storage refusals from fatal storage failures.

use pcode_delta::DeltaError;
use thiserror::Error;

use crate::{ConversationId, DocumentId, EntryId, SubmissionId, TaskId};

/// Deterministic contract refusal detected by durable storage checks before writing a batch.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum StorageRefusal {
    /// A batch contained zero writes, violating the non-empty batch contract.
    #[error("storage commit batch must contain at least one write")]
    EmptyBatch,

    /// Attempted to create a conversation with an ID that already exists.
    #[error("duplicate conversation id: {}", id.get())]
    DuplicateConversationId { id: ConversationId },

    /// Attempted to append an entry with an ID that already exists.
    #[error("duplicate entry id: {}", id.get())]
    DuplicateEntryId { id: EntryId },

    /// Attempted to create a document with an incarnation ID that already exists.
    #[error("duplicate document id: {}", id.get())]
    DuplicateDocumentId { id: DocumentId },

    /// Attempted to create a second live document at the same address.
    #[error("live document already exists at address: {kind}")]
    DuplicateDocumentAddress { kind: String },

    /// Attempted to create a second submission with the same conversation-scoped request ID.
    #[error("duplicate request id `{request_id}` in conversation {}", conversation_id.get())]
    DuplicateRequestId {
        conversation_id: ConversationId,
        request_id: String,
    },

    /// Attempted to modify or retire a document incarnation that does not exist.
    #[error("document not found: {}", id.get())]
    DocumentNotFound { id: DocumentId },

    /// Attempted to modify or retire an already retired document incarnation.
    #[error("document already retired: {}", id.get())]
    DocumentRetired { id: DocumentId },

    /// Attempted to copy from a document or sequence point that cannot be resolved.
    #[error("document copy source unavailable: {}", source_id.get())]
    CopySourceNotFound { source_id: DocumentId },

    /// A write referenced a missing conversation, entry, or parent entity.
    #[error("invalid reference: {detail}")]
    InvalidReference { detail: String },

    /// A delta operation failed while materializing a stored document revision.
    #[error("document delta error: {0}")]
    Delta(#[from] DeltaError),
}

/// Unknown-outcome infrastructure failure from the underlying storage backend (fatal to Session).
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum StorageError {
    /// Backend I/O, lock, or transaction commit error.
    #[error("storage backend error: {detail}")]
    Backend { detail: String },

    /// Persisted data could not be decoded or violated storage integrity.
    #[error("corrupted storage data: {detail}")]
    Corrupted { detail: String },

    /// Read-only query received invalid caller arguments (does not fail the Session).
    #[error("invalid storage request: {detail}")]
    InvalidRequest { detail: String },
}

/// Errors returned by [`crate::Session`] APIs.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum SessionError {
    /// Underlying storage failed with an unknown outcome; the session is now fatally failed.
    #[error("fatal storage failure: {0}")]
    Storage(#[from] StorageError),

    /// Storage deterministically refused a batch; the session is now fatally failed.
    #[error("storage refused batch: {0}")]
    Refused(#[from] StorageRefusal),

    /// The session previously suffered a fatal error and must be reopened.
    #[error("session failed and must be reopened")]
    SessionFailed,

    /// The session has been closed.
    #[error("session is closed")]
    SessionClosed,

    /// Write or recovery attempted on a read-only session.
    #[error("session was opened read-only")]
    ReadOnlySession,

    /// Referenced conversation does not exist.
    #[error("conversation not found: {}", id.get())]
    ConversationNotFound { id: ConversationId },

    /// Referenced task does not exist.
    #[error("task not found: {}", id.get())]
    TaskNotFound { id: TaskId },

    /// Referenced submission does not exist.
    #[error("submission not found: {}", id.get())]
    SubmissionNotFound { id: SubmissionId },

    /// Fork parent entry is not visible in the source conversation.
    #[error(
        "fork entry {} is not visible in conversation {}",
        entry_id.get(),
        conversation_id.get()
    )]
    InvalidForkPoint {
        conversation_id: ConversationId,
        entry_id: EntryId,
    },

    /// Accessed document token disagrees with the persisted scope, history, or fork semantics.
    #[error("document semantics mismatch for `{kind}`")]
    DocumentMismatch { kind: String },

    /// Transaction callback returned a caller error (rolls back cleanly without failing Session).
    #[error("transaction callback failed: {detail}")]
    Callback { detail: String },

    /// Invalid task state transition, sleep parameters, or checkpoint payload.
    #[error("invalid task state: {detail}")]
    InvalidTaskState { detail: String },

    /// Task wait would close a cycle in the wait-for graph (`session:INV-08`).
    #[error("wait-for cycle detected involving {} tasks", cycle.len())]
    WaitCycle { cycle: Vec<TaskId> },

    /// New owned task or conversation named a dead, completing, or abort-marked owner.
    #[error("invalid task owner: {detail}")]
    InvalidOwner { detail: String },

    /// Signal definition violated naming or version invariants.
    #[error("invalid signal spec: {detail}")]
    InvalidSignalSpec { detail: String },

    /// Task runtime invocation already ended and can no longer commit or read.
    #[error("task invocation ended")]
    InvocationEnded,

    /// Attempted to read terminal outcome of a task that is still live.
    #[error("task {} is not terminal", id.get())]
    TaskNotTerminal { id: TaskId },

    /// Underlying shared contract validation or migration error.
    #[error("contract error: {0}")]
    Contract(#[from] pcode_contracts_core::ContractError),

    /// Underlying JSON delta error.
    #[error("delta error: {0}")]
    Delta(#[from] DeltaError),
}
