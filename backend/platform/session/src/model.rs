//! Core domain records, strongly-typed identifiers, document policies, and errors.

mod document;
mod error;
mod ids;
mod records;

pub use document::{
    CheckpointFn, CheckpointInfo, ConversationDocPolicy, DocumentAddress, DocumentContent,
    DocumentCreate, DocumentPoint, DocumentRecord, DocumentScope, DocumentScopeKey,
    DocumentScopeKind, DocumentSpec, LatestForkPolicy, RewindableForkPolicy, StoredDocument,
};
pub use error::{SessionError, StorageError, StorageRefusal};
pub use ids::{
    ConversationId, DocumentId, EntryId, ROOT_CONVERSATION_ID, Seq, SubmissionId, TaskId,
};
pub use records::{
    ContextEdit, ConversationOwner, ConversationOwnership, ConversationParent, ConversationRecord,
    EntryDraft, EntryHead, EntryRecord, SubmissionRecord, SubmissionStatus, TaskRecord, TaskStatus,
};
