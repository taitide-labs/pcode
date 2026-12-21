//! Business-agnostic durable execution session engine (five primitives).

mod context;
mod engine;
mod model;
mod storage;
mod watch;

pub use context::{DerivedContext, EntryContribution, derive_context, visible_entries};
pub use engine::{
    CommitDecision, CommitOptions, Persistence, ReadTx, Session, SessionOptions, TouchKey, WriteTx,
};
pub use model::{
    CheckpointFn, CheckpointInfo, ContextEdit, ConversationDocPolicy, ConversationId,
    ConversationOwner, ConversationOwnership, ConversationParent, ConversationRecord,
    DocumentAddress, DocumentContent, DocumentCreate, DocumentId, DocumentPoint, DocumentRecord,
    DocumentScope, DocumentScopeKey, DocumentScopeKind, DocumentSpec, EntryDraft, EntryHead,
    EntryId, EntryRecord, LatestForkPolicy, ROOT_CONVERSATION_ID, RewindableForkPolicy, Seq,
    SessionError, StorageError, StorageRefusal, StoredDocument, SubmissionId, SubmissionRecord,
    SubmissionStatus, TaskId, TaskRecord, TaskStatus,
};
pub use storage::{
    CommitOutcome, ConversationQuery, Cursor, DocumentQuery, EntryQuery, MemoryStorage, Page,
    ScanOrder, Storage, StorageCounters, StorageWrite, SubmissionQuery, TaskQuery,
};
pub use watch::{CommitObservation, CommitPublication, DocumentWatch, WatchEnd, WatchFrame};
