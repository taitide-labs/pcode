//! Outbound storage contract with prefix-atomic multi-batch commits and cursor scans (`spec.md §10`).

mod memory;

pub use memory::MemoryStorage;

use serde::{Deserialize, Serialize};

use crate::{
    ConversationId, ConversationRecord, DocumentAddress, DocumentContent, DocumentCreate,
    DocumentId, DocumentPoint, DocumentScopeKey, EntryId, EntryRecord, Seq, StorageError,
    StorageRefusal, StoredDocument, SubmissionId, SubmissionRecord, SubmissionStatus, TaskId,
    TaskRecord, TaskStatus,
};

/// Scan ordering by globally monotonic record ID.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ScanOrder {
    /// Oldest ID first.
    #[default]
    Ascending,
    /// Newest ID first.
    Descending,
}

/// Opaque cursor for paginated ordered storage scans.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Cursor(pub u64);

/// One page of ordered scan results.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Page<T> {
    /// Returned items in requested scan order.
    pub items: Vec<T>,
    /// Cursor to resume scanning from, if more records exist.
    pub next: Option<Cursor>,
}

/// Filter parameters for scanning conversations.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ConversationQuery {
    /// Filter by owning task's conversation.
    pub owner_conversation_id: Option<ConversationId>,
    /// Filter by owning task ID.
    pub owner_task_id: Option<TaskId>,
    /// Scan ordering (default ascending).
    pub order: ScanOrder,
}

/// Filter parameters for scanning a conversation's entries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EntryQuery {
    /// Target conversation scope.
    pub conversation_id: ConversationId,
    /// Inclusive lower entry ID bound.
    pub min_entry_id: Option<EntryId>,
    /// Inclusive upper entry ID bound.
    pub max_entry_id: Option<EntryId>,
    /// Scan ordering (default descending per `spec.md §10`).
    pub order: ScanOrder,
}

/// Filter parameters for scanning tasks.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TaskQuery {
    /// Filter by conversation.
    pub conversation_id: Option<ConversationId>,
    /// Filter by task definition kind.
    pub kind: Option<String>,
    /// Filter by lifecycle status.
    pub status: Option<TaskStatus>,
    /// Filter by durable abort mark.
    pub abort_requested: Option<bool>,
    /// Filter by background boundary flag.
    pub background: Option<bool>,
    /// Scan ordering.
    pub order: ScanOrder,
}

/// Filter parameters for scanning submissions.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SubmissionQuery {
    /// Filter by conversation.
    pub conversation_id: Option<ConversationId>,
    /// Filter by submission status.
    pub status: Option<SubmissionStatus>,
    /// Scan ordering.
    pub order: ScanOrder,
}

/// Filter parameters for listing documents in a scope at a sequence point.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DocumentQuery {
    /// Target scope key.
    pub scope: DocumentScopeKey,
    /// Snapshot point (`Current` or historical `At(Seq)`).
    pub at: DocumentPoint,
    /// Optional document kind filter.
    pub kind: Option<String>,
}

/// Single atomic write action within a storage commit batch (`spec.md §10`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum StorageWrite {
    /// Create a new immutable conversation record.
    Conversation { value: ConversationRecord },
    /// Append a new immutable entry record.
    Entry { value: EntryRecord },
    /// Insert or replace a task record.
    Task { value: TaskRecord },
    /// Insert or replace a submission record.
    Submission { value: SubmissionRecord },
    /// Create a new document incarnation with an initial base checkpoint.
    DocumentCreate {
        record: DocumentCreate,
        content: DocumentContent,
    },
    /// Create a new document incarnation by copying a source document at a point in history.
    DocumentCopy {
        record: DocumentCreate,
        source_id: DocumentId,
        at: DocumentPoint,
    },
    /// Append a delta or base checkpoint to an existing live document incarnation.
    DocumentChange {
        id: DocumentId,
        content: DocumentContent,
    },
    /// Retire an existing live document incarnation.
    DocumentRetire { id: DocumentId },
}

/// Deterministic outcome of [`Storage::commit`] (`group-commit.md §3.1`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommitOutcome {
    /// Every batch in the call was persisted durably.
    Stored { stored: usize },
    /// Batches `0..stored` were persisted durably; batch `stored` was refused and stopped the call.
    Refused {
        stored: usize,
        refused: StorageRefusal,
    },
}

/// High-water marks returned by storage on session open so IDs are never reused (`session:INV-05`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StorageCounters {
    /// Highest committed sequence number, if any.
    pub last_seq: u64,
    /// Highest committed conversation ID.
    pub last_conversation_id: u64,
    /// Highest committed entry ID.
    pub last_entry_id: u64,
    /// Highest committed task ID.
    pub last_task_id: u64,
    /// Highest committed submission ID.
    pub last_submission_id: u64,
    /// Highest committed document ID.
    pub last_document_id: u64,
}

/// Outbound persistence contract implemented by Memory and SQLite backends.
pub trait Storage: Send + Sync {
    /// Persists `batches` in order with prefix-atomic refusal semantics, invoking `receive(index, seq)`
    /// synchronously for each durable batch once stored.
    fn commit(
        &self,
        batches: &[Vec<StorageWrite>],
        receive: &mut dyn FnMut(usize, Seq),
    ) -> Result<CommitOutcome, StorageError>;

    /// Looks up a conversation by ID.
    fn get_conversation(
        &self,
        id: ConversationId,
    ) -> Result<Option<ConversationRecord>, StorageError>;

    /// Scans conversations with optional owner filtering and cursor pagination.
    fn scan_conversations(
        &self,
        query: &ConversationQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Result<Page<ConversationRecord>, StorageError>;

    /// Looks up an entry by ID.
    fn get_entry(&self, id: EntryId) -> Result<Option<EntryRecord>, StorageError>;

    /// Returns the commit sequence number at which entry `id` was stored.
    fn get_entry_seq(&self, id: EntryId) -> Result<Option<Seq>, StorageError>;

    /// Scans entries within one conversation with cursor pagination.
    fn scan_entries(
        &self,
        query: &EntryQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Result<Page<EntryRecord>, StorageError>;

    /// Looks up a task by ID.
    fn get_task(&self, id: TaskId) -> Result<Option<TaskRecord>, StorageError>;

    /// Scans tasks matching `query` with cursor pagination.
    fn scan_tasks(
        &self,
        query: &TaskQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Result<Page<TaskRecord>, StorageError>;

    /// Looks up a submission by ID.
    fn get_submission(&self, id: SubmissionId) -> Result<Option<SubmissionRecord>, StorageError>;

    /// Looks up a submission by conversation-scoped idempotency request ID.
    fn get_submission_by_request_id(
        &self,
        conversation_id: ConversationId,
        request_id: &str,
    ) -> Result<Option<SubmissionRecord>, StorageError>;

    /// Scans submissions matching `query` with cursor pagination.
    fn scan_submissions(
        &self,
        query: &SubmissionQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Result<Page<SubmissionRecord>, StorageError>;

    /// Materializes a document incarnation by ID at `at`.
    fn get_document(
        &self,
        id: DocumentId,
        at: DocumentPoint,
    ) -> Result<Option<StoredDocument>, StorageError>;

    /// Finds the active document at `address` as of `at`.
    fn find_document_by_address(
        &self,
        address: &DocumentAddress,
        at: DocumentPoint,
    ) -> Result<Option<StoredDocument>, StorageError>;

    /// Lists documents in a scope at `at`.
    fn query_documents(&self, query: &DocumentQuery) -> Result<Vec<StoredDocument>, StorageError>;

    /// Returns the highest committed IDs and sequence number to initialize allocators on open.
    fn next_counters(&self) -> Result<StorageCounters, StorageError>;
}
