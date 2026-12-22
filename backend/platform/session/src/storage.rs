mod memory;

pub use memory::MemoryStorage;

use serde::{Deserialize, Serialize};

use crate::{
    ConversationId, ConversationRecord, DocumentAddress, DocumentContent, DocumentCreate,
    DocumentId, DocumentPoint, DocumentScopeKey, EntryId, EntryRecord, Seq, StorageError,
    StorageRefusal, StoredDocument, SubmissionId, SubmissionRecord, SubmissionStatus, TaskId,
    TaskRecord, TaskStatus,
};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ScanOrder {
    #[default]
    Ascending,
    Descending,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Cursor(pub u64);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Page<T> {
    pub items: Vec<T>,
    pub next: Option<Cursor>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ConversationQuery {
    pub owner_conversation_id: Option<ConversationId>,
    pub owner_task_id: Option<TaskId>,
    pub order: ScanOrder,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EntryQuery {
    pub conversation_id: ConversationId,
    pub min_entry_id: Option<EntryId>,
    pub max_entry_id: Option<EntryId>,
    pub order: ScanOrder,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TaskQuery {
    pub conversation_id: Option<ConversationId>,
    pub kind: Option<String>,
    pub status: Option<TaskStatus>,
    pub abort_requested: Option<bool>,
    pub background: Option<bool>,
    pub order: ScanOrder,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SubmissionQuery {
    pub conversation_id: Option<ConversationId>,
    pub status: Option<SubmissionStatus>,
    pub order: ScanOrder,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DocumentQuery {
    pub scope: DocumentScopeKey,
    pub at: DocumentPoint,
    pub kind: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum StorageWrite {
    Conversation {
        value: ConversationRecord,
    },
    Entry {
        value: EntryRecord,
    },
    Task {
        value: TaskRecord,
    },
    Submission {
        value: SubmissionRecord,
    },
    DocumentCreate {
        record: DocumentCreate,
        content: DocumentContent,
    },
    DocumentCopy {
        record: DocumentCreate,
        source_id: DocumentId,
        at: DocumentPoint,
    },
    DocumentChange {
        id: DocumentId,
        content: DocumentContent,
    },
    DocumentRetire {
        id: DocumentId,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommitOutcome {
    Stored {
        stored: usize,
    },
    Refused {
        stored: usize,
        refused: StorageRefusal,
    },
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StorageCounters {
    pub last_seq: u64,
    pub last_conversation_id: u64,
    pub last_entry_id: u64,
    pub last_task_id: u64,
    pub last_submission_id: u64,
    pub last_document_id: u64,
}

pub trait Storage: Send + Sync {
    fn commit(
        &self,
        batches: &[Vec<StorageWrite>],
        receive: &mut dyn FnMut(usize, Seq),
    ) -> Result<CommitOutcome, StorageError>;

    fn get_conversation(
        &self,
        id: ConversationId,
    ) -> Result<Option<ConversationRecord>, StorageError>;

    fn scan_conversations(
        &self,
        query: &ConversationQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Result<Page<ConversationRecord>, StorageError>;

    fn get_entry(&self, id: EntryId) -> Result<Option<EntryRecord>, StorageError>;

    fn get_entry_seq(&self, id: EntryId) -> Result<Option<Seq>, StorageError>;

    fn scan_entries(
        &self,
        query: &EntryQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Result<Page<EntryRecord>, StorageError>;

    fn get_task(&self, id: TaskId) -> Result<Option<TaskRecord>, StorageError>;

    fn scan_tasks(
        &self,
        query: &TaskQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Result<Page<TaskRecord>, StorageError>;

    fn get_submission(&self, id: SubmissionId) -> Result<Option<SubmissionRecord>, StorageError>;

    fn get_submission_by_request_id(
        &self,
        conversation_id: ConversationId,
        request_id: &str,
    ) -> Result<Option<SubmissionRecord>, StorageError>;

    fn scan_submissions(
        &self,
        query: &SubmissionQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Result<Page<SubmissionRecord>, StorageError>;

    fn get_document(
        &self,
        id: DocumentId,
        at: DocumentPoint,
    ) -> Result<Option<StoredDocument>, StorageError>;

    fn find_document_by_address(
        &self,
        address: &DocumentAddress,
        at: DocumentPoint,
    ) -> Result<Option<StoredDocument>, StorageError>;

    fn query_documents(&self, query: &DocumentQuery) -> Result<Vec<StoredDocument>, StorageError>;

    fn next_counters(&self) -> Result<StorageCounters, StorageError>;
}
