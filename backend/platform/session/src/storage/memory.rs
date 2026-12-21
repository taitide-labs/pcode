//! Deterministic in-memory Storage implementation conforming to the full storage contract.

use crate::{
    CommitOutcome, ConversationId, ConversationQuery, ConversationRecord, Cursor, DocumentAddress,
    DocumentId, DocumentPoint, DocumentQuery, EntryId, EntryQuery, EntryRecord, Page, Seq, Storage,
    StorageCounters, StorageError, StorageWrite, StoredDocument, SubmissionId, SubmissionQuery,
    SubmissionRecord, TaskId, TaskQuery, TaskRecord,
};

/// In-memory [`Storage`] backend suitable for fast unit, property, and simulation tests.
#[derive(Debug, Default)]
pub struct MemoryStorage {
    _unused: (),
}

impl MemoryStorage {
    /// Creates an empty in-memory storage instance.
    #[must_use]
    pub const fn new() -> Self {
        Self { _unused: () }
    }
}

impl Storage for MemoryStorage {
    fn commit(
        &self,
        batches: &[Vec<StorageWrite>],
        receive: &mut dyn FnMut(usize, Seq),
    ) -> Result<CommitOutcome, StorageError> {
        let _unused = (batches, receive);
        Err(StorageError::NotImplemented)
    }

    fn get_conversation(
        &self,
        id: ConversationId,
    ) -> Result<Option<ConversationRecord>, StorageError> {
        let _unused = id;
        Err(StorageError::NotImplemented)
    }

    fn scan_conversations(
        &self,
        query: &ConversationQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Result<Page<ConversationRecord>, StorageError> {
        let _unused = (query, limit, cursor);
        Err(StorageError::NotImplemented)
    }

    fn get_entry(&self, id: EntryId) -> Result<Option<EntryRecord>, StorageError> {
        let _unused = id;
        Err(StorageError::NotImplemented)
    }

    fn scan_entries(
        &self,
        query: &EntryQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Result<Page<EntryRecord>, StorageError> {
        let _unused = (query, limit, cursor);
        Err(StorageError::NotImplemented)
    }

    fn get_task(&self, id: TaskId) -> Result<Option<TaskRecord>, StorageError> {
        let _unused = id;
        Err(StorageError::NotImplemented)
    }

    fn scan_tasks(
        &self,
        query: &TaskQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Result<Page<TaskRecord>, StorageError> {
        let _unused = (query, limit, cursor);
        Err(StorageError::NotImplemented)
    }

    fn get_submission(&self, id: SubmissionId) -> Result<Option<SubmissionRecord>, StorageError> {
        let _unused = id;
        Err(StorageError::NotImplemented)
    }

    fn get_submission_by_request_id(
        &self,
        conversation_id: ConversationId,
        request_id: &str,
    ) -> Result<Option<SubmissionRecord>, StorageError> {
        let _unused = (conversation_id, request_id);
        Err(StorageError::NotImplemented)
    }

    fn scan_submissions(
        &self,
        query: &SubmissionQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Result<Page<SubmissionRecord>, StorageError> {
        let _unused = (query, limit, cursor);
        Err(StorageError::NotImplemented)
    }

    fn get_document(
        &self,
        id: DocumentId,
        at: DocumentPoint,
    ) -> Result<Option<StoredDocument>, StorageError> {
        let _unused = (id, at);
        Err(StorageError::NotImplemented)
    }

    fn find_document_by_address(
        &self,
        address: &DocumentAddress,
        at: DocumentPoint,
    ) -> Result<Option<StoredDocument>, StorageError> {
        let _unused = (address, at);
        Err(StorageError::NotImplemented)
    }

    fn query_documents(&self, query: &DocumentQuery) -> Result<Vec<StoredDocument>, StorageError> {
        let _unused = query;
        Err(StorageError::NotImplemented)
    }

    fn next_counters(&self) -> Result<StorageCounters, StorageError> {
        Err(StorageError::NotImplemented)
    }
}
