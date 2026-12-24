use pcode_durable_core::{
    CommitOutcome, ConversationId, ConversationQuery, ConversationRecord, Cursor, DocumentAddress,
    DocumentId, DocumentPoint, DocumentQuery, EntryId, EntryQuery, EntryRecord, Page, Seq, Storage,
    StorageCounters, StorageError, StorageRefusal, StorageWrite, StoredDocument, SubmissionId,
    SubmissionQuery, SubmissionRecord, TaskId, TaskQuery, TaskRecord,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

pub struct FaultInjectingStorage {
    inner: Arc<dyn Storage>,
    refuse_commits: AtomicUsize,
    fatal_commits: AtomicUsize,
    commit_count: AtomicUsize,
    crash_after_commits: AtomicUsize,
}

impl std::fmt::Debug for FaultInjectingStorage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FaultInjectingStorage")
            .field("commit_count", &self.commit_count.load(Ordering::SeqCst))
            .field(
                "crash_after_commits",
                &self.crash_after_commits.load(Ordering::SeqCst),
            )
            .finish_non_exhaustive()
    }
}

impl FaultInjectingStorage {
    #[must_use]
    pub fn new(inner: Arc<dyn Storage>) -> Self {
        Self {
            inner,
            refuse_commits: AtomicUsize::new(0),
            fatal_commits: AtomicUsize::new(0),
            commit_count: AtomicUsize::new(0),
            crash_after_commits: AtomicUsize::new(usize::MAX),
        }
    }

    pub fn refuse_next_commits(&self, count: usize) {
        self.refuse_commits.store(count, Ordering::SeqCst);
    }

    pub fn fail_next_commits_fatally(&self, count: usize) {
        self.fatal_commits.store(count, Ordering::SeqCst);
    }

    pub fn crash_after(&self, allowed_commits: usize) {
        self.crash_after_commits
            .store(allowed_commits, Ordering::SeqCst);
    }

    #[must_use]
    pub fn total_commits(&self) -> usize {
        self.commit_count.load(Ordering::SeqCst)
    }

    fn intercept_commit(&self) -> Result<Option<CommitOutcome>, StorageError> {
        if self
            .fatal_commits
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |v| v.checked_sub(1))
            .is_ok()
        {
            return Err(StorageError::Backend {
                detail: "injected fatal storage I/O failure".to_owned(),
            });
        }
        if self
            .refuse_commits
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |v| v.checked_sub(1))
            .is_ok()
        {
            return Ok(Some(CommitOutcome::Refused {
                stored: 0,
                refused: StorageRefusal::EmptyBatch,
            }));
        }
        let seq_idx = self.commit_count.fetch_add(1, Ordering::SeqCst);
        if seq_idx >= self.crash_after_commits.load(Ordering::SeqCst) {
            return Err(StorageError::Backend {
                detail: format!("simulated process crash at commit #{seq_idx}"),
            });
        }
        Ok(None)
    }
}

impl Storage for FaultInjectingStorage {
    fn commit(
        &self,
        batches: &[&[StorageWrite]],
        receive: &mut dyn FnMut(usize, Seq),
    ) -> Result<CommitOutcome, StorageError> {
        if let Some(outcome) = self.intercept_commit()? {
            return Ok(outcome);
        }
        self.inner.commit(batches, receive)
    }

    fn commit_validated(
        &self,
        batches: &[&[StorageWrite]],
        receive: &mut dyn FnMut(usize, Seq),
    ) -> Result<CommitOutcome, StorageError> {
        if let Some(outcome) = self.intercept_commit()? {
            return Ok(outcome);
        }
        self.inner.commit_validated(batches, receive)
    }

    fn get_conversation(
        &self,
        id: ConversationId,
    ) -> Result<Option<ConversationRecord>, StorageError> {
        self.inner.get_conversation(id)
    }

    fn scan_conversations(
        &self,
        query: &ConversationQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Result<Page<ConversationRecord>, StorageError> {
        self.inner.scan_conversations(query, limit, cursor)
    }

    fn get_entry(&self, id: EntryId) -> Result<Option<EntryRecord>, StorageError> {
        self.inner.get_entry(id)
    }

    fn get_entry_seq(&self, id: EntryId) -> Result<Option<Seq>, StorageError> {
        self.inner.get_entry_seq(id)
    }

    fn scan_entries(
        &self,
        query: &EntryQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Result<Page<EntryRecord>, StorageError> {
        self.inner.scan_entries(query, limit, cursor)
    }

    fn latest_active_head(
        &self,
        conversation_id: ConversationId,
    ) -> Result<Option<EntryId>, StorageError> {
        self.inner.latest_active_head(conversation_id)
    }

    fn get_task(&self, id: TaskId) -> Result<Option<TaskRecord>, StorageError> {
        self.inner.get_task(id)
    }

    fn scan_tasks(
        &self,
        query: &TaskQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Result<Page<TaskRecord>, StorageError> {
        self.inner.scan_tasks(query, limit, cursor)
    }

    fn get_submission(&self, id: SubmissionId) -> Result<Option<SubmissionRecord>, StorageError> {
        self.inner.get_submission(id)
    }

    fn get_submission_by_request_id(
        &self,
        conversation_id: ConversationId,
        request_id: &str,
    ) -> Result<Option<SubmissionRecord>, StorageError> {
        self.inner
            .get_submission_by_request_id(conversation_id, request_id)
    }

    fn scan_submissions(
        &self,
        query: &SubmissionQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Result<Page<SubmissionRecord>, StorageError> {
        self.inner.scan_submissions(query, limit, cursor)
    }

    fn get_document(
        &self,
        id: DocumentId,
        at: DocumentPoint,
    ) -> Result<Option<StoredDocument>, StorageError> {
        self.inner.get_document(id, at)
    }

    fn find_document_by_address(
        &self,
        address: &DocumentAddress,
        at: DocumentPoint,
    ) -> Result<Option<StoredDocument>, StorageError> {
        self.inner.find_document_by_address(address, at)
    }

    fn query_documents(&self, query: &DocumentQuery) -> Result<Vec<StoredDocument>, StorageError> {
        self.inner.query_documents(query)
    }

    fn next_counters(&self) -> Result<StorageCounters, StorageError> {
        self.inner.next_counters()
    }
}
