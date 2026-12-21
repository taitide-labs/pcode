//! Shared test fixtures: Harness factory, scripted response builders, and [`FaultInjectingStorage`].

use crate::{FakeModelProvider, Harness};
use pcode_backend_core::{Clock, SimClock};
use pcode_harness_domain::{AssistantStopReason, ModelToolCall};
use pcode_harness_features::{ModelProvider, ModelResponse, ModelUsage};
use pcode_harness_public::{HarnessSettings, OnAbortPolicy, SubmitDraft, WhenBusy, WhenIdle};
use pcode_session::{
    CommitOutcome, ConversationId, ConversationQuery, ConversationRecord, Cursor, DocumentAddress,
    DocumentId, DocumentPoint, DocumentQuery, EntryId, EntryQuery, EntryRecord, MemoryStorage,
    Page, Seq, Storage, StorageCounters, StorageError, StorageRefusal, StorageWrite,
    StoredDocument, SubmissionId, SubmissionQuery, SubmissionRecord, TaskId, TaskQuery, TaskRecord,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

pub(super) struct TestEnv {
    pub(super) harness: Harness,
    pub(super) provider: Arc<FakeModelProvider>,
    pub(super) clock: Arc<SimClock>,
}

pub(super) fn open_memory_env(settings: HarnessSettings) -> TestEnv {
    let storage: Arc<dyn Storage> = Arc::new(MemoryStorage::new());
    let clock = Arc::new(SimClock::new(10_000));
    let provider = Arc::new(FakeModelProvider::new());
    let harness = Harness::open(
        storage,
        Arc::clone(&clock) as Arc<dyn Clock>,
        Arc::clone(&provider) as Arc<dyn ModelProvider>,
        settings,
    )
    .unwrap_or_else(|e| panic!("failed to open test harness: {e}"));
    TestEnv {
        harness,
        provider,
        clock,
    }
}

pub(super) fn text_response(content: &str) -> ModelResponse {
    ModelResponse {
        content: content.to_owned(),
        tool_calls: Vec::new(),
        stop_reason: AssistantStopReason::Stop,
        usage: ModelUsage {
            input_tokens: 12,
            output_tokens: 6,
        },
    }
}

pub(super) fn tool_response(calls: Vec<ModelToolCall>) -> ModelResponse {
    ModelResponse {
        content: String::new(),
        tool_calls: calls,
        stop_reason: AssistantStopReason::ToolUse,
        usage: ModelUsage {
            input_tokens: 15,
            output_tokens: 8,
        },
    }
}

pub(super) fn input_draft(
    content: &str,
    request_id: Option<&str>,
    when_busy: WhenBusy,
    on_abort: OnAbortPolicy,
) -> SubmitDraft {
    SubmitDraft::Input {
        content: content.to_owned(),
        request_id: request_id.map(str::to_owned),
        when_busy,
        when_idle: WhenIdle::Start,
        on_abort,
        entry_kind: None,
        entry_data: None,
        notify: None,
    }
}

/// Storage decorator that fails the next `fail_commits` calls to [`Storage::commit`].
pub(super) struct FaultInjectingStorage {
    inner: Arc<dyn Storage>,
    refuse_commits: AtomicUsize,
    fatal_commits: AtomicUsize,
}

impl FaultInjectingStorage {
    pub(super) fn new(inner: Arc<dyn Storage>) -> Self {
        Self {
            inner,
            refuse_commits: AtomicUsize::new(0),
            fatal_commits: AtomicUsize::new(0),
        }
    }

    pub(super) fn refuse_next_commits(&self, count: usize) {
        self.refuse_commits.store(count, Ordering::SeqCst);
    }

    pub(super) fn fail_next_commits_fatally(&self, count: usize) {
        self.fatal_commits.store(count, Ordering::SeqCst);
    }
}

impl Storage for FaultInjectingStorage {
    fn commit(
        &self,
        batches: &[Vec<StorageWrite>],
        receive: &mut dyn FnMut(usize, Seq),
    ) -> Result<CommitOutcome, StorageError> {
        let fatal = self.fatal_commits.load(Ordering::SeqCst);
        if fatal > 0
            && self
                .fatal_commits
                .compare_exchange(fatal, fatal - 1, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
        {
            return Err(StorageError::Backend {
                detail: "injected fatal storage I/O failure".to_owned(),
            });
        }
        let refuse = self.refuse_commits.load(Ordering::SeqCst);
        if refuse > 0
            && self
                .refuse_commits
                .compare_exchange(refuse, refuse - 1, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
        {
            return Ok(CommitOutcome::Refused {
                stored: 0,
                refused: StorageRefusal::EmptyBatch,
            });
        }
        self.inner.commit(batches, receive)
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
