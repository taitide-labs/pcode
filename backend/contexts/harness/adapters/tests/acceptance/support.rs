//! Shared black-box acceptance test DSL, Global Invariant Oracle, and fault/crash storage decorators.

#![expect(
    clippy::expect_used,
    reason = "black-box acceptance test helpers fail loudly on unexpected setup errors"
)]

use pcode_backend_core::{Clock, SimClock};
use pcode_delta::JsonValue;
use pcode_harness_adapters::{FakeModelProvider, Harness};
use pcode_harness_domain::{
    AssistantStopReason, DOC_INBOX, DOC_LIVE, InboxState, LiveState, ModelToolCall,
};
use pcode_harness_features::{ModelProvider, ModelResponse, ModelUsage};
use pcode_harness_public::{
    ConversationWindow, HarnessSettings, OnAbortPolicy, SubmitDraft, WhenBusy, WhenIdle,
};
use pcode_session::{
    CommitOutcome, ConversationId, ConversationQuery, ConversationRecord, Cursor, DocumentAddress,
    DocumentId, DocumentPoint, DocumentQuery, EntryId, EntryQuery, EntryRecord, MemoryStorage,
    Page, Seq, Storage, StorageCounters, StorageError, StorageRefusal, StorageWrite,
    StoredDocument, SubmissionId, SubmissionQuery, SubmissionRecord, SubmissionStatus, TaskId,
    TaskQuery, TaskRecord, TaskStatus,
};
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

pub struct TestEnv {
    pub harness: Harness,
    pub provider: Arc<FakeModelProvider>,
    pub clock: Arc<SimClock>,
}

pub fn open_memory_env(settings: HarnessSettings) -> TestEnv {
    let storage: Arc<dyn Storage> = Arc::new(MemoryStorage::new());
    let clock = Arc::new(SimClock::new(10_000));
    let provider = Arc::new(FakeModelProvider::new());
    let harness = Harness::open(
        storage,
        Arc::clone(&clock) as Arc<dyn Clock>,
        Arc::clone(&provider) as Arc<dyn ModelProvider>,
        settings,
    )
    .expect("open memory harness");
    TestEnv {
        harness,
        provider,
        clock,
    }
}

pub fn text_response(content: &str) -> ModelResponse {
    ModelResponse {
        content: content.to_owned(),
        tool_calls: Vec::new(),
        stop_reason: AssistantStopReason::Stop,
        usage: ModelUsage {
            input_tokens: 12,
            output_tokens: 6,
        },
        deferred_handle: None,
    }
}

pub fn tool_response(calls: Vec<ModelToolCall>) -> ModelResponse {
    ModelResponse {
        content: String::new(),
        tool_calls: calls,
        stop_reason: AssistantStopReason::ToolUse,
        usage: ModelUsage {
            input_tokens: 15,
            output_tokens: 8,
        },
        deferred_handle: None,
    }
}

pub fn input_draft(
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

pub async fn read_live_state(harness: &Harness, cid: ConversationId) -> LiveState {
    let view = harness
        .conversation_view(cid, ConversationWindow::default())
        .await
        .expect("query conversation view");
    let obj = view
        .docs
        .get(DOC_LIVE)
        .expect("pcode.live document present in view");
    serde_json::from_value(JsonValue::Object(obj.clone())).expect("decode pcode.live")
}

/// Global Invariant Oracle executed at the end of acceptance scenarios to catch collateral state
/// corruption across entries, live projection, inbox submissions, and derived context.
pub async fn assert_harness_invariants(harness: &Harness, cid: ConversationId) {
    let view = harness
        .conversation_view(cid, ConversationWindow::default())
        .await
        .expect("oracle: query conversation view");

    let mut prev_eid: Option<u64> = None;
    for entry in &view.entries {
        if let Some(prev) = prev_eid {
            assert!(
                entry.id.get() > prev,
                "entry IDs must be strictly increasing: {prev} -> {}",
                entry.id.get()
            );
        }
        prev_eid = Some(entry.id.get());
    }

    if let Some(live_obj) = view.docs.get(DOC_LIVE) {
        let live: LiveState = serde_json::from_value(JsonValue::Object(live_obj.clone()))
            .expect("oracle: decode pcode.live");
        if let Some(run) = &live.run {
            let task = harness
                .session()
                .get_task_published(run.task_id)
                .await
                .expect("oracle: get generation task");
            assert!(
                task.is_some_and(|t| t.status != TaskStatus::Terminal),
                "pcode.live.run references a missing or terminal generation task"
            );
        }
        for comp in &live.compactions {
            let task = harness
                .session()
                .get_task_published(comp.task_id)
                .await
                .expect("oracle: get compaction task");
            assert!(
                task.is_some_and(|t| t.status != TaskStatus::Terminal),
                "pcode.live.compactions references a missing or terminal task"
            );
        }
    }

    if let Some(inbox_obj) = view.docs.get(DOC_INBOX) {
        let inbox: InboxState = serde_json::from_value(JsonValue::Object(inbox_obj.clone()))
            .expect("oracle: decode pcode.inbox");
        for item in &inbox.items {
            let sub = harness
                .session()
                .get_submission(item.submission_id())
                .await
                .expect("oracle: get inbox submission")
                .expect("oracle: inbox item references missing submission");
            assert_eq!(
                sub.status,
                SubmissionStatus::Queued,
                "every item in pcode.inbox must correspond to a Queued submission"
            );
        }
    }

    let ctx = harness
        .context(cid, None)
        .await
        .expect("oracle: derive context");
    let mut seen_call_ids = BTreeSet::new();
    for msg in &ctx.messages {
        if msg.get("role").and_then(JsonValue::as_str) == Some("assistant")
            && let Some(calls) = msg.get("toolCalls").and_then(JsonValue::as_array)
        {
            for call in calls {
                if let Some(id) = call.get("id").and_then(JsonValue::as_str) {
                    let _ = seen_call_ids.insert(id.to_owned());
                }
            }
        }
        if msg.get("role").and_then(JsonValue::as_str) == Some("toolResult")
            && let Some(call_id) = msg.get("toolCallId").and_then(JsonValue::as_str)
        {
            assert!(
                seen_call_ids.contains(call_id),
                "orphan toolResult found in derived context without preceding assistant toolCall: {call_id}"
            );
        }
    }
}

/// Storage decorator supporting refusal/fatal fault injection and deterministic crash-at-commit.
pub struct FaultInjectingStorage {
    inner: Arc<dyn Storage>,
    refuse_commits: AtomicUsize,
    fatal_commits: AtomicUsize,
    commit_count: AtomicUsize,
    crash_after_commits: AtomicUsize,
}

impl FaultInjectingStorage {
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

    #[expect(dead_code, reason = "used by fatal storage fault scenarios")]
    pub fn fail_next_commits_fatally(&self, count: usize) {
        self.fatal_commits.store(count, Ordering::SeqCst);
    }

    pub fn crash_after(&self, allowed_commits: usize) {
        self.crash_after_commits
            .store(allowed_commits, Ordering::SeqCst);
    }

    pub fn total_commits(&self) -> usize {
        self.commit_count.load(Ordering::SeqCst)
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
        let seq_idx = self.commit_count.fetch_add(1, Ordering::SeqCst);
        if seq_idx >= self.crash_after_commits.load(Ordering::SeqCst) {
            return Err(StorageError::Backend {
                detail: format!("simulated process crash at commit #{seq_idx}"),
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
