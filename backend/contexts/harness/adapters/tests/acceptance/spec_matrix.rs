#![expect(
    clippy::expect_used,
    reason = "adapter spec matrix tests fail loudly on unexpected setup or invariant errors"
)]

mod compaction_and_streaming;
mod dst_and_recovery;
mod extensions_and_depth_budget;
mod lifecycle_and_hooks;
mod prefix_and_prepare;

use crate::support::text_response;
use pcode_contracts_core::{BoxFuture, Cursor, Page};
use pcode_durable_core::{
    CommitOutcome, ConversationId, ConversationQuery, ConversationRecord, DocumentAddress,
    DocumentId, DocumentPoint, DocumentQuery, EntryId, EntryQuery, EntryRecord, Seq, Storage,
    StorageCounters, StorageError, StorageWrite, StoredDocument, SubmissionId, SubmissionQuery,
    SubmissionRecord, TaskId, TaskQuery, TaskRecord,
};
use pcode_extension::HarnessReport;
use pcode_harness_adapters::ModelRouter;
use pcode_model::{
    DeferredPollOutcome, ModelCallOptions, ModelInfo, ModelInputModality, ModelProvider,
    ModelProviderError, ModelRef, ModelRequest, ModelResponse, ModelStreamEvent, ModelStreamSink,
};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;

pub(super) fn bind_matrix_case(id: &str) {
    assert_ne!(id, "", "matrix case ID must be non-empty");
}

pub(super) struct CountingStorage {
    inner: Arc<dyn Storage>,
    reads: Arc<AtomicUsize>,
    entry_reads: Arc<AtomicUsize>,
}

impl CountingStorage {
    pub(super) fn new(inner: Arc<dyn Storage>) -> (Arc<Self>, Arc<AtomicUsize>) {
        let reads = Arc::new(AtomicUsize::new(0));
        let entry_reads = Arc::new(AtomicUsize::new(0));
        let wrapped = Arc::new(Self {
            inner,
            reads: Arc::clone(&reads),
            entry_reads,
        });
        (wrapped, reads)
    }

    pub(super) fn with_entry_counter(
        inner: Arc<dyn Storage>,
    ) -> (Arc<Self>, Arc<AtomicUsize>, Arc<AtomicUsize>) {
        let reads = Arc::new(AtomicUsize::new(0));
        let entry_reads = Arc::new(AtomicUsize::new(0));
        let wrapped = Arc::new(Self {
            inner,
            reads: Arc::clone(&reads),
            entry_reads: Arc::clone(&entry_reads),
        });
        (wrapped, reads, entry_reads)
    }

    fn bump(&self) {
        self.reads.fetch_add(1, Ordering::SeqCst);
    }

    fn bump_entry(&self) {
        self.reads.fetch_add(1, Ordering::SeqCst);
        self.entry_reads.fetch_add(1, Ordering::SeqCst);
    }
}

impl Storage for CountingStorage {
    fn commit(
        &self,
        batches: &[&[StorageWrite]],
        receive: &mut dyn FnMut(usize, Seq),
    ) -> Result<CommitOutcome, StorageError> {
        self.inner.commit(batches, receive)
    }

    fn commit_validated(
        &self,
        batches: &[&[StorageWrite]],
        receive: &mut dyn FnMut(usize, Seq),
    ) -> Result<CommitOutcome, StorageError> {
        self.inner.commit_validated(batches, receive)
    }

    fn get_conversation(
        &self,
        id: ConversationId,
    ) -> Result<Option<ConversationRecord>, StorageError> {
        self.bump();
        self.inner.get_conversation(id)
    }

    fn scan_conversations(
        &self,
        query: &ConversationQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Result<Page<ConversationRecord>, StorageError> {
        self.bump();
        self.inner.scan_conversations(query, limit, cursor)
    }

    fn get_entry(&self, id: EntryId) -> Result<Option<EntryRecord>, StorageError> {
        self.bump_entry();
        self.inner.get_entry(id)
    }

    fn get_entry_seq(&self, id: EntryId) -> Result<Option<Seq>, StorageError> {
        self.bump_entry();
        self.inner.get_entry_seq(id)
    }

    fn scan_entries(
        &self,
        query: &EntryQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Result<Page<EntryRecord>, StorageError> {
        self.bump_entry();
        self.inner.scan_entries(query, limit, cursor)
    }

    fn get_task(&self, id: TaskId) -> Result<Option<TaskRecord>, StorageError> {
        self.bump();
        self.inner.get_task(id)
    }

    fn scan_tasks(
        &self,
        query: &TaskQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Result<Page<TaskRecord>, StorageError> {
        self.bump();
        self.inner.scan_tasks(query, limit, cursor)
    }

    fn get_submission(&self, id: SubmissionId) -> Result<Option<SubmissionRecord>, StorageError> {
        self.bump();
        self.inner.get_submission(id)
    }

    fn get_submission_by_request_id(
        &self,
        conversation_id: ConversationId,
        request_id: &str,
    ) -> Result<Option<SubmissionRecord>, StorageError> {
        self.bump();
        self.inner
            .get_submission_by_request_id(conversation_id, request_id)
    }

    fn scan_submissions(
        &self,
        query: &SubmissionQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Result<Page<SubmissionRecord>, StorageError> {
        self.bump();
        self.inner.scan_submissions(query, limit, cursor)
    }

    fn get_document(
        &self,
        id: DocumentId,
        at: DocumentPoint,
    ) -> Result<Option<StoredDocument>, StorageError> {
        self.bump();
        self.inner.get_document(id, at)
    }

    fn find_document_by_address(
        &self,
        address: &DocumentAddress,
        at: DocumentPoint,
    ) -> Result<Option<StoredDocument>, StorageError> {
        self.bump();
        self.inner.find_document_by_address(address, at)
    }

    fn query_documents(&self, query: &DocumentQuery) -> Result<Vec<StoredDocument>, StorageError> {
        self.bump();
        self.inner.query_documents(query)
    }

    fn next_counters(&self) -> Result<StorageCounters, StorageError> {
        self.bump();
        self.inner.next_counters()
    }
}

pub(super) struct StrictReporter {
    reports: Arc<Mutex<Vec<HarnessReport>>>,
    allow: Arc<dyn Fn(&HarnessReport) -> bool + Send + Sync>,
}

impl StrictReporter {
    pub(super) fn strict() -> Self {
        Self {
            reports: Arc::new(Mutex::new(Vec::new())),
            allow: Arc::new(|_| false),
        }
    }

    pub(super) fn allowing(pred: impl Fn(&HarnessReport) -> bool + Send + Sync + 'static) -> Self {
        Self {
            reports: Arc::new(Mutex::new(Vec::new())),
            allow: Arc::new(pred),
        }
    }

    pub(super) fn callback(&self) -> Arc<dyn Fn(HarnessReport) + Send + Sync> {
        let reports = Arc::clone(&self.reports);
        Arc::new(move |report| {
            if let Ok(mut g) = reports.lock() {
                g.push(report);
            }
        })
    }

    pub(super) fn snapshot(&self) -> Vec<HarnessReport> {
        self.reports.lock().map_or_default(|g| g.clone())
    }
}

impl Drop for StrictReporter {
    fn drop(&mut self) {
        if std::thread::panicking() {
            return;
        }
        let reports = self.snapshot();
        let unexpected: Vec<HarnessReport> =
            reports.into_iter().filter(|r| !(self.allow)(r)).collect();
        assert!(
            unexpected.is_empty(),
            "StrictReporter observed unexpected harness reports: {unexpected:?}"
        );
    }
}

pub(super) enum ScriptedBehavior {
    Respond(Result<ModelResponse, ModelProviderError>),
    StreamChunks {
        chunks: Vec<ModelStreamEvent>,
        final_response: ModelResponse,
        reads: Arc<AtomicUsize>,
        delta_reads: Arc<AtomicUsize>,
    },
    PanicAfterGate {
        entered: Arc<Notify>,
        gate: Arc<Notify>,
        message: &'static str,
    },
    WaitForCancel {
        entered: Arc<Notify>,
        saw_cancel: Arc<AtomicBool>,
    },
}

pub(super) struct ScriptedProvider {
    queue: Mutex<VecDeque<ScriptedBehavior>>,
    requests: Mutex<Vec<ModelRequest>>,
    context_window: usize,
}

impl ScriptedProvider {
    pub(super) fn new(context_window: usize) -> Arc<Self> {
        Arc::new(Self {
            queue: Mutex::new(VecDeque::new()),
            requests: Mutex::new(Vec::new()),
            context_window,
        })
    }

    pub(super) fn push(&self, behavior: ScriptedBehavior) {
        if let Ok(mut q) = self.queue.lock() {
            q.push_back(behavior);
        }
    }

    pub(super) fn push_response(&self, resp: Result<ModelResponse, ModelProviderError>) {
        self.push(ScriptedBehavior::Respond(resp));
    }

    pub(super) fn recorded_requests(&self) -> Vec<ModelRequest> {
        self.requests.lock().map_or_default(|g| g.clone())
    }
}

#[expect(
    clippy::panic,
    reason = "intentionally panics inside scripted ModelProvider to simulate scheduler Faulted recovery"
)]
fn inject_provider_panic(message: &'static str) -> ! {
    panic!("{message}");
}

fn stamp_response_identity(
    res: Result<ModelResponse, ModelProviderError>,
    model: &ModelRef,
) -> Result<ModelResponse, ModelProviderError> {
    res.map(|mut resp| {
        if resp.message.api.is_empty() {
            "scripted".clone_into(&mut resp.message.api);
        }
        if resp.message.provider.is_empty() {
            model.provider().clone_into(&mut resp.message.provider);
        }
        if resp.message.model.is_empty() {
            model.model_id().clone_into(&mut resp.message.model);
        }
        resp
    })
}

impl ModelProvider for ScriptedProvider {
    fn model_info(&self, model_id: &str) -> Option<ModelInfo> {
        Some(ModelInfo {
            api: "scripted".to_owned(),
            provider: "default".to_owned(),
            model_id: model_id.to_owned(),
            context_window: self.context_window,
            max_output_tokens: 4_096,
            supports_reasoning: true,
            input_modalities: vec![ModelInputModality::Text],
        })
    }

    fn complete<'a>(
        &'a self,
        request: &'a ModelRequest,
        options: &'a ModelCallOptions,
    ) -> BoxFuture<'a, Result<ModelResponse, ModelProviderError>> {
        if let Ok(mut r) = self.requests.lock() {
            r.push(request.clone());
        }
        let model = request.model.clone();
        let cancel = options.cancel.clone();
        let behavior = self.queue.lock().ok().and_then(|mut q| q.pop_front());
        Box::pin(async move {
            match behavior {
                Some(ScriptedBehavior::Respond(res)) => stamp_response_identity(res, &model),
                Some(ScriptedBehavior::StreamChunks { final_response, .. }) => {
                    stamp_response_identity(Ok(final_response), &model)
                }
                Some(ScriptedBehavior::PanicAfterGate {
                    entered,
                    gate,
                    message,
                }) => {
                    entered.notify_waiters();
                    gate.notified().await;
                    inject_provider_panic(message);
                }
                Some(ScriptedBehavior::WaitForCancel {
                    entered,
                    saw_cancel,
                }) => {
                    entered.notify_waiters();
                    cancel.cancelled().await;
                    saw_cancel.store(true, Ordering::SeqCst);
                    Err(ModelProviderError::Cancelled)
                }
                None => {
                    stamp_response_identity(Ok(text_response("default scripted reply")), &model)
                }
            }
        })
    }

    fn complete_streaming<'a>(
        &'a self,
        request: &'a ModelRequest,
        options: &'a ModelCallOptions,
        sink: ModelStreamSink,
    ) -> BoxFuture<'a, Result<ModelResponse, ModelProviderError>> {
        if let Ok(mut r) = self.requests.lock() {
            r.push(request.clone());
        }
        let model = request.model.clone();
        let cancel = options.cancel.clone();
        let behavior = self.queue.lock().ok().and_then(|mut q| q.pop_front());
        Box::pin(async move {
            match behavior {
                Some(ScriptedBehavior::StreamChunks {
                    chunks,
                    final_response,
                    reads,
                    delta_reads,
                }) => {
                    let mut iter = chunks.into_iter();
                    if let Some(warmup) = iter.next() {
                        sink(warmup).await;
                    }
                    reads.store(0, Ordering::SeqCst);
                    for ev in iter {
                        sink(ev).await;
                    }
                    delta_reads.store(reads.load(Ordering::SeqCst), Ordering::SeqCst);
                    stamp_response_identity(Ok(final_response), &model)
                }
                Some(ScriptedBehavior::Respond(res)) => stamp_response_identity(res, &model),
                Some(ScriptedBehavior::PanicAfterGate {
                    entered,
                    gate,
                    message,
                }) => {
                    entered.notify_waiters();
                    gate.notified().await;
                    inject_provider_panic(message);
                }
                Some(ScriptedBehavior::WaitForCancel {
                    entered,
                    saw_cancel,
                }) => {
                    entered.notify_waiters();
                    cancel.cancelled().await;
                    saw_cancel.store(true, Ordering::SeqCst);
                    Err(ModelProviderError::Cancelled)
                }
                None => {
                    stamp_response_identity(Ok(text_response("default scripted reply")), &model)
                }
            }
        })
    }

    fn fetch_deferred<'a>(
        &'a self,
        _handle: &'a pcode_harness_domain::DeferredHandle,
        _options: &'a ModelCallOptions,
    ) -> BoxFuture<'a, Result<DeferredPollOutcome, ModelProviderError>> {
        Box::pin(async { Err(ModelProviderError::unsupported("no deferred")) })
    }
}

pub(super) fn router_with(provider: Arc<ScriptedProvider>) -> ModelRouter {
    let router = ModelRouter::new();
    let _prev = router
        .register("default", provider)
        .expect("register default provider");
    router
}
