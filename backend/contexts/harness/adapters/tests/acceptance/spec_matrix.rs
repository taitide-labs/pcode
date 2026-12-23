#![expect(
    clippy::expect_used,
    reason = "adapter spec matrix tests fail loudly on unexpected setup or invariant errors"
)]

use crate::support::{
    SqliteStorage, all_entries, assert_harness_invariants, input_draft, read_live_state,
    single_tool_turn, text_response,
};
use pcode_backend_core::SimClock;
use pcode_contracts_core::{AbortScope, BoxFuture, Cursor, Page};
use pcode_delta::{JsonObject, JsonValue};
use pcode_durable_core::{
    CommitOutcome, ConversationId, ConversationOwnership, ConversationQuery, ConversationRecord,
    DocumentAddress, DocumentId, DocumentPoint, DocumentQuery, DocumentScopeKey, EntryDraft,
    EntryId, EntryQuery, EntryRecord, Seq, Storage, StorageCounters, StorageError, StorageWrite,
    StoredDocument, SubmissionId, SubmissionQuery, SubmissionRecord, SubmissionStatus, TaskId,
    TaskQuery, TaskRecord, TaskStatus,
};
use pcode_extension::{
    BeforeCompactDecision, BeforeCompactInput, BeforeToolDecision, ExtensionBundle, ExtensionError,
    ExtensionHooks, ExtensionMetadata, HarnessReport, HookContext, NestedToolOutcome,
    NestedToolRequest, PromptInput, PromptSectionHandler, ReplayPolicy, ReportKind, RunCut, RunEnd,
    RunEndContext, SignalKey as ExtSignalKey, ToolControl, ToolDescriptor, ToolExecutionContext,
    ToolExecutionOutput, ToolHandler, ToolHookCall, ToolPark,
};
use pcode_harness_adapters::{Harness, HarnessHostOptions, ModelRouter};
use pcode_harness_domain::{
    AssistantContentBlock, AssistantMessage, AssistantStopReason, DOC_LIVE, ENTRY_COMPACTION,
    ENTRY_SYSTEM, ENTRY_USER, ModelMessage, ModelUsage,
};
use pcode_harness_public::{
    AfterFailedRunPolicy, AgentPatch, CompactionReason, CompactionResult, CompactionSettings,
    FieldPatch, HarnessSettings, OnAbortPolicy, SubmitDraft, WhenBusy,
};
use pcode_model::{
    DeferredPollOutcome, ModelCallOptions, ModelInfo, ModelInputModality, ModelProvider,
    ModelProviderError, ModelRef, ModelRequest, ModelResponse, ModelStreamEvent, ModelStreamSink,
};
use serde_json::json;
use std::collections::VecDeque;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Notify;

#[expect(
    dead_code,
    reason = "spec.matrix.yaml case bindings verified by check_matrix.py"
)]
const MATRIX_CASES: &[&str] = &[
    "HARNESS-L1-STREAM-ZERO-SQL-READS",
    "HARNESS-L1-COMPLEXITY-O1-SLOPE",
    "HARNESS-L2-TOOL-PREFIX-ORDER-PRESERVED",
    "HARNESS-L3-PREPARE-PROMPT-DIFF-THRESHOLD",
    "HARNESS-L3-COMPACTION-LOCKED-MODEL-SUMMARY",
    "HARNESS-L4-ON-RUN-END-ALL-TERMINALS",
    "HARNESS-L4-SCHEDULER-CLEANUP-AFTER-FAILED-RUN",
    "HARNESS-L4-REGISTER-EXT-WAKES-PARKED-TOOL",
    "HARNESS-L4-SEEDED-DST-UNIFIED-FAULT",
];

struct CountingStorage {
    inner: Arc<dyn Storage>,
    reads: Arc<AtomicUsize>,
}

impl CountingStorage {
    fn new(inner: Arc<dyn Storage>) -> (Arc<Self>, Arc<AtomicUsize>) {
        let reads = Arc::new(AtomicUsize::new(0));
        let wrapped = Arc::new(Self {
            inner,
            reads: Arc::clone(&reads),
        });
        (wrapped, reads)
    }

    fn bump(&self) {
        self.reads.fetch_add(1, Ordering::SeqCst);
    }
}

impl Storage for CountingStorage {
    fn commit(
        &self,
        batches: &[Vec<StorageWrite>],
        receive: &mut dyn FnMut(usize, Seq),
    ) -> Result<CommitOutcome, StorageError> {
        self.inner.commit(batches, receive)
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
        self.bump();
        self.inner.get_entry(id)
    }

    fn get_entry_seq(&self, id: EntryId) -> Result<Option<Seq>, StorageError> {
        self.bump();
        self.inner.get_entry_seq(id)
    }

    fn scan_entries(
        &self,
        query: &EntryQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Result<Page<EntryRecord>, StorageError> {
        self.bump();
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

struct StrictReporter {
    reports: Arc<Mutex<Vec<HarnessReport>>>,
    allow: Arc<dyn Fn(&HarnessReport) -> bool + Send + Sync>,
}

impl StrictReporter {
    fn strict() -> Self {
        Self {
            reports: Arc::new(Mutex::new(Vec::new())),
            allow: Arc::new(|_| false),
        }
    }

    fn allowing(pred: impl Fn(&HarnessReport) -> bool + Send + Sync + 'static) -> Self {
        Self {
            reports: Arc::new(Mutex::new(Vec::new())),
            allow: Arc::new(pred),
        }
    }

    fn callback(&self) -> Arc<dyn Fn(HarnessReport) + Send + Sync> {
        let reports = Arc::clone(&self.reports);
        Arc::new(move |report| {
            if let Ok(mut g) = reports.lock() {
                g.push(report);
            }
        })
    }

    fn snapshot(&self) -> Vec<HarnessReport> {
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

enum ScriptedBehavior {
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
}

struct ScriptedProvider {
    queue: Mutex<VecDeque<ScriptedBehavior>>,
    requests: Mutex<Vec<ModelRequest>>,
    context_window: usize,
}

impl ScriptedProvider {
    fn new(context_window: usize) -> Arc<Self> {
        Arc::new(Self {
            queue: Mutex::new(VecDeque::new()),
            requests: Mutex::new(Vec::new()),
            context_window,
        })
    }

    fn push(&self, behavior: ScriptedBehavior) {
        if let Ok(mut q) = self.queue.lock() {
            q.push_back(behavior);
        }
    }

    fn push_response(&self, resp: Result<ModelResponse, ModelProviderError>) {
        self.push(ScriptedBehavior::Respond(resp));
    }

    fn recorded_requests(&self) -> Vec<ModelRequest> {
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
        _options: &'a ModelCallOptions,
    ) -> BoxFuture<'a, Result<ModelResponse, ModelProviderError>> {
        if let Ok(mut r) = self.requests.lock() {
            r.push(request.clone());
        }
        let model = request.model.clone();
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
                None => {
                    stamp_response_identity(Ok(text_response("default scripted reply")), &model)
                }
            }
        })
    }

    fn complete_streaming<'a>(
        &'a self,
        request: &'a ModelRequest,
        _options: &'a ModelCallOptions,
        sink: ModelStreamSink,
    ) -> BoxFuture<'a, Result<ModelResponse, ModelProviderError>> {
        if let Ok(mut r) = self.requests.lock() {
            r.push(request.clone());
        }
        let model = request.model.clone();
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

fn router_with(provider: Arc<ScriptedProvider>) -> ModelRouter {
    let router = ModelRouter::new();
    let _prev = router
        .register("default", provider)
        .expect("register default provider");
    router
}

#[tokio::test]
async fn stream_chunks_incur_zero_sql_reads_during_deferred_window() {
    let sqlite: Arc<dyn Storage> =
        Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    let (storage, reads) = CountingStorage::new(sqlite);
    let clock = Arc::new(SimClock::new(1_000));
    let provider = ScriptedProvider::new(128_000);
    let reporter = StrictReporter::strict();
    let harness = Harness::open_with_options(
        storage,
        clock,
        router_with(Arc::clone(&provider)),
        HarnessSettings {
            stream_persist_within_ms: 10_000,
            ..HarnessSettings::default()
        },
        HarnessHostOptions {
            on_wake: None,
            on_report: Some(reporter.callback()),
        },
    )
    .expect("open harness");

    let stream_reads = Arc::new(AtomicUsize::new(usize::MAX));
    let chunks: Vec<ModelStreamEvent> = (0..12)
        .map(|i| ModelStreamEvent::TextDelta {
            delta: format!("tok-{i} "),
        })
        .collect();
    provider.push(ScriptedBehavior::StreamChunks {
        chunks,
        final_response: text_response(
            "tok-0 tok-1 tok-2 tok-3 tok-4 tok-5 tok-6 tok-7 tok-8 tok-9 tok-10 tok-11 ",
        ),
        reads: Arc::clone(&reads),
        delta_reads: Arc::clone(&stream_reads),
    });

    let cid = harness.root().await.expect("root");
    let sub = harness
        .submit(
            cid,
            input_draft(
                "stream now",
                None,
                WhenBusy::FollowUp,
                OnAbortPolicy::Withdraw,
            ),
        )
        .await
        .expect("submit");
    let settled = tokio::time::timeout(
        Duration::from_secs(5),
        harness.wait_submission(sub.submission_id),
    )
    .await
    .expect("wait timeout")
    .expect("wait submission");
    assert_eq!(settled.status, SubmissionStatus::Done);
    assert_eq!(
        stream_reads.load(Ordering::SeqCst),
        0,
        "warm streaming chunks within deferred window must incur zero underlying Storage reads"
    );

    harness.close().await.expect("close");
}

#[expect(
    clippy::too_many_lines,
    reason = "seeds history entries via single commit and measures warm-turn storage reads"
)]
async fn seed_and_measure_turn_reads(pair_count: usize) -> usize {
    let sqlite: Arc<dyn Storage> =
        Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    let (storage, reads) = CountingStorage::new(sqlite);
    let clock = Arc::new(SimClock::new(2_000));
    let provider = ScriptedProvider::new(1_000_000);
    let reporter = StrictReporter::strict();
    let harness = Harness::open_with_options(
        storage,
        clock,
        router_with(Arc::clone(&provider)),
        HarnessSettings {
            compaction: CompactionSettings {
                enabled: false,
                ..CompactionSettings::default()
            },
            ..HarnessSettings::default()
        },
        HarnessHostOptions {
            on_wake: None,
            on_report: Some(reporter.callback()),
        },
    )
    .expect("open harness");

    let cid = harness.root().await.expect("root");
    harness
        .session()
        .commit(
            pcode_durable_engine::CommitOptions::default(),
            async move |tx| {
                tx.write(|w| {
                    for i in 0..pair_count {
                        let _u = w.append_entry(
                            cid,
                            EntryDraft {
                                kind: ENTRY_USER.to_owned(),
                                model: Some(vec![
                                    ModelMessage::user_text(format!("seed-user-{i}"))
                                        .to_json()
                                        .expect("encode user"),
                                ]),
                                data: None,
                                head: None,
                                edits: Vec::new(),
                                by_task_id: None,
                            },
                        )?;
                        let _a = w.append_entry(
                            cid,
                            EntryDraft {
                                kind: "sys.assistant".to_owned(),
                                model: Some(vec![
                                    ModelMessage::Assistant(AssistantMessage {
                                        api: "scripted".to_owned(),
                                        provider: "default".to_owned(),
                                        model: "model".to_owned(),
                                        content: vec![AssistantContentBlock::text(format!(
                                            "seed-asst-{i}"
                                        ))],
                                        usage: ModelUsage::default(),
                                        stop_reason: AssistantStopReason::Stop,
                                        thinking_level: None,
                                        deferred: None,
                                        error_message: None,
                                        duration_ms: None,
                                    })
                                    .to_json()
                                    .expect("encode assistant"),
                                ]),
                                data: None,
                                head: None,
                                edits: Vec::new(),
                                by_task_id: None,
                            },
                        )?;
                    }
                    Ok(())
                })
            },
        )
        .await
        .expect("seed history entries");

    provider.push_response(Ok(text_response("warmup reply")));
    let warm = harness
        .submit(
            cid,
            input_draft("warmup", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
        )
        .await
        .expect("submit warmup");
    let _warm_done = harness
        .wait_submission(warm.submission_id)
        .await
        .expect("wait warmup");
    harness.wait_for_idle(cid).await.expect("idle after warmup");

    reads.store(0, Ordering::SeqCst);
    provider.push_response(Ok(text_response("measured reply")));
    let measured = harness
        .submit(
            cid,
            input_draft("measure", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
        )
        .await
        .expect("submit measured");
    let _done = harness
        .wait_submission(measured.submission_id)
        .await
        .expect("wait measured");
    harness
        .wait_for_idle(cid)
        .await
        .expect("idle after measured");
    let count = reads.load(Ordering::SeqCst);
    harness.close().await.expect("close");
    count
}

#[tokio::test]
async fn context_preparation_storage_reads_stay_o1_between_depth_100_and_2000() {
    let reads_100 = seed_and_measure_turn_reads(100).await;
    let reads_2000 = seed_and_measure_turn_reads(2_000).await;
    let baseline = reads_100.max(1);
    assert!(
        reads_2000.saturating_mul(4) <= baseline.saturating_mul(5),
        "O(1) read slope violated: reads_100={reads_100}, reads_2000={reads_2000}"
    );
}

struct ZzzBaseUnlockTool;

impl ToolHandler for ZzzBaseUnlockTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "zzz_base".to_owned(),
            description: "base tool placed before deferred".to_owned(),
            replay_policy: ReplayPolicy::Safe,
            deferred: false,
            ..ToolDescriptor::default()
        }
    }

    fn execute<'a>(
        &'a self,
        _arguments: &'a JsonObject,
        _ctx: &'a dyn ToolExecutionContext,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        Box::pin(async {
            Ok(ToolExecutionOutput::Result {
                output: Some(vec![pcode_model::ToolResultContentBlock::text("unlocked")]),
                structured_output: None,
                details: None,
                diagnostics: Vec::new(),
                usage: None,
                is_error: false,
                control: ToolControl {
                    add_tools: vec!["aaa_deferred".to_owned()],
                    ..ToolControl::default()
                },
            })
        })
    }
}

struct AaaDeferredTool;

impl ToolHandler for AaaDeferredTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "aaa_deferred".to_owned(),
            description: "lexicographically earlier deferred tool".to_owned(),
            replay_policy: ReplayPolicy::Safe,
            deferred: true,
            ..ToolDescriptor::default()
        }
    }

    fn execute<'a>(
        &'a self,
        _arguments: &'a JsonObject,
        _ctx: &'a dyn ToolExecutionContext,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        Box::pin(async { Ok(ToolExecutionOutput::text("deferred-ran")) })
    }
}

struct PrefixOrderExt;

impl ExtensionBundle for PrefixOrderExt {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: "ext.prefix-order".to_owned(),
            version: 1,
        }
    }

    fn tools(&self) -> Vec<Arc<dyn ToolHandler>> {
        vec![Arc::new(ZzzBaseUnlockTool), Arc::new(AaaDeferredTool)]
    }
}

#[tokio::test]
async fn unlocking_lexicographically_earlier_deferred_tool_preserves_prefix_order() {
    let storage: Arc<dyn Storage> =
        Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    let clock = Arc::new(SimClock::new(3_000));
    let provider = ScriptedProvider::new(128_000);
    let reporter = StrictReporter::strict();
    let harness = Harness::open_with_options(
        storage,
        clock,
        router_with(Arc::clone(&provider)),
        HarnessSettings::default(),
        HarnessHostOptions {
            on_wake: None,
            on_report: Some(reporter.callback()),
        },
    )
    .expect("open harness");
    harness
        .register_extension(Arc::new(PrefixOrderExt))
        .expect("register prefix order ext");

    let cid = harness.root().await.expect("root");
    provider.push_response(Ok(single_tool_turn("c-unlock", "zzz_base", &json!({}))));
    provider.push_response(Ok(text_response("done after unlock")));

    let sub = harness
        .submit(
            cid,
            input_draft(
                "unlock aaa_deferred",
                None,
                WhenBusy::FollowUp,
                OnAbortPolicy::Withdraw,
            ),
        )
        .await
        .expect("submit");
    let settled = tokio::time::timeout(
        Duration::from_secs(5),
        harness.wait_submission(sub.submission_id),
    )
    .await
    .expect("wait timeout")
    .expect("wait submission");
    assert_eq!(settled.status, SubmissionStatus::Done);

    let reqs = provider.recorded_requests();
    assert_eq!(reqs.len(), 2, "expected turn 1 and turn 2 requests");
    let turn1_names: Vec<String> = reqs
        .first()
        .expect("turn 1")
        .tools
        .iter()
        .map(|t| t.name.clone())
        .collect();
    let turn2_names: Vec<String> = reqs
        .get(1)
        .expect("turn 2")
        .tools
        .iter()
        .map(|t| t.name.clone())
        .collect();
    assert_eq!(
        turn1_names,
        vec!["zzz_base".to_owned()],
        "turn 1 must only expose non-deferred zzz_base"
    );
    assert!(
        turn2_names.len() == turn1_names.len() + 1,
        "turn 2 must append unlocked tool: {turn2_names:?}"
    );
    assert_eq!(
        turn2_names.get(..turn1_names.len()),
        Some(turn1_names.as_slice()),
        "existing tool prefix slice must stay identical to preserve KV cache"
    );
    assert_eq!(
        turn2_names.last().map(String::as_str),
        Some("aaa_deferred"),
        "unlocked deferred tool must be appended at the end"
    );

    harness.close().await.expect("close");
}

struct DynamicSectionExt {
    version: u32,
    text: String,
}

struct DynamicSection {
    text: String,
}

impl PromptSectionHandler for DynamicSection {
    fn key(&self) -> &'static str {
        "dynamic_rules"
    }

    fn render<'a>(
        &'a self,
        _input: &'a PromptInput,
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Option<String>> {
        let t = self.text.clone();
        Box::pin(async move { Some(t) })
    }
}

impl ExtensionBundle for DynamicSectionExt {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: "ext.dyn-section".to_owned(),
            version: self.version,
        }
    }

    fn sections(&self) -> Vec<Arc<dyn PromptSectionHandler>> {
        vec![Arc::new(DynamicSection {
            text: self.text.clone(),
        })]
    }
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "verifies Prepare threshold compaction accounts for pending PromptDiff and avoids duplicate sys.system fields"
)]
async fn prepare_accounts_for_pending_prompt_diff_and_omits_duplicate_system_fields() {
    let storage: Arc<dyn Storage> =
        Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    let clock = Arc::new(SimClock::new(4_000));
    let provider = ScriptedProvider::new(128_000);
    let reporter = StrictReporter::strict();
    let harness = Harness::open_with_options(
        storage,
        clock,
        router_with(Arc::clone(&provider)),
        HarnessSettings {
            compaction: CompactionSettings {
                enabled: true,
                keep_recent_tokens: 5,
                threshold_tokens: Some(400),
                ..CompactionSettings::default()
            },
            ..HarnessSettings::default()
        },
        HarnessHostOptions {
            on_wake: None,
            on_report: Some(reporter.callback()),
        },
    )
    .expect("open harness");
    harness
        .register_extension(Arc::new(DynamicSectionExt {
            version: 1,
            text: "tiny".to_owned(),
        }))
        .expect("register small section");

    let cid = harness.root().await.expect("root");
    provider.push_response(Ok(text_response("first short reply")));
    let s1 = harness
        .submit(
            cid,
            input_draft(
                "first short msg",
                None,
                WhenBusy::FollowUp,
                OnAbortPolicy::Withdraw,
            ),
        )
        .await
        .expect("submit s1");
    let _d1 = harness
        .wait_submission(s1.submission_id)
        .await
        .expect("wait s1");
    harness.wait_for_idle(cid).await.expect("idle s1");

    provider.push_response(Ok(text_response("second short reply")));
    let s2 = harness
        .submit(
            cid,
            input_draft(
                "second short msg",
                None,
                WhenBusy::FollowUp,
                OnAbortPolicy::Withdraw,
            ),
        )
        .await
        .expect("submit s2");
    let _d2 = harness
        .wait_submission(s2.submission_id)
        .await
        .expect("wait s2");
    harness.wait_for_idle(cid).await.expect("idle s2");

    let entries_before = all_entries(&harness, cid).await;
    assert!(
        !entries_before.iter().any(|e| e.kind == ENTRY_COMPACTION),
        "short context alone must not trigger threshold compaction"
    );

    let _woken = harness
        .reload_extension(Arc::new(DynamicSectionExt {
            version: 2,
            text: "S".repeat(4_000),
        }))
        .await
        .expect("reload with huge section");

    provider.push_response(Ok(text_response("compacted summary")));
    provider.push_response(Ok(text_response("reply after diff-triggered compaction")));
    let s3 = harness
        .submit(
            cid,
            input_draft("trigger", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
        )
        .await
        .expect("submit s3");
    let d3 = tokio::time::timeout(
        Duration::from_secs(5),
        harness.wait_submission(s3.submission_id),
    )
    .await
    .expect("wait s3 timeout")
    .expect("wait s3");
    assert_eq!(d3.status, SubmissionStatus::Done);

    let entries = all_entries(&harness, cid).await;
    assert!(
        entries.iter().any(|e| e.kind == ENTRY_COMPACTION),
        "pending PromptDiff tokens must be counted when evaluating threshold compaction"
    );

    let sys_entries: Vec<&EntryRecord> =
        entries.iter().filter(|e| e.kind == ENTRY_SYSTEM).collect();
    assert_ne!(
        sys_entries,
        Vec::<&EntryRecord>::new(),
        "expected at least one sys.system entry"
    );
    for entry in sys_entries {
        assert!(
            entry.data.is_none(),
            "sys.system entry must not store duplicate PromptDiff in entry.data: {:?}",
            entry.data
        );
        for raw in entry.model.as_deref().unwrap_or(&[]) {
            if let Ok(ModelMessage::System(sys)) = ModelMessage::from_json(raw) {
                assert_eq!(
                    sys.content, "",
                    "SystemMessage.content must remain empty when sections carry prompt text"
                );
            }
        }
    }

    harness.close().await.expect("close");
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "verifies Select locks model and thinking_level across agent mutation and retry, and wraps summary tag"
)]
async fn compaction_locks_select_model_and_thinking_level_and_wraps_summary_tag() {
    let storage: Arc<dyn Storage> =
        Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    let clock = Arc::new(SimClock::new(5_000));
    let provider = ScriptedProvider::new(128_000);
    let reporter = StrictReporter::strict();
    let harness = Harness::open_with_options(
        storage,
        Arc::<SimClock>::clone(&clock),
        router_with(Arc::clone(&provider)),
        HarnessSettings {
            compaction: CompactionSettings {
                keep_recent_tokens: 10,
                threshold_tokens: None,
                ..CompactionSettings::default()
            },
            retry: pcode_harness_public::RetrySettings {
                max_retries: 2,
                base_delay_ms: 500,
                max_delay_ms: 2_000,
            },
            ..HarnessSettings::default()
        },
        HarnessHostOptions {
            on_wake: None,
            on_report: Some(reporter.callback()),
        },
    )
    .expect("open harness");

    let model_a = ModelRef::try_new("default", "model-a").expect("model-a");
    let model_b = ModelRef::try_new("default", "model-b").expect("model-b");
    let cid = harness
        .create_conversation(
            ConversationOwnership::Ownerless,
            Some(AgentPatch {
                model: FieldPatch::Set(model_a.clone()),
                thinking_level: FieldPatch::Set("high".to_owned()),
                ..AgentPatch::default()
            }),
        )
        .await
        .expect("create conv");

    provider.push_response(Ok(text_response(&"old-answer ".repeat(30))));
    let _s1 = harness
        .submit(
            cid,
            input_draft(
                &"old-question ".repeat(30),
                None,
                WhenBusy::FollowUp,
                OnAbortPolicy::Withdraw,
            ),
        )
        .await
        .expect("submit s1");
    harness.run_until_idle().await.expect("run s1");
    provider.push_response(Ok(text_response("short latest")));
    let _s2 = harness
        .submit(
            cid,
            input_draft("latest", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
        )
        .await
        .expect("submit s2");
    harness.run_until_idle().await.expect("run s2");

    provider.push_response(Err(ModelProviderError::Retryable {
        detail: "temporary 429".to_owned(),
    }));
    provider.push_response(Ok(text_response("concise history summary")));

    let entries_before_compact = all_entries(&harness, cid).await;
    let comp_tid = harness
        .compact(cid, CompactionReason::Manual, None)
        .await
        .expect("start manual compaction");
    harness
        .run_until_idle()
        .await
        .expect("park compaction in retry sleep");
    let rec = harness
        .session()
        .get_task_published(comp_tid)
        .await
        .expect("get comp task")
        .expect("comp task exists");
    assert_eq!(
        rec.status,
        TaskStatus::Sleeping,
        "compaction must park Sleeping after Retryable error (entries={}, reqs={}, state={:?})",
        entries_before_compact.len(),
        provider.recorded_requests().len(),
        rec.state_data
    );

    harness
        .configure_agent(
            cid,
            AgentPatch {
                model: FieldPatch::Set(model_b.clone()),
                thinking_level: FieldPatch::Set("low".to_owned()),
                ..AgentPatch::default()
            },
        )
        .await
        .expect("mutate agent after Select");

    clock.advance_ms(600);
    let outcome = tokio::time::timeout(Duration::from_secs(5), harness.wait_for_task(comp_tid))
        .await
        .expect("compaction timeout")
        .expect("wait compaction");
    let pcode_durable_core::TaskOutcome::Completed { result } = outcome else {
        panic!("expected compaction completed, got {outcome:?}");
    };
    let reqs = provider.recorded_requests();
    let parsed: CompactionResult = serde_json::from_value(result).expect("decode CompactionResult");
    assert!(
        parsed.entry_id.is_some(),
        "expected compaction entry_id, got {parsed:?}, recorded_requests_len={}",
        reqs.len()
    );
    let entry_id = parsed.entry_id.expect("compaction entry_id");
    let last_req = reqs.last().expect("summarize retry request");
    assert_eq!(
        last_req.model, model_a,
        "compaction Summarize must use model locked during Select, not mutated model_b"
    );
    assert_eq!(
        last_req.thinking_level.as_deref(),
        Some("high"),
        "compaction Summarize must use thinking_level locked during Select"
    );

    let comp_entry = harness
        .session()
        .get_entry(entry_id)
        .await
        .expect("get compaction entry")
        .expect("compaction entry exists");
    let msg_json = comp_entry
        .model
        .as_ref()
        .and_then(|m| m.first())
        .expect("compaction message present");
    let Ok(ModelMessage::User(user_msg)) = ModelMessage::from_json(msg_json) else {
        panic!("compaction entry must contain a user message");
    };
    let text = user_msg.text_content();
    assert!(
        text.starts_with("<summary>") && text.ends_with("</summary>"),
        "compaction summary must be wrapped in <summary>...</summary>, got: {text}"
    );

    harness.close().await.expect("close");
}

struct AsyncRunEndExt {
    events: Arc<Mutex<Vec<String>>>,
    error_once: Arc<AtomicBool>,
    drain_started: Arc<Notify>,
    drain_release: Arc<Notify>,
    drain_finished: Arc<AtomicBool>,
    block_next: Arc<AtomicBool>,
}

struct AsyncRunEndHooks {
    events: Arc<Mutex<Vec<String>>>,
    error_once: Arc<AtomicBool>,
    drain_started: Arc<Notify>,
    drain_release: Arc<Notify>,
    drain_finished: Arc<AtomicBool>,
    block_next: Arc<AtomicBool>,
}

impl ExtensionHooks for AsyncRunEndHooks {
    fn on_run_end<'a>(
        &'a self,
        end: &'a RunEnd,
        ctx: &'a dyn RunEndContext,
    ) -> BoxFuture<'a, Result<(), ExtensionError>> {
        let events = Arc::clone(&self.events);
        let error_once = Arc::clone(&self.error_once);
        let drain_started = Arc::clone(&self.drain_started);
        let drain_release = Arc::clone(&self.drain_release);
        let drain_finished = Arc::clone(&self.drain_finished);
        let block_next = Arc::clone(&self.block_next);
        let end_cloned = end.clone();
        Box::pin(async move {
            let live_doc = ctx
                .snapshot_doc(&DocumentAddress {
                    kind: DOC_LIVE.to_owned(),
                    scope: DocumentScopeKey::Conversation(ctx.conversation_id()),
                    key: None,
                })
                .await?;
            assert!(
                live_doc.is_some(),
                "async on_run_end must be able to await ctx.snapshot_doc"
            );

            let label = match &end_cloned {
                RunEnd::Answered { summary, cut, .. } => {
                    let entry = ctx.get_entry(summary.answer).await?;
                    assert!(
                        entry.is_some(),
                        "async on_run_end must be able to await ctx.get_entry"
                    );
                    let cut_tag = match cut {
                        Some(RunCut::Aborted) => "aborted",
                        Some(RunCut::Faulted) => "faulted",
                        Some(RunCut::Orphaned) => "orphaned",
                        Some(RunCut::RestartLimit) => "restart_limit",
                        None => "none",
                        _ => "other",
                    };
                    format!("Answered:{cut_tag}")
                }
                RunEnd::Unanswered { reason, .. } => format!("Unanswered:{reason}"),
                _ => "Other".to_owned(),
            };
            if let Ok(mut g) = events.lock() {
                g.push(label);
            }

            if block_next.swap(false, Ordering::SeqCst) {
                drain_started.notify_waiters();
                drain_release.notified().await;
                drain_finished.store(true, Ordering::SeqCst);
            }

            if error_once.swap(false, Ordering::SeqCst) {
                return Err(ExtensionError::execution("on_run_end injected failure"));
            }
            Ok(())
        })
    }
}

impl ExtensionBundle for AsyncRunEndExt {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: "ext.async-run-end".to_owned(),
            version: 1,
        }
    }

    fn hooks(&self) -> Option<Arc<dyn ExtensionHooks>> {
        Some(Arc::new(AsyncRunEndHooks {
            events: Arc::clone(&self.events),
            error_once: Arc::clone(&self.error_once),
            drain_started: Arc::clone(&self.drain_started),
            drain_release: Arc::clone(&self.drain_release),
            drain_finished: Arc::clone(&self.drain_finished),
            block_next: Arc::clone(&self.block_next),
        }))
    }
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "verifies async on_run_end across Answered, Unanswered, Faulted, Reporter error routing, and close drain"
)]
async fn async_on_run_end_fires_for_all_terminals_routes_errors_and_drains_on_close() {
    let storage: Arc<dyn Storage> =
        Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    let clock = Arc::new(SimClock::new(6_000));
    let provider = ScriptedProvider::new(128_000);
    let reporter = StrictReporter::allowing(|r| {
        matches!(r.kind, ReportKind::ExtensionError | ReportKind::TaskFaulted)
    });
    let harness = Harness::open_with_options(
        storage,
        clock,
        router_with(Arc::clone(&provider)),
        HarnessSettings::default(),
        HarnessHostOptions {
            on_wake: None,
            on_report: Some(reporter.callback()),
        },
    )
    .expect("open harness");

    let events = Arc::new(Mutex::new(Vec::new()));
    let error_once = Arc::new(AtomicBool::new(false));
    let drain_started = Arc::new(Notify::new());
    let drain_release = Arc::new(Notify::new());
    let drain_finished = Arc::new(AtomicBool::new(false));
    let block_next = Arc::new(AtomicBool::new(false));
    harness
        .register_extension(Arc::new(AsyncRunEndExt {
            events: Arc::clone(&events),
            error_once: Arc::clone(&error_once),
            drain_started: Arc::clone(&drain_started),
            drain_release: Arc::clone(&drain_release),
            drain_finished: Arc::clone(&drain_finished),
            block_next: Arc::clone(&block_next),
        }))
        .expect("register async run end ext");

    let cid = harness.root().await.expect("root");

    provider.push_response(Ok(text_response("ok answer")));
    let s1 = harness
        .submit(
            cid,
            input_draft("hi", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
        )
        .await
        .expect("submit s1");
    let _d1 = harness
        .wait_submission(s1.submission_id)
        .await
        .expect("wait s1");
    harness.wait_for_idle(cid).await.expect("idle s1");

    error_once.store(true, Ordering::SeqCst);
    provider.push_response(Err(ModelProviderError::Fatal {
        detail: "fatal error".to_owned(),
    }));
    let s2 = harness
        .submit(
            cid,
            input_draft("fail", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
        )
        .await
        .expect("submit s2");
    let _d2 = harness
        .wait_submission(s2.submission_id)
        .await
        .expect("wait s2");
    harness.wait_for_idle(cid).await.expect("idle s2");

    let entered = Arc::new(Notify::new());
    let gate = Arc::new(Notify::new());
    provider.push(ScriptedBehavior::PanicAfterGate {
        entered: Arc::clone(&entered),
        gate: Arc::clone(&gate),
        message: "injected scheduler fault panic",
    });
    harness.resume().expect("resume scheduler");
    let s3 = harness
        .submit(
            cid,
            input_draft(
                "panic run",
                None,
                WhenBusy::FollowUp,
                OnAbortPolicy::Withdraw,
            ),
        )
        .await
        .expect("submit s3");
    tokio::time::timeout(Duration::from_secs(5), entered.notified())
        .await
        .expect("provider entered timeout");
    gate.notify_waiters();
    let d3 = tokio::time::timeout(
        Duration::from_secs(5),
        harness.wait_submission(s3.submission_id),
    )
    .await
    .expect("faulted submission must resolve promptly")
    .expect("wait s3");
    assert_eq!(d3.status, SubmissionStatus::Unanswered);
    harness.wait_for_idle(cid).await.expect("idle s3");

    let captured = events.lock().expect("lock events").clone();
    assert!(
        captured.iter().any(|e| e == "Answered:none"),
        "expected Answered:none in {captured:?}"
    );
    assert!(
        captured.iter().any(|e| e == "Unanswered:model_error"),
        "expected Unanswered:model_error in {captured:?}"
    );
    assert!(
        captured.iter().any(|e| e == "Unanswered:faulted"),
        "expected Unanswered:faulted in {captured:?}"
    );
    assert!(
        reporter
            .snapshot()
            .iter()
            .any(|r| r.kind == ReportKind::ExtensionError
                && r.message.contains("on_run_end injected failure")),
        "on_run_end error must be routed to Reporter::ExtensionError"
    );

    block_next.store(true, Ordering::SeqCst);
    provider.push_response(Ok(text_response("close drain answer")));
    let s4 = harness
        .submit(
            cid,
            input_draft(
                "drain on close",
                None,
                WhenBusy::FollowUp,
                OnAbortPolicy::Withdraw,
            ),
        )
        .await
        .expect("submit s4");
    let _d4 = harness
        .wait_submission(s4.submission_id)
        .await
        .expect("wait s4");
    tokio::time::timeout(Duration::from_secs(5), drain_started.notified())
        .await
        .expect("drain started");
    let releaser = Arc::clone(&drain_release);
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(50)).await;
        releaser.notify_waiters();
    });
    harness
        .close()
        .await
        .expect("close drains async on_run_end");
    assert!(
        drain_finished.load(Ordering::SeqCst),
        "close() must cleanly drain in-flight async on_run_end"
    );
}

#[tokio::test]
async fn scheduler_cleanup_runs_after_failed_run_for_withdraw_and_continue() {
    for policy in [
        AfterFailedRunPolicy::Withdraw,
        AfterFailedRunPolicy::Continue,
    ] {
        let storage: Arc<dyn Storage> =
            Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
        let clock = Arc::new(SimClock::new(7_000));
        let provider = ScriptedProvider::new(128_000);
        let reporter = StrictReporter::allowing(|r| r.kind == ReportKind::TaskFaulted);
        let harness = Harness::open_with_options(
            storage,
            clock,
            router_with(Arc::clone(&provider)),
            HarnessSettings {
                after_failed_run: policy,
                ..HarnessSettings::default()
            },
            HarnessHostOptions {
                on_wake: None,
                on_report: Some(reporter.callback()),
            },
        )
        .expect("open harness");

        let cid = harness.root().await.expect("root");
        let entered = Arc::new(Notify::new());
        let gate = Arc::new(Notify::new());
        provider.push(ScriptedBehavior::PanicAfterGate {
            entered: Arc::clone(&entered),
            gate: Arc::clone(&gate),
            message: "cleanup panic",
        });
        if policy == AfterFailedRunPolicy::Continue {
            provider.push_response(Ok(text_response("continued after fault")));
        }

        harness.resume().expect("resume scheduler");
        let s1 = harness
            .submit(
                cid,
                input_draft("first", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
            )
            .await
            .expect("submit s1");
        tokio::time::timeout(Duration::from_secs(5), entered.notified())
            .await
            .expect("entered panic provider");

        let s2 = harness
            .submit(
                cid,
                input_draft("second", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
            )
            .await
            .expect("submit s2 while busy");
        assert_eq!(s2.status, SubmissionStatus::Queued);

        gate.notify_waiters();
        let d1 = tokio::time::timeout(
            Duration::from_secs(5),
            harness.wait_submission(s1.submission_id),
        )
        .await
        .expect("s1 timeout")
        .expect("wait s1");
        assert_eq!(d1.status, SubmissionStatus::Unanswered);

        let d2 = tokio::time::timeout(
            Duration::from_secs(5),
            harness.wait_submission(s2.submission_id),
        )
        .await
        .expect("queued s2 must not be stranded after scheduler fault")
        .expect("wait s2");
        match policy {
            AfterFailedRunPolicy::Withdraw => {
                assert_eq!(
                    d2.status,
                    SubmissionStatus::Unanswered,
                    "Withdraw policy must settle queued input as Unanswered after Faulted"
                );
            }
            AfterFailedRunPolicy::Continue => {
                assert_eq!(
                    d2.status,
                    SubmissionStatus::Done,
                    "Continue policy must promote and complete queued input after Faulted"
                );
            }
            AfterFailedRunPolicy::Keep | _ => unreachable!(),
        }

        let live = read_live_state(&harness, cid).await;
        assert!(live.run.is_none(), "live.run must be cleared after cleanup");
        harness.close().await.expect("close");
    }
}

struct ParkedGateHooks {
    unlocked: Arc<AtomicBool>,
    gate_calls: Arc<AtomicUsize>,
}

impl ExtensionHooks for ParkedGateHooks {
    fn before_tool<'a>(
        &'a self,
        call: &'a ToolHookCall,
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<BeforeToolDecision, ExtensionError>> {
        if call.name != "guarded_echo" {
            return Box::pin(async { Ok(BeforeToolDecision::Allow { arguments: None }) });
        }
        let attempt = self.gate_calls.fetch_add(1, Ordering::SeqCst);
        let ready = self.unlocked.load(Ordering::SeqCst);
        Box::pin(async move {
            if !ready && attempt == 0 {
                let sig = ExtSignalKey::new("gate.cap", "main")?;
                return Ok(BeforeToolDecision::Sleep {
                    until: None,
                    signals: vec![sig],
                });
            }
            Ok(BeforeToolDecision::Allow { arguments: None })
        })
    }
}

struct GuardedEchoTool;

impl ToolHandler for GuardedEchoTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "guarded_echo".to_owned(),
            description: "echo behind parked before_tool gate".to_owned(),
            replay_policy: ReplayPolicy::Safe,
            ..ToolDescriptor::default()
        }
    }

    fn execute<'a>(
        &'a self,
        _arguments: &'a JsonObject,
        _ctx: &'a dyn ToolExecutionContext,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        Box::pin(async { Ok(ToolExecutionOutput::text("guarded-ok")) })
    }
}

struct GuardedExt {
    unlocked: Arc<AtomicBool>,
    gate_calls: Arc<AtomicUsize>,
}

impl ExtensionBundle for GuardedExt {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: "ext.guarded".to_owned(),
            version: 1,
        }
    }

    fn tools(&self) -> Vec<Arc<dyn ToolHandler>> {
        vec![Arc::new(GuardedEchoTool)]
    }

    fn hooks(&self) -> Option<Arc<dyn ExtensionHooks>> {
        Some(Arc::new(ParkedGateHooks {
            unlocked: Arc::clone(&self.unlocked),
            gate_calls: Arc::clone(&self.gate_calls),
        }))
    }
}

struct DynamicCapExt;

impl ExtensionBundle for DynamicCapExt {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: "ext.new-cap".to_owned(),
            version: 1,
        }
    }
}

#[tokio::test]
async fn register_extension_wakes_parked_before_tool_gate() {
    let storage: Arc<dyn Storage> =
        Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    let clock = Arc::new(SimClock::new(8_000));
    let provider = ScriptedProvider::new(128_000);
    let reporter = StrictReporter::strict();
    let harness = Harness::open_with_options(
        storage,
        clock,
        router_with(Arc::clone(&provider)),
        HarnessSettings::default(),
        HarnessHostOptions {
            on_wake: None,
            on_report: Some(reporter.callback()),
        },
    )
    .expect("open harness");

    let unlocked = Arc::new(AtomicBool::new(false));
    let gate_calls = Arc::new(AtomicUsize::new(0));
    harness
        .register_extension(Arc::new(GuardedExt {
            unlocked: Arc::clone(&unlocked),
            gate_calls: Arc::clone(&gate_calls),
        }))
        .expect("register guarded ext");

    let cid = harness.root().await.expect("root");
    provider.push_response(Ok(single_tool_turn("c-park", "guarded_echo", &json!({}))));
    provider.push_response(Ok(text_response("completed after register_extension")));

    let sub = harness
        .submit(
            cid,
            input_draft(
                "run guarded",
                None,
                WhenBusy::FollowUp,
                OnAbortPolicy::Withdraw,
            ),
        )
        .await
        .expect("submit");
    harness.run_until_idle().await.expect("park at gate");

    let tasks = harness
        .session()
        .scan_all_tasks()
        .await
        .expect("scan tasks");
    assert!(
        tasks
            .iter()
            .any(|t| t.kind == "sys.tool" && t.status == TaskStatus::Sleeping),
        "sys.tool task must be parked Sleeping at before_tool gate"
    );

    unlocked.store(true, Ordering::SeqCst);
    harness
        .register_extension(Arc::new(DynamicCapExt))
        .expect("register new extension must wake parked tool gate");

    harness
        .run_until_idle()
        .await
        .expect("drain after register_extension wake");
    let settled = tokio::time::timeout(
        Duration::from_secs(5),
        harness.wait_submission(sub.submission_id),
    )
    .await
    .expect("submission must resume after register_extension")
    .expect("wait submission");
    assert_eq!(settled.status, SubmissionStatus::Done);
    assert!(
        gate_calls.load(Ordering::SeqCst) >= 2,
        "before_tool gate chain must re-run after register_extension wakes parked tool"
    );

    harness.close().await.expect("close");
}

struct DstUnifiedLcg(u64);

impl DstUnifiedLcg {
    const fn new(seed: u64) -> Self {
        Self(seed)
    }

    const fn next_u64(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        self.0
    }

    const fn next_range(&mut self, upper: u64) -> u64 {
        self.next_u64() % upper
    }
}

struct UnifiedDstTool;

impl ToolHandler for UnifiedDstTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "u_echo".to_owned(),
            description: "unified dst echo".to_owned(),
            replay_policy: ReplayPolicy::Safe,
            ..ToolDescriptor::default()
        }
    }

    fn execute<'a>(
        &'a self,
        arguments: &'a JsonObject,
        _ctx: &'a dyn ToolExecutionContext,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        let tag = arguments
            .get("t")
            .and_then(JsonValue::as_str)
            .unwrap_or("ok")
            .to_owned();
        Box::pin(async move { Ok(ToolExecutionOutput::text(format!("u:{tag}"))) })
    }
}

struct UnifiedDstNested;

impl ToolHandler for UnifiedDstNested {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "u_nested".to_owned(),
            description: "unified dst nested".to_owned(),
            replay_policy: ReplayPolicy::Safe,
            ..ToolDescriptor::default()
        }
    }

    fn execute<'a>(
        &'a self,
        arguments: &'a JsonObject,
        ctx: &'a dyn ToolExecutionContext,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        let args = arguments.clone();
        Box::pin(async move {
            let out = ctx
                .execute_tool(NestedToolRequest {
                    key: Some("n".to_owned()),
                    tool_name: "u_echo".to_owned(),
                    arguments: args,
                    namespace: None,
                    wait: true,
                    progress: Some(false),
                })
                .await?;
            match out {
                NestedToolOutcome::Completed(res) => {
                    Ok(ToolExecutionOutput::text(format!("nest:{}", res.is_error)))
                }
                NestedToolOutcome::Handle { task_id } => {
                    Ok(ToolExecutionOutput::text(format!("h:{}", task_id.get())))
                }
            }
        })
    }
}

struct UnifiedDstPark;

impl ToolHandler for UnifiedDstPark {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "u_park".to_owned(),
            description: "unified dst park".to_owned(),
            replay_policy: ReplayPolicy::Safe,
            ..ToolDescriptor::default()
        }
    }

    fn execute<'a>(
        &'a self,
        _arguments: &'a JsonObject,
        ctx: &'a dyn ToolExecutionContext,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        let woke = ctx.wake().is_some();
        let until = ctx.now_ms().saturating_add(100);
        Box::pin(async move {
            if !woke {
                return Ok(ToolExecutionOutput::Park(ToolPark::Sleep {
                    checkpoint: json!({ "p": true }),
                    until: Some(until),
                    signals: Vec::new(),
                }));
            }
            Ok(ToolExecutionOutput::text("parked-done"))
        })
    }
}

struct UnifiedDstExt;

impl ExtensionBundle for UnifiedDstExt {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: "ext.unified-dst".to_owned(),
            version: 1,
        }
    }

    fn tools(&self) -> Vec<Arc<dyn ToolHandler>> {
        vec![
            Arc::new(UnifiedDstTool),
            Arc::new(UnifiedDstNested),
            Arc::new(UnifiedDstPark),
        ]
    }
}

struct UnifiedDstCompactHooks;

impl ExtensionHooks for UnifiedDstCompactHooks {
    fn before_compact<'a>(
        &'a self,
        _input: &'a BeforeCompactInput,
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<Option<BeforeCompactDecision>, ExtensionError>> {
        Box::pin(async {
            Ok(Some(BeforeCompactDecision::Summary {
                summary: "dst summary".to_owned(),
            }))
        })
    }
}

struct UnifiedDstCompactExt;

impl ExtensionBundle for UnifiedDstCompactExt {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: "ext.unified-dst-compact".to_owned(),
            version: 1,
        }
    }

    fn hooks(&self) -> Option<Arc<dyn ExtensionHooks>> {
        Some(Arc::new(UnifiedDstCompactHooks))
    }
}

fn open_unified_dst(
    path: &Path,
    clock: Arc<SimClock>,
    reporter: &StrictReporter,
) -> (Harness, Arc<ScriptedProvider>) {
    let sqlite = SqliteStorage::open_file(path).expect("open dst sqlite");
    let storage: Arc<dyn Storage> = Arc::new(sqlite);
    let provider = ScriptedProvider::new(128_000);
    let harness = Harness::open_with_options(
        storage,
        clock,
        router_with(Arc::clone(&provider)),
        HarnessSettings {
            after_failed_run: AfterFailedRunPolicy::Withdraw,
            ..HarnessSettings::default()
        },
        HarnessHostOptions {
            on_wake: None,
            on_report: Some(reporter.callback()),
        },
    )
    .expect("open unified dst harness");
    harness
        .register_extension(Arc::new(UnifiedDstExt))
        .expect("register unified dst ext");
    harness
        .register_extension(Arc::new(UnifiedDstCompactExt))
        .expect("register unified dst compact ext");
    (harness, provider)
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "multi-seed unified DST loop with crash reopen, strict Reporter, and physical integrity checks"
)]
async fn seeded_dst_unified_fault_holds_invariants_with_strict_reporter() {
    for seed in [0xA1B2_C3D4_u64, 0x55AA_1234, 0x9E37_79B9] {
        let mut rng = DstUnifiedLcg::new(seed);
        let db_path = std::env::temp_dir().join(format!(
            "pcode-unified-dst-{}-{seed:x}.sqlite",
            std::process::id()
        ));
        let _removed = std::fs::remove_file(&db_path);
        let reporter = StrictReporter::allowing(|r| {
            matches!(
                r.kind,
                ReportKind::TaskFaulted | ReportKind::TaskInterrupted
            )
        });
        let clock = Arc::new(SimClock::new(20_000));
        let (mut harness, mut provider) = open_unified_dst(&db_path, Arc::clone(&clock), &reporter);
        let cid = harness.root().await.expect("root");

        for step in 0..32usize {
            match rng.next_range(8) {
                0 | 1 => {
                    provider.push_response(Ok(text_response(&format!("r-{seed}-{step}"))));
                    let _ignored = harness
                        .submit(
                            cid,
                            input_draft(
                                &format!("m-{step}"),
                                None,
                                WhenBusy::FollowUp,
                                OnAbortPolicy::Withdraw,
                            ),
                        )
                        .await;
                }
                2 => {
                    provider.push_response(Ok(single_tool_turn(
                        &format!("u-{step}"),
                        "u_nested",
                        &json!({ "t": format!("t{step}") }),
                    )));
                    provider.push_response(Ok(text_response("after nested")));
                    let _ignored = harness
                        .submit(
                            cid,
                            input_draft(
                                &format!("nested-{step}"),
                                None,
                                WhenBusy::Steer,
                                OnAbortPolicy::Withdraw,
                            ),
                        )
                        .await;
                }
                3 => {
                    provider.push_response(Ok(single_tool_turn(
                        &format!("p-{step}"),
                        "u_park",
                        &json!({}),
                    )));
                    provider.push_response(Ok(text_response("after park")));
                    let _ignored = harness
                        .submit(
                            cid,
                            input_draft(
                                &format!("park-{step}"),
                                None,
                                WhenBusy::FollowUp,
                                OnAbortPolicy::Keep,
                            ),
                        )
                        .await;
                }
                4 => {
                    let _ignored = harness
                        .abort_conversation(cid, AbortScope::ForegroundOnly)
                        .await;
                }
                5 => {
                    let _ignored = harness.compact(cid, CompactionReason::Manual, None).await;
                }
                6 => {
                    let _ignored = harness
                        .submit(
                            cid,
                            SubmitDraft::Write {
                                draft: EntryDraft {
                                    kind: "app.dst-note".to_owned(),
                                    model: None,
                                    data: Some(json!({ "step": step })),
                                    head: None,
                                    edits: Vec::new(),
                                    by_task_id: None,
                                },
                                request_id: None,
                                notify: None,
                            },
                        )
                        .await;
                }
                _ => {
                    clock.advance_ms(150);
                    harness.run_until_idle().await.expect("run until idle");
                }
            }

            if step == 16 {
                drop(harness);
                let (reopened, next_provider) =
                    open_unified_dst(&db_path, Arc::clone(&clock), &reporter);
                reopened.reconcile_on_open().await.expect("reconcile");
                harness = reopened;
                provider = next_provider;
            }
            assert_harness_invariants(&harness, cid).await;
        }

        clock.advance_ms(2_000);
        harness.run_until_idle().await.expect("final drain");
        assert_harness_invariants(&harness, cid).await;
        harness.close().await.expect("close");

        let check = SqliteStorage::open_file(&db_path).expect("reopen for integrity");
        check.verify_integrity().expect("integrity check");
        let _cleanup = std::fs::remove_file(&db_path);
    }
}
