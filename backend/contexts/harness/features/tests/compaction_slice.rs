#![expect(
    clippy::expect_used,
    reason = "slice integration test setup helpers fail loudly on unexpected errors"
)]

use pcode_backend_core::SimClock;
use pcode_contracts_core::{
    BoxFuture, ConversationId, DocumentAddress, EntryId, EntryPageQuery, EntryRecord, Page,
    SignalSpec, SignalState, TaskId,
};
use pcode_delta::{JsonObject, JsonValue};
use pcode_durable_engine::{
    CommitOptions, ConversationOwnership, EntryDraft, EntryQuery, ScanOrder, SchedulerOptions,
    Session, SessionOptions, Storage, TaskEnvelopeData, TaskEnvelopeState, TaskOutcome,
    TaskRegistry, TaskRuntime, TaskScheduler, TaskStatus,
};
use pcode_durable_sqlite::SqliteStorage;
use pcode_extension::{AgentSnapshot, ExtensionError, HookContext};
use pcode_harness_domain::{
    AssistantContentBlock, AssistantMessage, AssistantStopReason, DOC_LIVE, ENTRY_COMPACTION,
    LiveState, ModelMessage,
};
use pcode_harness_features::commands::{create_conversation, start_compaction};
use pcode_harness_features::queries::derived_context;
use pcode_harness_features::{
    CompactionExtensionPort, CompactionModelPort, CompactionTaskHandler, ModelCallOptions,
    ModelProviderError, ModelRequest, ModelResponse, ModelUsage, Reporter, ResolvedAgent,
    doc_ops::read_doc_typed, scheduler_limits_restarts,
};
use pcode_harness_public::{
    AgentState, CompactionReason, CompactionSettings, HarnessSettings, RetrySettings,
};
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

struct StubCompactionModel {
    outcomes: Mutex<VecDeque<Result<ModelResponse, ModelProviderError>>>,
}

impl StubCompactionModel {
    fn new(outcomes: Vec<Result<ModelResponse, ModelProviderError>>) -> Self {
        Self {
            outcomes: Mutex::new(VecDeque::from(outcomes)),
        }
    }
}

impl CompactionModelPort for StubCompactionModel {
    fn complete<'a>(
        &'a self,
        _request: &'a ModelRequest,
        _options: &'a ModelCallOptions,
    ) -> BoxFuture<'a, Result<ModelResponse, ModelProviderError>> {
        let next = self
            .outcomes
            .lock()
            .ok()
            .and_then(|mut q| q.pop_front())
            .unwrap_or_else(|| {
                Err(ModelProviderError::fatal(
                    "unexpected extra compaction call",
                ))
            });
        Box::pin(async move { next })
    }
}

struct StubHookContext {
    cid: ConversationId,
    tid: TaskId,
    now_ms: u64,
}

impl HookContext for StubHookContext {
    fn conversation_id(&self) -> ConversationId {
        self.cid
    }

    fn task_id(&self) -> TaskId {
        self.tid
    }

    fn now_ms(&self) -> u64 {
        self.now_ms
    }

    fn read_signal<'a>(
        &'a self,
        _spec: &'a SignalSpec,
        _key: &'a str,
    ) -> BoxFuture<'a, Result<Option<SignalState>, ExtensionError>> {
        Box::pin(async { Ok(None) })
    }

    fn memo_put<'a>(
        &'a self,
        _key: &'a str,
        value: JsonValue,
    ) -> BoxFuture<'a, Result<JsonValue, ExtensionError>> {
        Box::pin(async move { Ok(value) })
    }

    fn snapshot_doc<'a>(
        &'a self,
        _address: &'a DocumentAddress,
    ) -> BoxFuture<'a, Result<Option<Arc<JsonObject>>, ExtensionError>> {
        Box::pin(async { Ok(None) })
    }

    fn get_entry(
        &self,
        _entry_id: EntryId,
    ) -> BoxFuture<'_, Result<Option<EntryRecord>, ExtensionError>> {
        Box::pin(async { Ok(None) })
    }

    fn list_entries<'a>(
        &'a self,
        _query: &'a EntryPageQuery,
    ) -> BoxFuture<'a, Result<Page<EntryRecord>, ExtensionError>> {
        Box::pin(async {
            Ok(Page {
                items: Vec::new(),
                next: None,
            })
        })
    }

    fn agent_snapshot(&self) -> BoxFuture<'_, Result<AgentSnapshot, ExtensionError>> {
        Box::pin(async { Ok(AgentSnapshot::default()) })
    }
}

struct StubCompactionExtensions;

impl CompactionExtensionPort for StubCompactionExtensions {
    fn resolve_agent(&self, _agent: &AgentState) -> ResolvedAgent {
        ResolvedAgent::default()
    }

    fn hook_context<'a>(&self, runtime: &'a TaskRuntime) -> Box<dyn HookContext + 'a> {
        Box::new(StubHookContext {
            cid: runtime.conversation_id(),
            tid: runtime.task_id(),
            now_ms: runtime.now_ms(),
        })
    }
}

fn summary_ok(text: &str) -> ModelResponse {
    ModelResponse {
        message: AssistantMessage {
            api: "test".to_owned(),
            provider: "default".to_owned(),
            model: "model".to_owned(),
            content: vec![AssistantContentBlock::text(text)],
            usage: ModelUsage {
                input_tokens: 40,
                output_tokens: 15,
                total_tokens: 55,
                ..ModelUsage::default()
            },
            stop_reason: AssistantStopReason::Stop,
            ..AssistantMessage::default()
        },
    }
}

async fn setup_compaction_slice(
    outcomes: Vec<Result<ModelResponse, ModelProviderError>>,
    settings: HarnessSettings,
) -> (Session, TaskScheduler, Arc<SimClock>, ConversationId) {
    let storage: Arc<dyn Storage> =
        Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    let clock = Arc::new(SimClock::new(10_000));
    let session = Session::open(
        storage,
        SessionOptions {
            clock: Arc::<SimClock>::clone(&clock),
            read_only: false,
            document_retention_ms: 600_000,
            default_persist_within_ms: 500,
        },
    )
    .expect("open session");

    let registry = TaskRegistry::new();
    let _gen = registry
        .register(Arc::new(CompactionTaskHandler::new(
            session.clone(),
            Arc::new(StubCompactionModel::new(outcomes)),
            Arc::new(StubCompactionExtensions),
            settings.clone(),
            Reporter::noop(),
        )))
        .expect("register compaction handler");
    let scheduler = TaskScheduler::new(
        session.clone(),
        registry,
        SchedulerOptions {
            restart_limit: settings.restart_limit,
            limits_restarts: Some(Arc::new(scheduler_limits_restarts)),
            ..SchedulerOptions::default()
        },
    );

    let cid = create_conversation(&session, ConversationOwnership::Ownerless, None)
        .await
        .expect("create conversation");

    session
        .commit(CommitOptions::default(), async move |tx| {
            tx.write(|w| {
                let long_u1 = ModelMessage::user_text("U1 ".repeat(60));
                let long_a1 = ModelMessage::assistant(AssistantMessage {
                    provider: "default".to_owned(),
                    model: "model".to_owned(),
                    content: vec![AssistantContentBlock::text("A1 ".repeat(60))],
                    stop_reason: AssistantStopReason::Stop,
                    ..AssistantMessage::default()
                });
                let u2 = ModelMessage::user_text("recent turn");
                w.append_entry(
                    cid,
                    EntryDraft {
                        kind: "sys.user".to_owned(),
                        model: Some(vec![long_u1.to_json().expect("encode u1")]),
                        data: None,
                        head: None,
                        edits: Vec::new(),
                        by_task_id: None,
                    },
                )?;
                w.append_entry(
                    cid,
                    EntryDraft {
                        kind: "sys.assistant".to_owned(),
                        model: Some(vec![long_a1.to_json().expect("encode a1")]),
                        data: None,
                        head: None,
                        edits: Vec::new(),
                        by_task_id: None,
                    },
                )?;
                w.append_entry(
                    cid,
                    EntryDraft {
                        kind: "sys.user".to_owned(),
                        model: Some(vec![u2.to_json().expect("encode u2")]),
                        data: None,
                        head: None,
                        edits: Vec::new(),
                        by_task_id: None,
                    },
                )?;
                Ok(())
            })
        })
        .await
        .expect("seed conversation turns");

    (session, scheduler, clock, cid)
}

#[tokio::test]
async fn compaction_slice_fatal_error_records_failure_and_clears_active_slot() {
    let settings = HarnessSettings {
        compaction: CompactionSettings {
            keep_recent_tokens: 15,
            threshold_tokens: None,
            ..CompactionSettings::default()
        },
        ..HarnessSettings::default()
    };
    let (session, scheduler, _clock, cid) = setup_compaction_slice(
        vec![Err(ModelProviderError::fatal("auth revoked"))],
        settings,
    )
    .await;

    let tid = start_compaction(&session, cid, CompactionReason::Manual, None)
        .await
        .expect("start compaction");
    scheduler.run_until_idle().await.expect("run scheduler");

    let live: LiveState = read_doc_typed(&session, cid, DOC_LIVE)
        .await
        .expect("read live state");
    assert_eq!(
        live.compactions,
        Vec::new(),
        "active compaction slot must be cleared on fatal error"
    );
    let failure = live
        .compaction_failure
        .expect("fatal error must record compaction_failure");
    assert_eq!(
        failure.task_id, tid,
        "failure task_id must match compaction task"
    );
    assert_eq!(
        failure.trigger,
        CompactionReason::Manual,
        "failure trigger must match CompactionReason::Manual"
    );
    assert!(
        failure.error.contains("auth revoked"),
        "failure message must preserve provider error detail"
    );

    let task = session
        .scan_all_tasks()
        .await
        .expect("scan tasks")
        .into_iter()
        .find(|t| t.id == tid)
        .expect("compaction task exists");
    assert_eq!(
        task.status,
        TaskStatus::Terminal,
        "compaction task must reach Terminal"
    );
    let env = TaskEnvelopeData::from_record(&task).expect("decode envelope");
    assert!(
        matches!(
            env.state,
            TaskEnvelopeState::Terminal {
                outcome: TaskOutcome::Failed { .. }
            }
        ),
        "fatal compaction must settle as TaskOutcome::Failed"
    );
}

#[expect(
    clippy::too_many_lines,
    reason = "integration test covers retry sleep, backoff advance, and committed summary assertions"
)]
#[tokio::test]
async fn compaction_slice_retryable_error_backs_off_then_commits_summary_entry() {
    let settings = HarnessSettings {
        compaction: CompactionSettings {
            keep_recent_tokens: 15,
            threshold_tokens: None,
            ..CompactionSettings::default()
        },
        retry: RetrySettings {
            max_retries: 2,
            base_delay_ms: 500,
            max_delay_ms: 2_000,
        },
        ..HarnessSettings::default()
    };
    let (session, scheduler, clock, cid) = setup_compaction_slice(
        vec![
            Err(ModelProviderError::retryable("upstream 503")),
            Ok(summary_ok("compact stub summary")),
        ],
        settings,
    )
    .await;

    let tid = start_compaction(&session, cid, CompactionReason::Manual, None)
        .await
        .expect("start compaction");
    scheduler.run_until_idle().await.expect("run first attempt");

    let live_sleeping: LiveState = read_doc_typed(&session, cid, DOC_LIVE)
        .await
        .expect("read live during backoff");
    assert_eq!(
        live_sleeping.compactions.len(),
        1,
        "compaction slot must remain active during retry sleep"
    );
    assert!(
        live_sleeping
            .compactions
            .first()
            .is_some_and(|c| c.retry.is_some()),
        "retryable error must publish retry metadata on sys.live"
    );

    clock.advance_ms(500);
    scheduler.run_until_idle().await.expect("run retry attempt");

    let live_done: LiveState = read_doc_typed(&session, cid, DOC_LIVE)
        .await
        .expect("read live after success");
    assert_eq!(
        live_done.compactions,
        Vec::new(),
        "compaction slot must be removed after success"
    );
    assert_eq!(
        live_done.compaction_failure, None,
        "successful compaction must clear compaction_failure"
    );

    let ctx = derived_context(&session, cid, None)
        .await
        .expect("derive context after compaction");
    assert!(
        ctx.head.is_some(),
        "compaction summary must establish a new context head"
    );
    assert!(
        ctx.messages.iter().any(|m| {
            matches!(
                ModelMessage::from_json(m),
                Ok(ModelMessage::User(u)) if u.text_content().contains("compact stub summary")
            )
        }),
        "derived context must contain the compacted summary text"
    );

    let task = session
        .scan_all_tasks()
        .await
        .expect("scan tasks")
        .into_iter()
        .find(|t| t.id == tid)
        .expect("compaction task exists");
    assert_eq!(
        task.status,
        TaskStatus::Terminal,
        "compaction task must be Terminal"
    );
    let entries = session
        .scan_entries(
            &EntryQuery {
                conversation_id: cid,
                min_entry_id: None,
                max_entry_id: None,
                order: ScanOrder::Ascending,
            },
            100,
            None,
        )
        .await
        .expect("scan entries");
    assert!(
        entries
            .items
            .iter()
            .any(|e| e.kind == ENTRY_COMPACTION && e.by_task_id == Some(tid)),
        "sys.compaction entry must be appended by the compaction task"
    );
}

#[tokio::test]
async fn compaction_builtin_restart_limit_writes_compaction_failure_and_fails_cleanly() {
    let settings = HarnessSettings {
        restart_limit: Some(2),
        compaction: CompactionSettings {
            keep_recent_tokens: 15,
            threshold_tokens: None,
            ..CompactionSettings::default()
        },
        ..HarnessSettings::default()
    };
    let (session, scheduler, _clock, cid) = setup_compaction_slice(Vec::new(), settings).await;

    let tid = start_compaction(&session, cid, CompactionReason::Manual, None)
        .await
        .expect("start compaction");
    session
        .commit(CommitOptions::default(), async move |tx| {
            let mut rec = tx.task(tid).await?.expect("compaction task exists");
            rec.restarts = 2;
            tx.write(move |w| w.upsert_task(rec))
        })
        .await
        .expect("simulate restarts at limit");

    scheduler.run_until_idle().await.expect("run scheduler");

    let live: LiveState = read_doc_typed(&session, cid, DOC_LIVE)
        .await
        .expect("read live state");
    assert!(
        live.compactions.is_empty(),
        "restart_limit compaction must clear active compaction slot"
    );
    let failure = live
        .compaction_failure
        .expect("restart_limit must record compaction_failure");
    assert_eq!(
        failure.task_id, tid,
        "compaction_failure task_id must match"
    );
    assert!(
        failure.error.contains("restart_limit"),
        "compaction_failure error must report restart_limit"
    );
}
