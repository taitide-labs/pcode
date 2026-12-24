#![expect(
    clippy::expect_used,
    reason = "slice integration test helpers fail loudly on unexpected setup errors"
)]

use pcode_backend_core::SimClock;
use pcode_contracts_core::{
    AbortScope, BoxFuture, ConversationId, DocumentAddress, EntryId, EntryPageQuery, EntryRecord,
    OnAbortPolicy, Page, SignalSpec, SignalState, SubmissionId, TaskId, ToolExecutionMode,
    WakeReason, WhenBusy, WhenIdle,
};
use pcode_delta::{JsonObject, JsonValue};
use pcode_durable_engine::{
    CommitOptions, ConversationOwner, ConversationOwnership, EntryQuery, ScanOrder,
    SchedulerOptions, Session, SessionOptions, Storage, TaskCreateOptions, TaskEnvelopeState,
    TaskOutcome, TaskOwnership, TaskRegistry, TaskRuntime, TaskScheduler, WatchEnd,
};
use pcode_durable_sqlite::SqliteStorage;
use pcode_extension::{
    AfterToolDecision, AfterToolInput, AgentSnapshot, ExtensionError, ExtensionHooks,
    ExtensionSubmitDraft, HarnessReport, HookContext, HookTaskRequest, RunAnswerReason, RunCut,
    RunEnd, RunEndContext, RunSummary, ToolControl, ToolDescriptor, ToolExecutionContext,
    ToolExecutionOutput, ToolHandler, ToolHookCall, ToolWrapContext, YieldHookDecision,
};
use pcode_harness_domain::{
    AssistantContentBlock, AssistantMessage, AssistantStopReason, DOC_AGENT, DOC_INBOX, DOC_LIVE,
    DOC_USAGE, ENTRY_TOOL_RESULT, GenerationCheckpoint, InboxState, LiveState, ModelMessage,
    RunState, TASK_GENERATION, ToolCallBlock, ToolResultContentBlock, UsageState, UserContentBlock,
    agent_doc_spec, live_doc_spec, usage_doc_spec,
};
use pcode_harness_features::commands::{
    abort_conversation, commit_admit, create_conversation, prepare_admit, submit,
};
use pcode_harness_features::doc_ops::{mutate_doc_in_tx, read_doc_typed};
use pcode_harness_features::queries::{conversation_view, session_usage};
use pcode_harness_features::streams::watch_conversation_view;
use pcode_harness_features::{
    DeferredHandle, DeferredPollOutcome, GenerationExtensionPort, GenerationModelPort,
    GenerationTaskHandler, ModelCallOptions, ModelInfo, ModelProviderError, ModelRef, ModelRequest,
    ModelResponse, ModelStreamEvent, ModelStreamSink, ModelUsage, Reporter, ResolvedAgent,
    ResolvedTool, ToolContextOptions, ToolExtensionPort, ToolTaskHandler,
    scheduler_limits_restarts,
};
use pcode_harness_public::{
    AgentPatch, AgentState, ConversationWindow, FieldPatch, HarnessSettings, SubmitDraft,
};
use serde_json::json;
use std::collections::VecDeque;
use std::num::NonZeroU32;
use std::sync::{Arc, Mutex};

struct DummyToolCtx {
    cid: ConversationId,
    tid: TaskId,
    now_ms: u64,
    call_id: String,
    wake: Option<WakeReason>,
    checkpoint: Option<JsonValue>,
}

impl HookContext for DummyToolCtx {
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
        _name: &'a str,
        candidate: JsonValue,
    ) -> BoxFuture<'a, Result<JsonValue, ExtensionError>> {
        Box::pin(async move { Ok(candidate) })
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

impl ToolWrapContext for DummyToolCtx {
    fn call_id(&self) -> &str {
        &self.call_id
    }

    fn wake(&self) -> Option<&WakeReason> {
        self.wake.as_ref()
    }

    fn checkpoint(&self) -> Option<&JsonValue> {
        self.checkpoint.as_ref()
    }

    fn create_owned_conversation(
        &self,
        _agent_patch: Option<AgentPatch>,
    ) -> BoxFuture<'_, Result<ConversationId, ExtensionError>> {
        Box::pin(async { Err(ExtensionError::unsupported("stub")) })
    }

    fn submit(
        &self,
        _conversation_id: ConversationId,
        _draft: ExtensionSubmitDraft,
    ) -> BoxFuture<'_, Result<SubmissionId, ExtensionError>> {
        Box::pin(async { Err(ExtensionError::unsupported("stub")) })
    }
}

struct DummyRunEndCtx {
    cid: ConversationId,
    now_ms: u64,
}

impl RunEndContext for DummyRunEndCtx {
    fn conversation_id(&self) -> ConversationId {
        self.cid
    }

    fn now_ms(&self) -> u64 {
        self.now_ms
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
}

struct StubExtPort {
    resolved: ResolvedAgent,
    registry: TaskRegistry,
}

impl GenerationExtensionPort for StubExtPort {
    fn resolve_agent(&self, _agent: &AgentState) -> ResolvedAgent {
        self.resolved.clone()
    }

    fn task_registry(&self) -> TaskRegistry {
        self.registry.clone()
    }

    fn tool_context<'a>(
        &self,
        runtime: &'a TaskRuntime,
        options: ToolContextOptions,
    ) -> Box<dyn ToolWrapContext + 'a> {
        Box::new(DummyToolCtx {
            cid: runtime.conversation_id(),
            tid: runtime.task_id(),
            now_ms: runtime.now_ms(),
            call_id: options.call_id,
            wake: options.wake,
            checkpoint: options.checkpoint,
        })
    }

    fn run_end_context(&self, conversation_id: ConversationId) -> Box<dyn RunEndContext> {
        Box::new(DummyRunEndCtx {
            cid: conversation_id,
            now_ms: 0,
        })
    }
}

impl ToolExtensionPort for StubExtPort {
    fn resolve_agent(&self, _agent: &AgentState) -> ResolvedAgent {
        self.resolved.clone()
    }

    fn tool_context<'a>(
        &self,
        runtime: &'a TaskRuntime,
        options: ToolContextOptions,
    ) -> Box<dyn ToolWrapContext + 'a> {
        Box::new(DummyToolCtx {
            cid: runtime.conversation_id(),
            tid: runtime.task_id(),
            now_ms: runtime.now_ms(),
            call_id: options.call_id,
            wake: options.wake,
            checkpoint: options.checkpoint,
        })
    }
}

struct ScriptedModel {
    responses: Mutex<VecDeque<(Vec<ModelStreamEvent>, ModelResponse)>>,
}

impl ScriptedModel {
    fn new(responses: Vec<(Vec<ModelStreamEvent>, ModelResponse)>) -> Self {
        Self {
            responses: Mutex::new(VecDeque::from(responses)),
        }
    }
}

impl GenerationModelPort for ScriptedModel {
    fn model_info(&self, model: &ModelRef) -> Option<ModelInfo> {
        Some(ModelInfo {
            api: "test".to_owned(),
            provider: model.provider().to_owned(),
            model_id: model.model_id().to_owned(),
            context_window: 100_000,
            max_output_tokens: 4_096,
            supports_reasoning: true,
            input_modalities: Vec::new(),
        })
    }

    fn complete_streaming<'a>(
        &'a self,
        _request: &'a ModelRequest,
        _options: &'a ModelCallOptions,
        on_event: ModelStreamSink,
    ) -> BoxFuture<'a, Result<ModelResponse, ModelProviderError>> {
        let item = self.responses.lock().ok().and_then(|mut q| q.pop_front());
        Box::pin(async move {
            let Some((events, resp)) = item else {
                return Err(ModelProviderError::fatal("no scripted response left"));
            };
            for ev in events {
                on_event(ev).await;
            }
            Ok(resp)
        })
    }

    fn fetch_deferred<'a>(
        &'a self,
        _handle: &'a DeferredHandle,
        _options: &'a ModelCallOptions,
    ) -> BoxFuture<'a, Result<DeferredPollOutcome, ModelProviderError>> {
        Box::pin(async { Err(ModelProviderError::unsupported("no deferred")) })
    }

    fn cancel_deferred<'a>(
        &'a self,
        _handle: &'a DeferredHandle,
        _options: &'a ModelCallOptions,
    ) -> BoxFuture<'a, Result<(), ModelProviderError>> {
        Box::pin(async { Ok(()) })
    }
}

fn assistant_text(text: &str) -> ModelResponse {
    ModelResponse {
        message: AssistantMessage {
            api: "test".to_owned(),
            provider: "default".to_owned(),
            model: "model".to_owned(),
            content: vec![AssistantContentBlock::text(text)],
            usage: ModelUsage {
                input_tokens: 10,
                output_tokens: 5,
                total_tokens: 15,
                ..ModelUsage::default()
            },
            stop_reason: AssistantStopReason::Stop,
            ..AssistantMessage::default()
        },
    }
}

fn assistant_tool_calls(calls: Vec<ToolCallBlock>) -> ModelResponse {
    ModelResponse {
        message: AssistantMessage {
            api: "test".to_owned(),
            provider: "default".to_owned(),
            model: "model".to_owned(),
            content: calls
                .into_iter()
                .map(AssistantContentBlock::ToolCall)
                .collect(),
            usage: ModelUsage {
                input_tokens: 12,
                output_tokens: 8,
                total_tokens: 20,
                ..ModelUsage::default()
            },
            stop_reason: AssistantStopReason::ToolUse,
            ..AssistantMessage::default()
        },
    }
}

struct PrepareAndRecordTool {
    name: String,
    execution_mode: Option<ToolExecutionMode>,
    terminate: bool,
    seen_args: Arc<Mutex<Vec<JsonObject>>>,
}

impl ToolHandler for PrepareAndRecordTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: self.name.clone(),
            description: "test tool".to_owned(),
            parameters_schema: json!({
                "type": "object",
                "required": ["normalized"],
                "properties": {
                    "normalized": { "type": "string" }
                }
            }),
            execution_mode: self.execution_mode,
            ..ToolDescriptor::default()
        }
    }

    fn prepare_arguments(&self, mut raw: JsonObject) -> JsonObject {
        if let Some(v) = raw.remove("raw_input") {
            raw.insert("normalized".to_owned(), v);
        }
        raw
    }

    fn execute<'a>(
        &'a self,
        arguments: &'a JsonObject,
        _ctx: &'a ToolExecutionContext<'a>,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        if let Ok(mut guard) = self.seen_args.lock() {
            guard.push(arguments.clone());
        }
        let terminate = self.terminate;
        Box::pin(async move {
            Ok(ToolExecutionOutput::Result {
                output: Some(vec![ToolResultContentBlock::text("tool ok")]),
                structured_output: None,
                details: None,
                diagnostics: Vec::new(),
                usage: Some(ModelUsage {
                    input_tokens: 3,
                    output_tokens: 2,
                    total_tokens: 5,
                    ..ModelUsage::default()
                }),
                is_error: false,
                control: ToolControl {
                    terminate,
                    handoff: None,
                    add_tools: Vec::new(),
                },
            })
        })
    }
}

struct LifecycleRecorderHook {
    after_tool_calls: Arc<Mutex<Vec<(String, bool)>>>,
    after_run_summaries: Arc<Mutex<Vec<RunSummary>>>,
    run_ends: Arc<Mutex<Vec<RunEnd>>>,
    yield_continue_once: Arc<Mutex<Option<String>>>,
}

impl ExtensionHooks for LifecycleRecorderHook {
    fn after_tool<'a>(
        &'a self,
        call: &'a ToolHookCall,
        input: &'a AfterToolInput,
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<Option<AfterToolDecision>, ExtensionError>> {
        if let Ok(mut guard) = self.after_tool_calls.lock() {
            guard.push((call.id.clone(), input.is_error));
        }
        Box::pin(async { Ok(None) })
    }

    fn on_yield<'a>(
        &'a self,
        _answer: &'a AssistantMessage,
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<Option<YieldHookDecision>, ExtensionError>> {
        let next = self
            .yield_continue_once
            .lock()
            .ok()
            .and_then(|mut opt| opt.take());
        Box::pin(async move {
            Ok(next.map(|text| YieldHookDecision::Continue {
                content: vec![UserContentBlock::text(text)],
            }))
        })
    }

    fn after_run<'a>(
        &'a self,
        summary: &'a RunSummary,
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<Vec<HookTaskRequest>, ExtensionError>> {
        if let Ok(mut guard) = self.after_run_summaries.lock() {
            guard.push(summary.clone());
        }
        Box::pin(async { Ok(Vec::new()) })
    }

    fn on_run_end<'a>(
        &'a self,
        end: &'a RunEnd,
        _ctx: &'a dyn RunEndContext,
    ) -> BoxFuture<'a, Result<(), ExtensionError>> {
        if let Ok(mut guard) = self.run_ends.lock() {
            guard.push(end.clone());
        }
        Box::pin(async { Ok(()) })
    }
}

fn setup_session(
    resolved: ResolvedAgent,
    responses: Vec<(Vec<ModelStreamEvent>, ModelResponse)>,
    settings: &HarnessSettings,
    reports: Arc<Mutex<Vec<HarnessReport>>>,
) -> (Session, TaskScheduler) {
    let storage: Arc<dyn Storage> = Arc::new(SqliteStorage::open_in_memory().expect("open sqlite"));
    let clock = Arc::new(SimClock::new(1_000));
    let session = Session::open(
        storage,
        SessionOptions {
            clock,
            read_only: false,
            document_retention_ms: 600_000,
            default_persist_within_ms: 500,
        },
    )
    .expect("open session");

    let registry = TaskRegistry::new();
    let ext_port = Arc::new(StubExtPort {
        resolved,
        registry: registry.clone(),
    });
    let model_port: Arc<dyn GenerationModelPort> = Arc::new(ScriptedModel::new(responses));
    let reporter = Reporter::new(Some(Arc::new(move |r| {
        if let Ok(mut g) = reports.lock() {
            g.push(r);
        }
    })));

    let _g1 = registry
        .register(Arc::new(GenerationTaskHandler::new(
            session.clone(),
            model_port,
            Arc::<StubExtPort>::clone(&ext_port),
            settings.clone(),
            reporter.clone(),
        )))
        .expect("register generation");
    let _g2 = registry
        .register(Arc::new(ToolTaskHandler::new(
            session.clone(),
            ext_port,
            settings.clone(),
            reporter,
        )))
        .expect("register tool");

    let scheduler = TaskScheduler::new(
        session.clone(),
        registry,
        SchedulerOptions {
            restart_limit: settings.restart_limit,
            limits_restarts: Some(Arc::new(scheduler_limits_restarts)),
            ..SchedulerOptions::default()
        },
    );
    (session, scheduler)
}

#[tokio::test]
async fn prepare_arguments_and_arguments_error_and_terminate_route_through_after_run() {
    let seen_args = Arc::new(Mutex::new(Vec::new()));
    let after_tool_calls = Arc::new(Mutex::new(Vec::new()));
    let after_run_summaries = Arc::new(Mutex::new(Vec::new()));
    let run_ends = Arc::new(Mutex::new(Vec::new()));

    let tool = Arc::new(PrepareAndRecordTool {
        name: "norm_tool".to_owned(),
        execution_mode: None,
        terminate: true,
        seen_args: Arc::clone(&seen_args),
    });
    let hook = Arc::new(LifecycleRecorderHook {
        after_tool_calls: Arc::clone(&after_tool_calls),
        after_run_summaries: Arc::clone(&after_run_summaries),
        run_ends: Arc::clone(&run_ends),
        yield_continue_once: Arc::new(Mutex::new(None)),
    });

    let mut resolved = ResolvedAgent::default();
    resolved.tools.insert(
        "norm_tool".to_owned(),
        Arc::new(ResolvedTool::from_handler(tool).expect("compile norm_tool")),
    );
    resolved.hooks.push(hook);

    let mut bad_call = ToolCallBlock::new("c_bad", "norm_tool", JsonObject::new());
    bad_call.arguments_error = Some("malformed json".to_owned());

    let mut raw_args = JsonObject::new();
    raw_args.insert("raw_input".to_owned(), json!("hello"));
    let good_call = ToolCallBlock::new("c_good", "norm_tool", raw_args);

    let responses = vec![(Vec::new(), assistant_tool_calls(vec![bad_call, good_call]))];
    let settings = HarnessSettings::default();
    let (session, scheduler) = setup_session(
        resolved,
        responses,
        &settings,
        Arc::new(Mutex::new(Vec::new())),
    );

    let cid = create_conversation(&session, ConversationOwnership::Ownerless, None)
        .await
        .expect("create conv");
    let _out = submit(
        &session,
        &settings,
        cid,
        SubmitDraft::input_text("run tools"),
    )
    .await
    .expect("submit");

    scheduler.run_until_idle().await.expect("run until idle");

    let recorded_args = seen_args.lock().expect("lock args").clone();
    assert_eq!(
        recorded_args.len(),
        1,
        "only valid prepared call should execute (arguments_error call must not execute)"
    );
    assert_eq!(
        recorded_args
            .first()
            .and_then(|a| a.get("normalized"))
            .and_then(JsonValue::as_str),
        Some("hello"),
        "prepare_arguments must transform raw_input into normalized before validation"
    );

    let hook_tools = after_tool_calls.lock().expect("lock after_tool").clone();
    assert!(
        hook_tools
            .iter()
            .any(|(id, is_err)| id == "c_bad" && *is_err),
        "arguments_error call must still pass through after_tool with is_error=true"
    );
    assert!(
        hook_tools
            .iter()
            .any(|(id, is_err)| id == "c_good" && !*is_err),
        "prepared tool call must pass through after_tool with is_error=false"
    );
}

#[tokio::test]
async fn terminate_tool_routes_through_finish_after_run_and_on_run_end() {
    let after_run_summaries = Arc::new(Mutex::new(Vec::new()));
    let run_ends = Arc::new(Mutex::new(Vec::new()));

    let tool = Arc::new(PrepareAndRecordTool {
        name: "finisher".to_owned(),
        execution_mode: None,
        terminate: true,
        seen_args: Arc::new(Mutex::new(Vec::new())),
    });
    let hook = Arc::new(LifecycleRecorderHook {
        after_tool_calls: Arc::new(Mutex::new(Vec::new())),
        after_run_summaries: Arc::clone(&after_run_summaries),
        run_ends: Arc::clone(&run_ends),
        yield_continue_once: Arc::new(Mutex::new(None)),
    });

    let mut resolved = ResolvedAgent::default();
    resolved.tools.insert(
        "finisher".to_owned(),
        Arc::new(ResolvedTool::from_handler(tool).expect("compile finisher")),
    );
    resolved.hooks.push(hook);

    let mut args = JsonObject::new();
    args.insert("normalized".to_owned(), json!("done"));
    let call = ToolCallBlock::new("c_term", "finisher", args);

    let settings = HarnessSettings::default();
    let (session, scheduler) = setup_session(
        resolved,
        vec![(Vec::new(), assistant_tool_calls(vec![call]))],
        &settings,
        Arc::new(Mutex::new(Vec::new())),
    );
    let cid = create_conversation(&session, ConversationOwnership::Ownerless, None)
        .await
        .expect("create conv");
    let _out = submit(&session, &settings, cid, SubmitDraft::input_text("finish"))
        .await
        .expect("submit");
    scheduler.run_until_idle().await.expect("run");

    let summaries = after_run_summaries.lock().expect("lock summaries").clone();
    assert_eq!(
        summaries.len(),
        1,
        "Terminate must route through Finish and invoke after_run"
    );
    assert_eq!(
        summaries.first().map(|s| s.reason),
        Some(RunAnswerReason::Terminate),
        "after_run summary reason must be RunAnswerReason::Terminate"
    );

    let ends = run_ends.lock().expect("lock run_ends").clone();
    assert!(
        matches!(
            ends.first(),
            Some(RunEnd::Answered {
                summary: RunSummary {
                    reason: RunAnswerReason::Terminate,
                    ..
                },
                cut: None,
                ..
            })
        ),
        "on_run_end must be invoked with Answered(Terminate)"
    );
}

#[tokio::test]
async fn turn_limit_routes_through_on_yield_and_continuation_resets_budget() {
    let seen_args = Arc::new(Mutex::new(Vec::new()));
    let tool = Arc::new(PrepareAndRecordTool {
        name: "step_tool".to_owned(),
        execution_mode: None,
        terminate: false,
        seen_args: Arc::clone(&seen_args),
    });
    let hook = Arc::new(LifecycleRecorderHook {
        after_tool_calls: Arc::new(Mutex::new(Vec::new())),
        after_run_summaries: Arc::new(Mutex::new(Vec::new())),
        run_ends: Arc::new(Mutex::new(Vec::new())),
        yield_continue_once: Arc::new(Mutex::new(Some("keep going".to_owned()))),
    });
    let mut resolved = ResolvedAgent::default();
    resolved.tools.insert(
        "step_tool".to_owned(),
        Arc::new(ResolvedTool::from_handler(tool).expect("compile step_tool")),
    );
    resolved.hooks.push(hook);

    let mut args = JsonObject::new();
    args.insert("normalized".to_owned(), json!("x"));
    let responses = vec![
        (
            Vec::new(),
            assistant_tool_calls(vec![ToolCallBlock::new("t1", "step_tool", args.clone())]),
        ),
        (
            Vec::new(),
            assistant_tool_calls(vec![ToolCallBlock::new("t2", "step_tool", args.clone())]),
        ),
        (
            Vec::new(),
            assistant_tool_calls(vec![ToolCallBlock::new("t3", "step_tool", args)]),
        ),
        (Vec::new(), assistant_text("final answer after reset")),
    ];

    let settings = HarnessSettings {
        default_max_turns: NonZeroU32::new(2).expect("2 is non-zero"),
        ..HarnessSettings::default()
    };
    let (session, scheduler) = setup_session(
        resolved,
        responses,
        &settings,
        Arc::new(Mutex::new(Vec::new())),
    );
    let cid = create_conversation(&session, ConversationOwnership::Ownerless, None)
        .await
        .expect("create conv");
    let _out = submit(&session, &settings, cid, SubmitDraft::input_text("go"))
        .await
        .expect("submit");
    scheduler.run_until_idle().await.expect("run");

    assert_eq!(
        seen_args.lock().expect("lock args").len(),
        3,
        "continuation after turn_limit must reset max_turns budget and allow another tool round"
    );
    let live: LiveState = read_doc_typed(&session, cid, DOC_LIVE)
        .await
        .expect("read live");
    assert!(
        live.run_failure.is_none(),
        "successful continuation must end without run_failure"
    );
}

#[expect(
    clippy::too_many_lines,
    reason = "end-to-end tool round sequential override and abort hook test"
)]
#[tokio::test]
async fn per_tool_sequential_overrides_parallel_round_and_abort_runs_after_tool() {
    let after_tool_calls = Arc::new(Mutex::new(Vec::new()));
    let seq_tool = Arc::new(PrepareAndRecordTool {
        name: "seq_only".to_owned(),
        execution_mode: Some(ToolExecutionMode::Sequential),
        terminate: false,
        seen_args: Arc::new(Mutex::new(Vec::new())),
    });
    let par_tool = Arc::new(PrepareAndRecordTool {
        name: "par_ok".to_owned(),
        execution_mode: None,
        terminate: false,
        seen_args: Arc::new(Mutex::new(Vec::new())),
    });
    let hook = Arc::new(LifecycleRecorderHook {
        after_tool_calls: Arc::clone(&after_tool_calls),
        after_run_summaries: Arc::new(Mutex::new(Vec::new())),
        run_ends: Arc::new(Mutex::new(Vec::new())),
        yield_continue_once: Arc::new(Mutex::new(None)),
    });

    let mut resolved = ResolvedAgent::default();
    resolved.tools.insert(
        "seq_only".to_owned(),
        Arc::new(ResolvedTool::from_handler(seq_tool).expect("compile seq_only")),
    );
    resolved.tools.insert(
        "par_ok".to_owned(),
        Arc::new(ResolvedTool::from_handler(par_tool).expect("compile par_ok")),
    );
    resolved.hooks.push(hook);

    let mut args = JsonObject::new();
    args.insert("normalized".to_owned(), json!("v"));
    let responses = vec![(
        Vec::new(),
        assistant_tool_calls(vec![
            ToolCallBlock::new("c1", "par_ok", args.clone()),
            ToolCallBlock::new("c2", "seq_only", args),
        ]),
    )];

    let settings = HarnessSettings {
        tool_execution_mode: ToolExecutionMode::Parallel,
        ..HarnessSettings::default()
    };
    let (session, scheduler) = setup_session(
        resolved,
        responses,
        &settings,
        Arc::new(Mutex::new(Vec::new())),
    );
    let cid = create_conversation(&session, ConversationOwnership::Ownerless, None)
        .await
        .expect("create conv");
    let _out = submit(&session, &settings, cid, SubmitDraft::input_text("go"))
        .await
        .expect("submit");

    let _s1 = scheduler
        .step_once()
        .await
        .expect("prepare -> request -> tools");

    let live: LiveState = read_doc_typed(&session, cid, DOC_LIVE)
        .await
        .expect("read live");
    assert_eq!(
        live.tools.len(),
        2,
        "both tool slots must be registered in sys.live"
    );
    assert!(
        live.tools.first().is_some_and(|s| s.task_id.is_some()),
        "first tool must be spawned immediately"
    );
    assert!(
        live.tools.get(1).is_some_and(|s| s.task_id.is_none()),
        "second tool must remain pending because seq_only forces sequential round"
    );

    let _abort = abort_conversation(&scheduler, cid, AbortScope::ForegroundOnly)
        .await
        .expect("abort conv");
    scheduler.run_until_idle().await.expect("drain abort");

    let hook_calls = after_tool_calls.lock().expect("lock after_tool").clone();
    assert!(
        hook_calls.iter().any(|(id, is_err)| id == "c1" && *is_err),
        "started tool task c1 aborted by user must invoke after_tool"
    );
    assert!(
        !hook_calls.iter().any(|(id, _)| id == "c2"),
        "unstarted pending call c2 synthesized by generation abort must skip after_tool"
    );

    let entries = session
        .scan_entries(
            &EntryQuery {
                conversation_id: cid,
                min_entry_id: None,
                max_entry_id: None,
                order: ScanOrder::Ascending,
            },
            50,
            None,
        )
        .await
        .expect("scan entries");
    let result_count = entries
        .items
        .iter()
        .filter(|e| e.kind == ENTRY_TOOL_RESULT)
        .count();
    assert_eq!(
        result_count, 2,
        "both c1 (tool abort) and c2 (generation synthesized abort) must write sys.tool-result"
    );
}

#[expect(
    clippy::too_many_lines,
    reason = "seeds answered finish task at restart limit and verifies completion and run_end"
)]
#[tokio::test]
async fn builtin_restart_limit_preserves_answered_finish_phase() {
    let run_ends = Arc::new(Mutex::new(Vec::new()));
    let hook = Arc::new(LifecycleRecorderHook {
        after_tool_calls: Arc::new(Mutex::new(Vec::new())),
        after_run_summaries: Arc::new(Mutex::new(Vec::new())),
        run_ends: Arc::clone(&run_ends),
        yield_continue_once: Arc::new(Mutex::new(None)),
    });
    let mut resolved = ResolvedAgent::default();
    resolved.hooks.push(hook);

    let settings = HarnessSettings {
        restart_limit: Some(2),
        ..HarnessSettings::default()
    };
    let (session, scheduler) = setup_session(
        resolved,
        Vec::new(),
        &settings,
        Arc::new(Mutex::new(Vec::new())),
    );
    let cid = create_conversation(&session, ConversationOwnership::Ownerless, None)
        .await
        .expect("create conv");

    let (gen_id, answer_eid) = session
        .commit(CommitOptions::default(), move |tx| {
            tx.write(move |w| {
                let ans = ModelMessage::assistant(AssistantMessage {
                    provider: "default".to_owned(),
                    model: "model".to_owned(),
                    content: vec![AssistantContentBlock::text("already answered")],
                    stop_reason: AssistantStopReason::Stop,
                    ..AssistantMessage::default()
                });
                let ans_eid = w.append_entry(
                    cid,
                    pcode_durable_engine::EntryDraft {
                        kind: "sys.assistant".to_owned(),
                        model: Some(vec![ans]),
                        data: None,
                        head: None,
                        edits: Vec::new(),
                        by_task_id: None,
                    },
                )?;
                let cp = GenerationCheckpoint::Finish { answer: ans_eid }.to_json()?;
                let tid = w.create_task(
                    TASK_GENERATION,
                    3,
                    json!({}),
                    cp,
                    &TaskCreateOptions {
                        ownership: TaskOwnership::Conversation,
                        conversation_id: cid,
                        background: false,
                        abandon_on_restart: false,
                    },
                )?;
                let mut rec = w.candidate_task(tid)?.expect("task exists");
                rec.restarts = 2;
                w.upsert_task(rec)?;
                mutate_doc_in_tx::<LiveState, _, _>(w, cid, &live_doc_spec(), |live| {
                    live.run = Some(RunState::new_active(tid, Vec::new(), Some(ans_eid)));
                    Ok(())
                })?;
                Ok((tid, ans_eid))
            })
        })
        .await
        .expect("seed finish task at restart limit");

    scheduler.run_until_idle().await.expect("run");

    let task = session
        .get_task_published(gen_id)
        .await
        .expect("get task")
        .expect("exists");
    assert!(
        matches!(
            task.envelope,
            TaskEnvelopeState::Terminal {
                outcome: TaskOutcome::Completed { .. }
            }
        ),
        "Finish phase at restart_limit must preserve answer and complete normally"
    );

    let live: LiveState = read_doc_typed(&session, cid, DOC_LIVE)
        .await
        .expect("read live");
    assert!(
        live.run_failure.is_none(),
        "answered restart_limit must not record run_failure"
    );

    let ends = run_ends.lock().expect("lock ends").clone();
    assert!(
        matches!(
            ends.first(),
            Some(RunEnd::Answered {
                summary: RunSummary { answer, .. },
                cut: Some(RunCut::RestartLimit),
                ..
            }) if *answer == answer_eid
        ),
        "on_run_end must report Answered with cut=RestartLimit"
    );
}

#[expect(
    clippy::too_many_lines,
    reason = "verifies task-owned agent inheritance and cascading inbox withdrawal across child conversation"
)]
#[tokio::test]
async fn create_conversation_patch_inheritance_and_cascading_abort() {
    let settings = HarnessSettings::default();
    let (session, scheduler) = setup_session(
        ResolvedAgent::default(),
        Vec::new(),
        &settings,
        Arc::new(Mutex::new(Vec::new())),
    );

    let parent_patch = AgentPatch {
        cwd: FieldPatch::Set("/workspace/app".to_owned()),
        max_turns: FieldPatch::Set(NonZeroU32::new(7).expect("nonzero")),
        instructions: FieldPatch::Set("parent rules".to_owned()),
        ..AgentPatch::default()
    };
    let parent_cid = create_conversation(
        &session,
        ConversationOwnership::Ownerless,
        Some(parent_patch),
    )
    .await
    .expect("create parent");

    let owner_tid = session
        .commit(CommitOptions::default(), move |tx| {
            tx.write(move |w| {
                w.create_task(
                    "ext.parent_worker",
                    1,
                    json!({}),
                    json!({ "phase": "run" }),
                    &TaskCreateOptions {
                        ownership: TaskOwnership::Conversation,
                        conversation_id: parent_cid,
                        background: false,
                        abandon_on_restart: false,
                    },
                )
            })
        })
        .await
        .expect("create owner task");

    let child_patch = AgentPatch {
        instructions: FieldPatch::Set("child override".to_owned()),
        ..AgentPatch::default()
    };
    let child_cid = create_conversation(
        &session,
        ConversationOwnership::Task(ConversationOwner {
            task_id: owner_tid,
            conversation_id: parent_cid,
        }),
        Some(child_patch),
    )
    .await
    .expect("create task-owned child");

    let child_agent: AgentState = read_doc_typed(&session, child_cid, DOC_AGENT)
        .await
        .expect("read child agent");
    assert_eq!(
        child_agent.cwd.as_deref(),
        Some("/workspace/app"),
        "child must inherit parent cwd"
    );
    assert_eq!(
        child_agent.max_turns,
        NonZeroU32::new(7),
        "child must inherit parent max_turns"
    );
    assert_eq!(
        child_agent.instructions.as_deref(),
        Some("child override"),
        "child patch must override instructions"
    );

    session
        .commit(CommitOptions::default(), move |tx| {
            tx.write(move |w| {
                mutate_doc_in_tx::<LiveState, _, _>(w, child_cid, &live_doc_spec(), |live| {
                    live.run = Some(RunState::new_active(owner_tid, Vec::new(), None));
                    Ok(())
                })
            })
        })
        .await
        .expect("mark child busy");

    let withdraw_sub = submit(
        &session,
        &settings,
        child_cid,
        SubmitDraft::Input {
            content: vec![UserContentBlock::text("queued to withdraw")],
            request_id: Some("req-w".to_owned()),
            when_busy: WhenBusy::Steer,
            when_idle: WhenIdle::Start,
            on_abort: OnAbortPolicy::Withdraw,
            entry_kind: None,
            entry_data: None,
            notify: None,
        },
    )
    .await
    .expect("queue withdraw input");
    let keep_sub = submit(
        &session,
        &settings,
        child_cid,
        SubmitDraft::Input {
            content: vec![UserContentBlock::text("queued to keep")],
            request_id: Some("req-k".to_owned()),
            when_busy: WhenBusy::FollowUp,
            when_idle: WhenIdle::Start,
            on_abort: OnAbortPolicy::Keep,
            entry_kind: None,
            entry_data: None,
            notify: None,
        },
    )
    .await
    .expect("queue keep input");

    let abort_res = abort_conversation(&scheduler, parent_cid, AbortScope::ForegroundOnly)
        .await
        .expect("cascade abort");
    assert_eq!(
        abort_res.withdrawn.len(),
        1,
        "cascade abort must withdraw child's Withdraw item while keeping Keep item"
    );
    assert_eq!(
        abort_res.withdrawn.first().map(|w| w.conversation_id),
        Some(child_cid),
        "withdrawn item must be attributed to child conversation"
    );
    assert_eq!(
        abort_res.withdrawn.first().map(|w| w.item.submission_id()),
        Some(withdraw_sub.submission_id),
        "withdrawn submission id must match"
    );

    let child_inbox: InboxState = read_doc_typed(&session, child_cid, DOC_INBOX)
        .await
        .expect("read child inbox");
    assert_eq!(
        child_inbox.items.len(),
        1,
        "on_abort=Keep item must remain in child inbox"
    );
    assert_eq!(
        child_inbox
            .items
            .first()
            .map(pcode_harness_public::InboxItem::submission_id),
        Some(keep_sub.submission_id),
        "remaining item must be the Keep submission"
    );
}

#[expect(
    clippy::too_many_lines,
    reason = "verifies incremental watch_conversation_view trimming, SQL pushdown parity, and session_usage summation"
)]
#[tokio::test]
async fn incremental_conversation_view_watch_trims_window_and_session_usage_sums_all() {
    let settings = HarnessSettings::default();
    let (session, _scheduler) = setup_session(
        ResolvedAgent::default(),
        Vec::new(),
        &settings,
        Arc::new(Mutex::new(Vec::new())),
    );
    let parent_cid = create_conversation(&session, ConversationOwnership::Ownerless, None)
        .await
        .expect("create parent");
    let child_cid = create_conversation(&session, ConversationOwnership::Ownerless, None)
        .await
        .expect("create second conv");

    let win = ConversationWindow::try_new(None, 2, 3).expect("valid window");
    let mut watch = watch_conversation_view(&session, parent_cid, win)
        .await
        .expect("watch view");
    assert_eq!(
        watch.view().entries.len(),
        0,
        "initial parent view must be empty"
    );

    for idx in 1..=4 {
        let draft = SubmitDraft::Write {
            draft: pcode_durable_engine::EntryDraft {
                kind: "app.note".to_owned(),
                model: None,
                data: Some(json!({ "n": idx })),
                head: None,
                edits: Vec::new(),
                by_task_id: None,
            },
            request_id: Some(format!("note-{idx}")),
            notify: None,
        };
        let settings_ref = settings.clone();
        let _outcome = session
            .commit(CommitOptions::default(), move |tx| {
                let prepared =
                    prepare_admit(&tx, &settings_ref, parent_cid, draft).expect("prepare_admit");
                tx.write(move |w| Ok(commit_admit(w, prepared).expect("commit_admit")))
            })
            .await
            .expect("commit note");
        let _next = watch.next_view().await.expect("receive view update");
    }

    assert_eq!(
        watch.view().entries.len(),
        2,
        "window exceeding max=3 must trim down to min=2"
    );
    assert!(
        watch.view().before.is_some(),
        "trimmed window must advance `before` cursor"
    );

    let fetched = conversation_view(&session, parent_cid, win)
        .await
        .expect("query conversation_view");
    assert_eq!(
        fetched.entries,
        watch.view().entries,
        "incremental watch entries must match SQL pushdown conversation_view"
    );
    assert_eq!(
        fetched.before,
        watch.view().before,
        "incremental watch before cursor must match SQL pushdown conversation_view"
    );

    session
        .commit(CommitOptions::default(), move |tx| {
            tx.write(move |w| {
                mutate_doc_in_tx::<UsageState, _, _>(w, parent_cid, &usage_doc_spec(), |u| {
                    u.record_model(
                        "p/m",
                        ModelUsage {
                            input_tokens: 100,
                            output_tokens: 50,
                            total_tokens: 150,
                            ..ModelUsage::default()
                        },
                    );
                    Ok(())
                })?;
                mutate_doc_in_tx::<UsageState, _, _>(w, child_cid, &usage_doc_spec(), |u| {
                    u.record_model(
                        "p/m",
                        ModelUsage {
                            input_tokens: 40,
                            output_tokens: 10,
                            total_tokens: 50,
                            ..ModelUsage::default()
                        },
                    );
                    u.record_tool(
                        "bash",
                        ModelUsage {
                            input_tokens: 5,
                            output_tokens: 5,
                            total_tokens: 10,
                            ..ModelUsage::default()
                        },
                    );
                    Ok(())
                })
            })
        })
        .await
        .expect("seed usage across conversations");

    let total = session_usage(&session).await.expect("query session_usage");
    assert_eq!(
        total.models.get("p/m").map(|u| u.total_tokens),
        Some(200),
        "session_usage must sum models usage across all conversations"
    );
    assert_eq!(
        total.tools.get("bash").map(|u| u.total_tokens),
        Some(10),
        "session_usage must sum tools usage across all conversations"
    );
}

async fn commit_note_and_optional_docs(
    session: &Session,
    settings: &HarnessSettings,
    cid: ConversationId,
    idx: u32,
    update_docs: bool,
) {
    let draft = SubmitDraft::Write {
        draft: pcode_durable_engine::EntryDraft {
            kind: "app.note".to_owned(),
            model: None,
            data: Some(json!({ "n": idx })),
            head: None,
            edits: Vec::new(),
            by_task_id: None,
        },
        request_id: Some(format!("lag-note-{idx}")),
        notify: None,
    };
    let settings_ref = settings.clone();
    let _outcome = session
        .commit(CommitOptions::default(), move |tx| {
            let prepared = prepare_admit(&tx, &settings_ref, cid, draft).expect("prepare_admit");
            tx.write(move |w| {
                let outcome = commit_admit(w, prepared).expect("commit_admit");
                if update_docs {
                    mutate_doc_in_tx::<AgentState, _, _>(w, cid, &agent_doc_spec(), |agent| {
                        agent.cwd = Some(format!("/after-lag-{idx}"));
                        agent.instructions = Some(format!("resynced-{idx}"));
                        Ok(())
                    })?;
                    mutate_doc_in_tx::<UsageState, _, _>(w, cid, &usage_doc_spec(), |usage| {
                        usage.record_model(
                            "lag/model",
                            ModelUsage {
                                input_tokens: u64::from(idx),
                                output_tokens: 1,
                                total_tokens: u64::from(idx).saturating_add(1),
                                ..ModelUsage::default()
                            },
                        );
                        Ok(())
                    })?;
                }
                Ok(outcome)
            })
        })
        .await
        .expect("commit note during lag test");
}

#[tokio::test]
async fn conversation_view_watch_resyncs_cleanly_after_lag_on_next_view() {
    let settings = HarnessSettings::default();
    let (session, _scheduler) = setup_session(
        ResolvedAgent::default(),
        Vec::new(),
        &settings,
        Arc::new(Mutex::new(Vec::new())),
    );
    let cid = create_conversation(&session, ConversationOwnership::Ownerless, None)
        .await
        .expect("create conv");
    let win = ConversationWindow::try_new(None, 3, 5).expect("valid window");
    let mut watch = watch_conversation_view(&session, cid, win)
        .await
        .expect("watch view");

    for idx in 1..=300_u32 {
        commit_note_and_optional_docs(&session, &settings, cid, idx, idx == 300).await;
    }

    let resynced = watch
        .next_view()
        .await
        .expect("next_view must resync cleanly instead of failing on WatchEnd::Lagged");
    let expected = conversation_view(&session, cid, win)
        .await
        .expect("query conversation_view");

    assert_eq!(
        resynced.entries, expected.entries,
        "resynced watch entries must match SQL pushdown conversation_view"
    );
    assert_eq!(
        resynced.before, expected.before,
        "resynced watch before cursor must match SQL pushdown conversation_view"
    );
    assert_eq!(
        resynced.docs.get(DOC_AGENT),
        expected.docs.get(DOC_AGENT),
        "resynced watch must carry latest sys.agent doc"
    );
    assert_eq!(
        resynced.docs.get(DOC_USAGE),
        expected.docs.get(DOC_USAGE),
        "resynced watch must carry latest sys.usage doc"
    );
    assert_eq!(
        resynced
            .docs
            .get(DOC_AGENT)
            .and_then(|d| d.get("cwd"))
            .and_then(JsonValue::as_str),
        Some("/after-lag-300"),
        "resynced sys.agent cwd must reflect commit 300"
    );
    assert_eq!(
        resynced
            .entries
            .last()
            .and_then(|e| e.data.as_ref())
            .and_then(|d| d.get("n"))
            .and_then(JsonValue::as_u64),
        Some(300),
        "resynced entries must end at commit 300"
    );

    commit_note_and_optional_docs(&session, &settings, cid, 301, true).await;
    let after_resync = watch
        .next_view()
        .await
        .expect("incremental updates must resume cleanly after resync");
    assert_eq!(
        after_resync
            .entries
            .last()
            .and_then(|e| e.data.as_ref())
            .and_then(|d| d.get("n"))
            .and_then(JsonValue::as_u64),
        Some(301),
        "incremental entry 301 must arrive after resync"
    );
    assert_eq!(
        after_resync
            .docs
            .get(DOC_AGENT)
            .and_then(|d| d.get("cwd"))
            .and_then(JsonValue::as_str),
        Some("/after-lag-301"),
        "incremental doc update 301 must arrive after resync"
    );
}

#[tokio::test]
async fn conversation_view_watch_try_next_view_reports_lag_and_resync_recovers() {
    let settings = HarnessSettings::default();
    let (session, _scheduler) = setup_session(
        ResolvedAgent::default(),
        Vec::new(),
        &settings,
        Arc::new(Mutex::new(Vec::new())),
    );
    let cid = create_conversation(&session, ConversationOwnership::Ownerless, None)
        .await
        .expect("create conv");
    let win = ConversationWindow::try_new(None, 2, 4).expect("valid window");
    let mut watch = watch_conversation_view(&session, cid, win)
        .await
        .expect("watch view");

    for idx in 1..=300_u32 {
        commit_note_and_optional_docs(&session, &settings, cid, idx, idx == 300).await;
    }

    assert_eq!(
        watch.try_next_view(),
        Some(Err(WatchEnd::Lagged)),
        "try_next_view must surface WatchEnd::Lagged when observer falls >256 commits behind"
    );

    let recovered = watch
        .resync()
        .await
        .expect("explicit resync must recover after WatchEnd::Lagged");
    let expected = conversation_view(&session, cid, win)
        .await
        .expect("query conversation_view");
    assert_eq!(
        recovered.entries, expected.entries,
        "recovered entries must match conversation_view"
    );
    assert_eq!(
        recovered.before, expected.before,
        "recovered before cursor must match conversation_view"
    );
    assert_eq!(
        recovered.docs.get(DOC_AGENT),
        expected.docs.get(DOC_AGENT),
        "recovered sys.agent doc must match conversation_view"
    );
    assert_eq!(
        recovered.docs.get(DOC_USAGE),
        expected.docs.get(DOC_USAGE),
        "recovered sys.usage doc must match conversation_view"
    );
}
