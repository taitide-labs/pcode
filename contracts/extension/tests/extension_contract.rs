use pcode_contracts_core::{
    AbortScope, BoxFuture, CancelSignal, CancelToken, ContractError, ConversationId,
    ConversationRecord, DocumentAddress, DocumentScopeKey, EntryDraft, EntryId, EntryPageQuery,
    EntryRecord, ModelUsage, Page, SignalKey, SignalSpec, SignalState, SubmissionId, TaskId,
    TaskOutcome, TaskRecord, ToolExecutionMode, WakeReason,
};
use pcode_delta::{JsonObject, JsonValue};
use pcode_extension::{
    AgentPatch, AgentSnapshot, BatchConversationTarget, ExtensionCommitBatch,
    ExtensionCommitReceipt, ExtensionError, ExtensionHooks, ExtensionSubmitDraft,
    ExtensionTaskRuntime, ExtensionTaskStep, ExtensionWriteOp, FieldPatch, HookContext,
    ModelProviderError, NextTool, OutputRetain, ParentCallRef, PromptInput, PromptSectionHandler,
    ReplayPolicy, RunAnswerReason, RunCut, RunEnd, RunSummary, ToolCaller, ToolDescriptor,
    ToolExecutionContext, ToolExecutionOutput, ToolHandler, ToolHookCall, ToolOutputLimits,
    ToolPark, ToolSubjectOutcome, ToolWrapContext, ToolWrapper, WrappedToolChain,
    execute_tool_chain,
};
use serde_json::json;
use std::error::Error;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, Waker};

fn poll_ready<T>(mut fut: BoxFuture<'_, T>) -> Option<T> {
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    match fut.as_mut().poll(&mut cx) {
        Poll::Ready(value) => Some(value),
        Poll::Pending => None,
    }
}

struct FlagSignal {
    cancelled: AtomicBool,
}

impl CancelSignal for FlagSignal {
    fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    fn cancelled(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {
            if !self.is_cancelled() {
                std::future::pending::<()>().await;
            }
        })
    }
}

struct MinimalHookContext {
    conv_id: ConversationId,
    task_id: TaskId,
}

impl HookContext for MinimalHookContext {
    fn conversation_id(&self) -> ConversationId {
        self.conv_id
    }

    fn task_id(&self) -> TaskId {
        self.task_id
    }

    fn now_ms(&self) -> u64 {
        1_000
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

struct StubToolWrapContext {
    conv_id: ConversationId,
    task_id: TaskId,
    call_id: String,
    cancel: Option<CancelToken>,
}

impl HookContext for StubToolWrapContext {
    fn conversation_id(&self) -> ConversationId {
        self.conv_id
    }

    fn task_id(&self) -> TaskId {
        self.task_id
    }

    fn now_ms(&self) -> u64 {
        2_000
    }

    fn cancel_token(&self) -> CancelToken {
        self.cancel.clone().unwrap_or_else(CancelToken::never)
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

impl ToolWrapContext for StubToolWrapContext {
    fn call_id(&self) -> &str {
        &self.call_id
    }

    fn wake(&self) -> Option<&WakeReason> {
        None
    }

    fn checkpoint(&self) -> Option<&JsonValue> {
        None
    }

    fn create_owned_conversation(
        &self,
        _agent_patch: Option<AgentPatch>,
    ) -> BoxFuture<'_, Result<ConversationId, ExtensionError>> {
        let conv_id = self.conv_id;
        Box::pin(async move { Ok(conv_id) })
    }

    fn submit(
        &self,
        _conversation_id: ConversationId,
        _draft: ExtensionSubmitDraft,
    ) -> BoxFuture<'_, Result<SubmissionId, ExtensionError>> {
        Box::pin(async {
            SubmissionId::new(1)
                .ok_or_else(|| ExtensionError::unavailable("invalid stub submission id"))
        })
    }
}

struct StubTaskRuntime {
    conv_id: ConversationId,
    task_id: TaskId,
    cancel: Option<CancelToken>,
}

impl HookContext for StubTaskRuntime {
    fn conversation_id(&self) -> ConversationId {
        self.conv_id
    }

    fn task_id(&self) -> TaskId {
        self.task_id
    }

    fn now_ms(&self) -> u64 {
        3_000
    }

    fn cancel_token(&self) -> CancelToken {
        self.cancel.clone().unwrap_or_else(CancelToken::never)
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

impl ExtensionTaskRuntime for StubTaskRuntime {
    fn memo_get<'a>(
        &'a self,
        _name: &'a str,
    ) -> BoxFuture<'a, Result<Option<JsonValue>, ExtensionError>> {
        Box::pin(async { Ok(None) })
    }

    fn commit(
        &self,
        _batch: ExtensionCommitBatch,
        _next_state: Option<ExtensionTaskStep>,
    ) -> BoxFuture<'_, Result<ExtensionCommitReceipt, ExtensionError>> {
        Box::pin(async { Ok(ExtensionCommitReceipt::default()) })
    }

    fn outcomes<'a>(
        &'a self,
        _ids: &'a [TaskId],
    ) -> BoxFuture<'a, Result<Vec<TaskOutcome>, ExtensionError>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    fn abort_owned(&self, _task_id: TaskId) -> BoxFuture<'_, Result<(), ExtensionError>> {
        Box::pin(async { Ok(()) })
    }

    fn get_task(
        &self,
        _task_id: TaskId,
    ) -> BoxFuture<'_, Result<Option<TaskRecord>, ExtensionError>> {
        Box::pin(async { Ok(None) })
    }

    fn wait_for_task(
        &self,
        _task_id: TaskId,
    ) -> BoxFuture<'_, Result<TaskOutcome, ExtensionError>> {
        Box::pin(async {
            Ok(TaskOutcome::Completed {
                result: JsonValue::Null,
            })
        })
    }

    fn report_error(&self, _message: String) {}
}

struct DefaultSection {
    key: String,
}

impl PromptSectionHandler for DefaultSection {
    fn key(&self) -> &str {
        &self.key
    }

    fn render<'a>(
        &'a self,
        _input: &'a PromptInput,
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Option<String>> {
        Box::pin(async { Some("body".to_owned()) })
    }
}

struct DefaultTool;

impl ToolHandler for DefaultTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "echo".to_owned(),
            description: "Echo input".to_owned(),
            parameters_schema: json!({ "type": "object" }),
            replay_policy: ReplayPolicy::Safe,
            execution_mode: Some(ToolExecutionMode::Sequential),
            output_limits: Some(ToolOutputLimits {
                max_bytes: Some(4096),
                max_lines: Some(200),
                retain: OutputRetain::Tail,
            }),
            deferred: true,
            namespace: Some("util".to_owned()),
            structured_output_schema: Some(json!({ "type": "string" })),
            ..ToolDescriptor::default()
        }
    }

    fn execute<'a>(
        &'a self,
        _arguments: &'a JsonObject,
        _ctx: &'a ToolExecutionContext<'a>,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        Box::pin(async { Ok(ToolExecutionOutput::text("ok")) })
    }
}

struct ParkingLeafTool {
    park: ToolPark,
    cancelled: Arc<AtomicBool>,
    observed_cancel_flag: Arc<AtomicBool>,
}

impl ToolHandler for ParkingLeafTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "waiter".to_owned(),
            description: "Parks or echoes".to_owned(),
            parameters_schema: json!({ "type": "object" }),
            ..ToolDescriptor::default()
        }
    }

    fn prepare_arguments(&self, mut raw: JsonObject) -> JsonObject {
        raw.insert("leaf".to_owned(), JsonValue::Bool(true));
        raw
    }

    fn execute<'a>(
        &'a self,
        arguments: &'a JsonObject,
        ctx: &'a ToolExecutionContext<'a>,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        let should_park = arguments
            .get("park")
            .and_then(JsonValue::as_bool)
            .unwrap_or(false);
        let park = self.park.clone();
        let observed_cancel = Arc::clone(&self.observed_cancel_flag);
        Box::pin(async move {
            observed_cancel.store(ctx.is_cancelled(), Ordering::SeqCst);
            if should_park {
                return Ok(ToolExecutionOutput::Park(ctx.park(park)));
            }
            let tag = arguments
                .get("tag")
                .and_then(JsonValue::as_str)
                .unwrap_or("none");
            Ok(ToolExecutionOutput::text(format!("leaf:{tag}")))
        })
    }

    fn cancel<'a>(
        &'a self,
        arguments: &'a JsonObject,
        _ctx: &'a dyn ToolWrapContext,
    ) -> BoxFuture<'a, Result<(), ExtensionError>> {
        let cancelled = Arc::clone(&self.cancelled);
        let has_flag = arguments
            .get("cancelFromWrapper")
            .and_then(JsonValue::as_bool)
            .unwrap_or(false);
        Box::pin(async move {
            cancelled.store(has_flag, Ordering::SeqCst);
            Ok(())
        })
    }

    fn subject(
        &self,
        arguments: &JsonObject,
        _outcome: Option<&ToolSubjectOutcome>,
    ) -> Option<JsonObject> {
        let mut subject = JsonObject::new();
        if let Some(tag) = arguments.get("tag") {
            subject.insert("target".to_owned(), tag.clone());
        }
        Some(subject)
    }
}

struct TracingWrapper {
    label: String,
    saw_park: Arc<AtomicBool>,
}

impl ToolWrapper for TracingWrapper {
    fn descriptor(&self, inner: &ToolDescriptor) -> ToolDescriptor {
        let mut desc = inner.clone();
        desc.description = format!("{}+{}", desc.description, self.label);
        desc
    }

    fn prepare_arguments(&self, mut raw: JsonObject, next: &dyn NextTool) -> JsonObject {
        raw.insert(format!("prep_{}", self.label), JsonValue::Bool(true));
        next.prepare_arguments(raw)
    }

    fn execute<'a>(
        &'a self,
        arguments: &'a JsonObject,
        ctx: &'a dyn ToolWrapContext,
        next: &'a dyn NextTool,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        let mut wrapped_args = arguments.clone();
        wrapped_args.insert("tag".to_owned(), JsonValue::String(self.label.clone()));
        let saw_park = Arc::clone(&self.saw_park);
        Box::pin(async move {
            let out = next.execute(&wrapped_args, ctx).await?;
            match out {
                ToolExecutionOutput::Park(ticket) => {
                    saw_park.store(true, Ordering::SeqCst);
                    Ok(ToolExecutionOutput::Park(ticket))
                }
                ToolExecutionOutput::Result {
                    output,
                    structured_output,
                    details,
                    diagnostics,
                    usage,
                    is_error,
                    control,
                } => Ok(ToolExecutionOutput::Result {
                    output,
                    structured_output,
                    details: details.or_else(|| Some(json!({ "wrappedBy": self.label }))),
                    diagnostics,
                    usage,
                    is_error,
                    control,
                }),
            }
        })
    }

    fn cancel<'a>(
        &'a self,
        arguments: &'a JsonObject,
        ctx: &'a dyn ToolWrapContext,
        next: &'a dyn NextTool,
    ) -> BoxFuture<'a, Result<(), ExtensionError>> {
        let mut next_args = arguments.clone();
        next_args.insert("cancelFromWrapper".to_owned(), JsonValue::Bool(true));
        Box::pin(async move { next.cancel(&next_args, ctx).await })
    }

    fn subject(
        &self,
        arguments: &JsonObject,
        outcome: Option<&ToolSubjectOutcome>,
        next: &dyn NextTool,
    ) -> Option<JsonObject> {
        let mut obj = next.subject(arguments, outcome)?;
        obj.insert("wrapper".to_owned(), JsonValue::String(self.label.clone()));
        Some(obj)
    }
}

struct DefaultHooks;

impl ExtensionHooks for DefaultHooks {}

struct InitConversationHooks {
    seed_entry_kind: String,
}

impl ExtensionHooks for InitConversationHooks {
    fn on_conversation_created(
        &self,
        record: &ConversationRecord,
    ) -> Result<ExtensionCommitBatch, ExtensionError> {
        let mut batch = ExtensionCommitBatch::new();
        batch.append_custom_entry(
            record.id,
            EntryDraft {
                kind: self.seed_entry_kind.clone(),
                model: None,
                data: Some(json!({ "convId": record.id.get() })),
                head: None,
                edits: Vec::new(),
                by_task_id: None,
            },
        );
        Ok(batch)
    }
}

#[test]
fn tool_wrap_context_default_task_outcomes_returns_unsupported() {
    let ctx = StubToolWrapContext {
        conv_id: ConversationId::new(1).expect("conv id"),
        task_id: TaskId::new(2).expect("task id"),
        call_id: "call-1".to_owned(),
        cancel: None,
    };
    let task_ids = [TaskId::new(10).expect("t10")];
    let res = poll_ready(ctx.task_outcomes(&task_ids))
        .expect("stub task_outcomes resolves synchronously");
    assert!(
        matches!(res, Err(ExtensionError::Unsupported { .. })),
        "default ToolWrapContext::task_outcomes must return Unsupported, got {res:?}"
    );
}

#[test]
fn execute_tool_chain_forwards_park_ticket_through_outer_wrapper() {
    let flag = Arc::new(FlagSignal {
        cancelled: AtomicBool::new(false),
    });
    let flag_clone = Arc::clone(&flag);
    let signal: Arc<dyn CancelSignal> = flag_clone;
    let cancel_token = CancelToken::from_signal(signal);

    let sleep_park = ToolPark::Sleep {
        checkpoint: json!({ "attempt": 1 }),
        until: Some(50_000),
        signals: vec![SignalKey::new("approval", "req-7").expect("signal key")],
    };
    let observed_cancel_flag = Arc::new(AtomicBool::new(false));
    let saw_park = Arc::new(AtomicBool::new(false));

    let leaf = Arc::new(ParkingLeafTool {
        park: sleep_park.clone(),
        cancelled: Arc::new(AtomicBool::new(false)),
        observed_cancel_flag: Arc::clone(&observed_cancel_flag),
    });
    let wrappers: Vec<Arc<dyn ToolWrapper>> = vec![Arc::new(TracingWrapper {
        label: "outer".to_owned(),
        saw_park: Arc::clone(&saw_park),
    })];
    let ctx = StubToolWrapContext {
        conv_id: ConversationId::new(1).expect("conv id"),
        task_id: TaskId::new(2).expect("task id"),
        call_id: "c-park".to_owned(),
        cancel: Some(cancel_token),
    };

    let mut park_args = JsonObject::new();
    park_args.insert("park".to_owned(), JsonValue::Bool(true));

    let park_out = poll_ready(execute_tool_chain(
        leaf.as_ref(),
        &wrappers,
        &park_args,
        &ctx,
    ))
    .expect("park future resolves synchronously")
    .expect("park chain succeeds");
    assert!(
        saw_park.load(Ordering::SeqCst),
        "outer wrapper must observe forwarded ParkTicket"
    );
    assert!(
        !observed_cancel_flag.load(Ordering::SeqCst),
        "leaf ToolExecutionContext must inherit uncancelled token"
    );
    match park_out {
        ToolExecutionOutput::Park(ticket) => {
            assert_eq!(ticket.call_id(), "c-park", "ticket.call_id() mismatch");
            assert_eq!(ticket.park(), &sleep_park, "ticket.park() mismatch");
            assert_eq!(
                ticket
                    .into_park_for_call("c-park")
                    .expect("matching call_id must unpack"),
                sleep_park,
                "ticket.into_park_for_call() mismatch"
            );
        }
        ToolExecutionOutput::Result { .. } => panic!("expected Park(ticket) output"),
    }

    let mismatched_out = poll_ready(execute_tool_chain(
        leaf.as_ref(),
        &wrappers,
        &park_args,
        &ctx,
    ))
    .expect("park future resolves synchronously")
    .expect("park chain succeeds");
    match mismatched_out {
        ToolExecutionOutput::Park(ticket) => {
            let err = ticket
                .into_park_for_call("c-other")
                .expect_err("mismatched call_id must be rejected");
            assert!(
                err.to_string().contains("c-park") && err.to_string().contains("c-other"),
                "mismatch error should identify both call_ids, got: {err}"
            );
        }
        ToolExecutionOutput::Result { .. } => panic!("expected Park(ticket) output"),
    }
}

#[test]
fn wrapped_tool_chain_decorates_descriptor_args_result_cancel_and_subject() {
    let flag = Arc::new(FlagSignal {
        cancelled: AtomicBool::new(true),
    });
    let flag_clone = Arc::clone(&flag);
    let signal: Arc<dyn CancelSignal> = flag_clone;
    let cancel_token = CancelToken::from_signal(signal);

    let cancelled = Arc::new(AtomicBool::new(false));
    let observed_cancel_flag = Arc::new(AtomicBool::new(false));
    let leaf = Arc::new(ParkingLeafTool {
        park: ToolPark::Sleep {
            checkpoint: json!({}),
            until: None,
            signals: Vec::new(),
        },
        cancelled: Arc::clone(&cancelled),
        observed_cancel_flag: Arc::clone(&observed_cancel_flag),
    });
    let ctx = StubToolWrapContext {
        conv_id: ConversationId::new(1).expect("conv id"),
        task_id: TaskId::new(2).expect("task id"),
        call_id: "c-res".to_owned(),
        cancel: Some(cancel_token),
    };

    let mut chain = WrappedToolChain::new(leaf);
    chain.wrap(Arc::new(TracingWrapper {
        label: "wrapped".to_owned(),
        saw_park: Arc::new(AtomicBool::new(false)),
    }));

    assert_eq!(
        chain.descriptor().description,
        "Parks or echoes+wrapped",
        "descriptor must fold innermost to outermost"
    );
    let prepared = chain.prepare_arguments(JsonObject::new());
    assert_eq!(
        prepared.get("prep_wrapped").and_then(JsonValue::as_bool),
        Some(true),
        "wrapper prepare_arguments must run"
    );
    assert_eq!(
        prepared.get("leaf").and_then(JsonValue::as_bool),
        Some(true),
        "leaf prepare_arguments must run after wrapper"
    );

    let res_out = poll_ready(chain.execute(&JsonObject::new(), &ctx))
        .expect("result future resolves synchronously")
        .expect("result chain succeeds");
    assert!(
        observed_cancel_flag.load(Ordering::SeqCst),
        "leaf ToolExecutionContext must observe cancelled token"
    );
    match res_out {
        ToolExecutionOutput::Result {
            output, details, ..
        } => {
            let text = output
                .as_deref()
                .and_then(|blocks| blocks.first())
                .and_then(|b| b.as_text());
            assert_eq!(
                text,
                Some("leaf:wrapped"),
                "wrapper must rewrite arguments passed to leaf"
            );
            assert_eq!(
                details,
                Some(json!({ "wrappedBy": "wrapped" })),
                "wrapper must attach result details"
            );
        }
        ToolExecutionOutput::Park(_) => panic!("expected Result output"),
    }

    poll_ready(chain.cancel(&JsonObject::new(), &ctx))
        .expect("cancel future resolves synchronously")
        .expect("cancel chain succeeds");
    assert!(
        cancelled.load(Ordering::SeqCst),
        "wrapper cancel must forward mutated args to leaf"
    );

    let subject = chain
        .subject(&JsonObject::new(), None)
        .expect("subject must be present");
    assert_eq!(
        subject.get("wrapper").and_then(JsonValue::as_str),
        Some("wrapped"),
        "wrapper must decorate subject"
    );
}

#[test]
fn extension_error_preserves_serde_json_source_and_eq_semantics() {
    let contract_err = SignalKey::new("", "k").expect_err("empty signal name fails");
    let from_contract: ExtensionError = contract_err.into();
    assert!(
        matches!(
            from_contract,
            ExtensionError::Contract(ContractError::InvalidSignalSpec { .. })
        ),
        "contract error variant mismatch"
    );
    assert!(
        from_contract.source().is_some(),
        "contract error must preserve source"
    );

    let model_err = ModelProviderError::Cancelled;
    let from_model: ExtensionError = model_err.into();
    assert!(
        matches!(
            from_model,
            ExtensionError::Model(ModelProviderError::Cancelled)
        ),
        "model error variant mismatch"
    );
    assert!(
        from_model.source().is_some(),
        "model error must preserve source"
    );

    let json_err =
        serde_json::from_str::<serde_json::Value>("{invalid").expect_err("invalid json fails");
    let expected_detail = json_err.to_string();
    let from_json: ExtensionError = json_err.into();
    assert!(
        matches!(from_json, ExtensionError::Serialization { .. }),
        "serde_json error must map to Serialization"
    );
    let source = from_json
        .source()
        .expect("ExtensionError::from(serde_json::Error) must preserve error source");
    assert_eq!(
        source.to_string(),
        expected_detail,
        "source error message must match underlying serde_json::Error"
    );
    assert!(
        source.downcast_ref::<Arc<serde_json::Error>>().is_some(),
        "source must wrap the underlying serde_json::Error in Arc"
    );

    let manual_same = ExtensionError::serialization(expected_detail);
    assert_eq!(
        from_json, manual_same,
        "PartialEq on Serialization must compare detail cleanly"
    );
    assert_ne!(
        from_json,
        ExtensionError::serialization("different"),
        "Serialization errors with different details must differ"
    );
    assert_ne!(
        from_json,
        ExtensionError::invalid_input("different variant"),
        "distinct ExtensionError variants must differ"
    );

    assert!(
        matches!(
            ExtensionError::invalid_input("bad arg"),
            ExtensionError::InvalidInput { .. }
        ),
        "invalid_input helper mismatch"
    );
    assert!(
        matches!(
            ExtensionError::unavailable("missing tool"),
            ExtensionError::Unavailable { .. }
        ),
        "unavailable helper mismatch"
    );
    assert!(
        matches!(
            ExtensionError::unsupported("cannot park"),
            ExtensionError::Unsupported { .. }
        ),
        "unsupported helper mismatch"
    );
    assert!(
        matches!(
            ExtensionError::execution("boom"),
            ExtensionError::Execution { .. }
        ),
        "execution helper mismatch"
    );
}

#[test]
fn tool_descriptor_defaults_and_strips_metadata_for_model_declaration() {
    let desc = ToolDescriptor::default();
    assert_eq!(
        desc.replay_policy,
        ReplayPolicy::Unsafe,
        "default replay policy mismatch"
    );
    assert_eq!(
        desc.callers,
        vec![ToolCaller::Model, ToolCaller::Tools],
        "default callers mismatch"
    );
    assert!(!desc.deferred, "default deferred mismatch");
    assert_eq!(desc.namespace, None, "default namespace mismatch");
    assert_eq!(desc.execution_mode, None, "default execution_mode mismatch");
    assert_eq!(desc.output_limits, None, "default output_limits mismatch");

    let tool = DefaultTool;
    let rich = tool.descriptor();
    let decl = rich.to_model_declaration();
    let serialized = serde_json::to_value(&decl).expect("serialize declaration");
    let obj = serialized.as_object().expect("declaration is object");
    assert_eq!(
        obj.len(),
        3,
        "model declaration must expose exactly 3 fields"
    );
    assert_eq!(decl.name, "echo", "declaration name mismatch");
    assert_eq!(decl.description, "Echo input", "declaration desc mismatch");

    let mut raw = JsonObject::new();
    raw.insert("k".to_owned(), json!("v"));
    assert_eq!(
        tool.prepare_arguments(raw.clone()),
        raw,
        "default prepare_arguments must be identity"
    );
    assert_eq!(
        tool.subject(&raw, None),
        None,
        "default subject must be None"
    );
}

#[test]
fn prompt_section_handler_defaults_to_tagged_true() {
    let section = DefaultSection {
        key: "env".to_owned(),
    };
    assert_eq!(section.key(), "env", "section key mismatch");
    assert!(section.tagged(), "section must default to tagged");
}

#[test]
fn extension_commit_batch_builds_all_twelve_ops_and_shares_local_conv_ref_space() {
    let conv_existing = ConversationId::new(9).expect("conv id");
    let entry_at = EntryId::new(5).expect("entry id");
    let task_id = TaskId::new(7).expect("task id");
    let doc_addr = DocumentAddress::try_new(
        "ext.state",
        DocumentScopeKey::Conversation(conv_existing),
        Some("slot".into()),
    )
    .expect("valid doc addr");
    let signal = SignalKey::new("approval", "sig-1").expect("valid signal key");
    let draft = EntryDraft {
        kind: "ext.note".to_owned(),
        model: None,
        data: Some(json!({ "ok": true })),
        head: None,
        edits: Vec::new(),
        by_task_id: None,
    };

    let mut batch = ExtensionCommitBatch::new();
    assert!(batch.is_empty(), "new batch must be empty");

    let ref_0 = batch.create_owned_conversation(None, None);
    let ref_1 = batch.fork_conversation(
        conv_existing,
        entry_at,
        Some(AgentPatch {
            cwd: FieldPatch::Clear,
            ..AgentPatch::default()
        }),
        Some(ExtensionSubmitDraft::input_text("forked")),
    );
    let ref_2 = batch.create_owned_conversation(
        Some(AgentPatch::default()),
        Some(ExtensionSubmitDraft::input_text("start")),
    );
    assert_eq!(ref_0.index(), 0, "first created conv must be index 0");
    assert_eq!(ref_1.index(), 1, "forked conv must share index space at 1");
    assert_eq!(ref_2.index(), 2, "third created conv must be index 2");
    assert_eq!(
        batch.created_conversation_count(),
        3,
        "created_conversation_count must count both creates and forks"
    );

    batch.upsert_custom_doc(doc_addr.clone(), JsonObject::new());
    batch.delete_custom_doc(doc_addr);
    batch.append_custom_entry(ref_0, draft);
    batch.push(ExtensionWriteOp::CreateTask {
        key: Some("job-1".to_owned()),
        conversation: ref_1.into(),
        kind: "ext.worker".to_owned(),
        input: json!({}),
        background: true,
        abandon_on_restart: false,
    });
    batch.deliver_signal(task_id, signal, 1, json!({ "approved": true }));
    batch.admit_submission(ref_2, ExtensionSubmitDraft::input_text("follow"));
    batch.patch_agent(
        ref_0,
        AgentPatch {
            instructions: FieldPatch::Set("strict".to_owned()),
            ..AgentPatch::default()
        },
    );
    batch.record_usage(
        ref_1,
        ModelUsage {
            input_tokens: 10,
            output_tokens: 5,
            total_tokens: 15,
            ..ModelUsage::default()
        },
        Some("tool.sub".to_owned()),
    );
    batch.record_usage(conv_existing, ModelUsage::default(), None);
    batch.request_abort(ref_2, AbortScope::IncludeBackground);
    batch.request_compaction(ref_0);

    assert_eq!(
        batch.ops.len(),
        14,
        "expected 14 ops covering all 12 variants"
    );

    let encoded = serde_json::to_string(&batch).expect("serialize full batch");
    let decoded: ExtensionCommitBatch =
        serde_json::from_str(&encoded).expect("deserialize full batch");
    assert_eq!(decoded, batch, "full ExtensionCommitBatch must roundtrip");
}

#[test]
fn remap_local_conv_refs_shifts_all_created_targets_and_preserves_existing() {
    let existing = ConversationId::new(42).expect("existing conv id");
    let entry_at = EntryId::new(3).expect("entry id");
    let task_id = TaskId::new(8).expect("task id");
    let draft = EntryDraft {
        kind: "ext.note".to_owned(),
        model: None,
        data: None,
        head: None,
        edits: Vec::new(),
        by_task_id: None,
    };

    let mut batch = ExtensionCommitBatch::new();
    let local = batch.create_owned_conversation(None, None);
    assert_eq!(local.index(), 0, "local ref starts at 0");

    batch.append_custom_entry(local, draft.clone());
    batch.append_custom_entry(existing, draft);
    batch.push(ExtensionWriteOp::CreateTask {
        key: None,
        conversation: local.into(),
        kind: "k".to_owned(),
        input: JsonValue::Null,
        background: false,
        abandon_on_restart: false,
    });
    batch.push(ExtensionWriteOp::CreateTask {
        key: None,
        conversation: existing.into(),
        kind: "k".to_owned(),
        input: JsonValue::Null,
        background: false,
        abandon_on_restart: false,
    });
    batch.admit_submission(local, ExtensionSubmitDraft::input_text("a"));
    batch.admit_submission(existing, ExtensionSubmitDraft::input_text("b"));
    let _fork_local = batch.fork_conversation(local, entry_at, None, None);
    let _fork_existing = batch.fork_conversation(existing, entry_at, None, None);
    batch.patch_agent(local, AgentPatch::default());
    batch.patch_agent(existing, AgentPatch::default());
    batch.record_usage(local, ModelUsage::default(), Some("s".to_owned()));
    batch.record_usage(existing, ModelUsage::default(), None);
    batch.request_abort(local, AbortScope::ForegroundOnly);
    batch.request_abort(existing, AbortScope::ForegroundOnly);
    batch.request_compaction(local);
    batch.request_compaction(existing);
    batch.deliver_signal(
        task_id,
        SignalKey::new("sig", "k").expect("signal key"),
        1,
        JsonValue::Null,
    );

    let before_zero = batch.clone();
    batch.remap_local_conv_refs(0);
    assert_eq!(batch, before_zero, "offset 0 must be a no-op");

    batch.remap_local_conv_refs(5);

    let mut remapped_created = 0_usize;
    let mut untouched_existing = 0_usize;
    for op in &batch.ops {
        let target = match op {
            ExtensionWriteOp::AppendCustomEntry { conversation, .. }
            | ExtensionWriteOp::CreateTask { conversation, .. }
            | ExtensionWriteOp::AdmitSubmission { conversation, .. }
            | ExtensionWriteOp::PatchAgent { conversation, .. }
            | ExtensionWriteOp::RecordUsage { conversation, .. }
            | ExtensionWriteOp::RequestAbort { conversation, .. }
            | ExtensionWriteOp::RequestCompaction { conversation } => Some(conversation),
            ExtensionWriteOp::ForkConversation { from, .. } => Some(from),
            ExtensionWriteOp::UpsertCustomDoc { .. }
            | ExtensionWriteOp::DeleteCustomDoc { .. }
            | ExtensionWriteOp::DeliverSignal { .. }
            | ExtensionWriteOp::CreateOwnedConversation { .. } => None,
            _ => panic!("unexpected ExtensionWriteOp variant"),
        };
        if let Some(target) = target {
            match target {
                BatchConversationTarget::Created(local_ref) => {
                    assert_eq!(
                        local_ref.index(),
                        5,
                        "Created target must shift from 0 to 5 in {op:?}"
                    );
                    remapped_created = remapped_created.saturating_add(1);
                }
                BatchConversationTarget::Existing(conv_id) => {
                    assert_eq!(
                        *conv_id, existing,
                        "Existing target must stay unchanged in {op:?}"
                    );
                    untouched_existing = untouched_existing.saturating_add(1);
                }
            }
        }
    }
    assert_eq!(
        remapped_created, 8,
        "all 8 op variants carrying Created targets must be remapped"
    );
    assert_eq!(
        untouched_existing, 8,
        "all 8 op variants carrying Existing targets must remain untouched"
    );
}

#[test]
fn on_conversation_created_default_is_empty_and_custom_returns_batch() {
    let record = ConversationRecord {
        id: ConversationId::new(11).expect("conv id"),
        parent: None,
        owner: None,
    };

    let default_batch = DefaultHooks
        .on_conversation_created(&record)
        .expect("default on_conversation_created succeeds");
    assert!(
        default_batch.is_empty(),
        "default on_conversation_created must return empty batch"
    );

    let custom_hooks = InitConversationHooks {
        seed_entry_kind: "ext.welcome".to_owned(),
    };
    let custom_batch = custom_hooks
        .on_conversation_created(&record)
        .expect("custom on_conversation_created succeeds");
    assert_eq!(
        custom_batch.ops.len(),
        1,
        "custom on_conversation_created must return populated batch"
    );
    assert!(
        matches!(
            custom_batch.ops.first(),
            Some(ExtensionWriteOp::AppendCustomEntry {
                conversation: BatchConversationTarget::Existing(cid),
                draft,
            }) if *cid == record.id && draft.kind == "ext.welcome"
        ),
        "custom batch must contain expected AppendCustomEntry"
    );
}

#[test]
fn hook_context_cancel_token_defaults_and_overrides_propagate_to_subtraits() {
    let conv_id = ConversationId::new(1).expect("conv id");
    let task_id = TaskId::new(2).expect("task id");

    let minimal = MinimalHookContext { conv_id, task_id };
    assert!(
        !minimal.cancel_token().is_cancelled(),
        "default HookContext cancel_token must not be cancelled"
    );
    assert!(
        !minimal.is_cancelled(),
        "default HookContext::is_cancelled must return false"
    );

    let flag = Arc::new(FlagSignal {
        cancelled: AtomicBool::new(false),
    });
    let flag_clone = Arc::clone(&flag);
    let signal: Arc<dyn CancelSignal> = flag_clone;
    let token = CancelToken::from_signal(signal);

    let wrap_ctx = StubToolWrapContext {
        conv_id,
        task_id,
        call_id: "c1".to_owned(),
        cancel: Some(token.clone()),
    };
    let task_rt = StubTaskRuntime {
        conv_id,
        task_id,
        cancel: Some(token),
    };

    assert!(
        !wrap_ctx.is_cancelled(),
        "ToolWrapContext starts uncancelled"
    );
    assert!(
        !task_rt.is_cancelled(),
        "ExtensionTaskRuntime starts uncancelled"
    );

    flag.cancelled.store(true, Ordering::Release);
    assert!(
        wrap_ctx.is_cancelled(),
        "ToolWrapContext inherits overridden cancel_token"
    );
    assert!(
        task_rt.is_cancelled(),
        "ExtensionTaskRuntime inherits overridden cancel_token"
    );
}

#[test]
fn tool_hook_call_and_run_end_roundtrip() {
    let task_id = TaskId::new(7).expect("task id");
    let call = ToolHookCall {
        id: "c1/nested".to_owned(),
        name: "bash".to_owned(),
        arguments: JsonObject::new(),
        parent: Some(ParentCallRef {
            task_id,
            call_id: "c1".to_owned(),
        }),
    };
    let call_json = serde_json::to_string(&call).expect("serialize hook call");
    assert_eq!(
        serde_json::from_str::<ToolHookCall>(&call_json).expect("deserialize hook call"),
        call,
        "ToolHookCall roundtrip mismatch"
    );

    let e1 = EntryId::new(1).expect("e1");
    let e2 = EntryId::new(2).expect("e2");
    let run_end = RunEnd::Answered {
        task_id,
        summary: RunSummary {
            reason: RunAnswerReason::Terminate,
            first: e1,
            answer: e2,
            last: e2,
        },
        cut: Some(RunCut::Aborted),
    };
    let run_end_json = serde_json::to_string(&run_end).expect("serialize run end");
    assert_eq!(
        serde_json::from_str::<RunEnd>(&run_end_json).expect("deserialize run end"),
        run_end,
        "RunEnd roundtrip mismatch"
    );
}
