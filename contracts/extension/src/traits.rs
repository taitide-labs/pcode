use pcode_contracts_core::{
    AbortScope, BoxFuture, CancelToken, ConversationId, ConversationRecord, DocumentAddress,
    EntryId, EntryPageQuery, EntryRecord, Page, SignalSpec, SignalState, SubmissionId, TaskId,
    TaskOutcome, TaskRecord, WakeReason,
};
use pcode_delta::{JsonObject, JsonValue};
use pcode_model::{AssistantMessage, ModelInfo, ModelMessage, ModelRouter};
use std::sync::Arc;

use crate::{
    AfterToolDecision, AfterToolInput, AfterToolsDecision, AgentPatch, AgentSnapshot,
    BeforeCompactDecision, BeforeCompactInput, BeforeToolDecision, ExtensionCommitBatch,
    ExtensionCommitReceipt, ExtensionError, ExtensionMetadata, ExtensionNamespace,
    ExtensionSubmitDraft, ExtensionTaskStep, HookPhase, HookTaskRequest, NestedToolOutcome,
    NestedToolRequest, OutputSkip, OutputWindow, PromptInput, RetainedOutput, RunEnd, RunSummary,
    ToolDescriptor, ToolDiagnostic, ToolExecutionContext, ToolExecutionOutput, ToolHookCall,
    ToolSubjectOutcome, ToolWrapper, YieldHookDecision,
};

pub trait HookContext: Send + Sync {
    fn conversation_id(&self) -> ConversationId;

    fn task_id(&self) -> TaskId;

    fn now_ms(&self) -> u64;

    fn cancel_token(&self) -> CancelToken {
        CancelToken::never()
    }

    fn is_cancelled(&self) -> bool {
        self.cancel_token().is_cancelled()
    }

    fn wake(&self) -> Option<&WakeReason> {
        None
    }

    fn is_root_conversation(&self) -> bool {
        true
    }

    fn read_signal<'a>(
        &'a self,
        spec: &'a SignalSpec,
        key: &'a str,
    ) -> BoxFuture<'a, Result<Option<SignalState>, ExtensionError>>;

    fn memo_put<'a>(
        &'a self,
        name: &'a str,
        candidate: JsonValue,
    ) -> BoxFuture<'a, Result<JsonValue, ExtensionError>>;

    fn snapshot_doc<'a>(
        &'a self,
        address: &'a DocumentAddress,
    ) -> BoxFuture<'a, Result<Option<Arc<JsonObject>>, ExtensionError>>;

    fn get_entry(
        &self,
        entry_id: EntryId,
    ) -> BoxFuture<'_, Result<Option<EntryRecord>, ExtensionError>>;

    fn list_entries<'a>(
        &'a self,
        query: &'a EntryPageQuery,
    ) -> BoxFuture<'a, Result<Page<EntryRecord>, ExtensionError>>;

    fn agent_snapshot(&self) -> BoxFuture<'_, Result<AgentSnapshot, ExtensionError>>;

    fn models(&self) -> Option<ModelRouter> {
        None
    }
}

pub trait RunEndContext: Send + Sync {
    fn conversation_id(&self) -> ConversationId;

    fn now_ms(&self) -> u64;

    fn snapshot_doc<'a>(
        &'a self,
        address: &'a DocumentAddress,
    ) -> BoxFuture<'a, Result<Option<Arc<JsonObject>>, ExtensionError>>;

    fn get_entry(
        &self,
        entry_id: EntryId,
    ) -> BoxFuture<'_, Result<Option<EntryRecord>, ExtensionError>>;

    fn list_entries<'a>(
        &'a self,
        query: &'a EntryPageQuery,
    ) -> BoxFuture<'a, Result<Page<EntryRecord>, ExtensionError>>;

    fn models(&self) -> Option<ModelRouter> {
        None
    }
}

/// Host capability surface exposed to [`ToolWrapper`] layers and forwarded through
/// [`ToolExecutionContext`] to leaf [`ToolHandler`] implementations.
pub trait ToolWrapContext: HookContext {
    fn call_id(&self) -> &str;

    fn checkpoint(&self) -> Option<&JsonValue>;

    fn output_window(&self) -> Option<OutputWindow> {
        None
    }

    fn report_output(
        &self,
        chunk: String,
        skipped: Option<OutputSkip>,
    ) -> BoxFuture<'_, Result<(), ExtensionError>> {
        drop((chunk, skipped));
        Box::pin(async { Ok(()) })
    }

    fn retained_output(&self) -> RetainedOutput {
        RetainedOutput::default()
    }

    fn report_details(&self, value: JsonValue) -> BoxFuture<'_, Result<(), ExtensionError>> {
        drop(value);
        Box::pin(async { Ok(()) })
    }

    fn record_diagnostic(
        &self,
        diagnostic: ToolDiagnostic,
    ) -> BoxFuture<'_, Result<(), ExtensionError>> {
        drop(diagnostic);
        Box::pin(async { Ok(()) })
    }

    fn commit_batch(
        &self,
        batch: ExtensionCommitBatch,
    ) -> BoxFuture<'_, Result<ExtensionCommitReceipt, ExtensionError>> {
        drop(batch);
        Box::pin(async {
            Err(ExtensionError::unsupported(
                "commit_batch is not supported in this context",
            ))
        })
    }

    /// Creates a task-owned child conversation inheriting `sys.agent` with an optional typed patch.
    fn create_owned_conversation(
        &self,
        agent_patch: Option<AgentPatch>,
    ) -> BoxFuture<'_, Result<ConversationId, ExtensionError>>;

    fn submit(
        &self,
        conversation_id: ConversationId,
        draft: ExtensionSubmitDraft,
    ) -> BoxFuture<'_, Result<SubmissionId, ExtensionError>>;

    fn abort_conversation(
        &self,
        _conversation_id: ConversationId,
        _scope: AbortScope,
    ) -> BoxFuture<'_, Result<(), ExtensionError>> {
        Box::pin(async {
            Err(ExtensionError::unsupported(
                "abort_conversation is not supported in this context",
            ))
        })
    }

    fn wait_for_idle(
        &self,
        _conversation_id: ConversationId,
    ) -> BoxFuture<'_, Result<(), ExtensionError>> {
        Box::pin(async {
            Err(ExtensionError::unsupported(
                "wait_for_idle is not supported in this context",
            ))
        })
    }

    /// Applies a typed [`AgentPatch`] onto `sys.agent` of an owned conversation.
    fn configure_agent(
        &self,
        _conversation_id: ConversationId,
        patch: AgentPatch,
    ) -> BoxFuture<'_, Result<(), ExtensionError>> {
        drop(patch);
        Box::pin(async {
            Err(ExtensionError::unsupported(
                "configure_agent is not supported in this context",
            ))
        })
    }

    fn conversation_entries<'a>(
        &'a self,
        _conversation_id: ConversationId,
        _query: &'a EntryPageQuery,
    ) -> BoxFuture<'a, Result<Page<EntryRecord>, ExtensionError>> {
        Box::pin(async {
            Err(ExtensionError::unsupported(
                "conversation_entries is not supported in this context",
            ))
        })
    }

    fn get_task(
        &self,
        _task_id: TaskId,
    ) -> BoxFuture<'_, Result<Option<TaskRecord>, ExtensionError>> {
        Box::pin(async {
            Err(ExtensionError::unsupported(
                "get_task is not supported in this context",
            ))
        })
    }

    fn wait_for_task(
        &self,
        _task_id: TaskId,
    ) -> BoxFuture<'_, Result<TaskOutcome, ExtensionError>> {
        Box::pin(async {
            Err(ExtensionError::unsupported(
                "wait_for_task is not supported in this context",
            ))
        })
    }

    fn task_outcomes<'a>(
        &'a self,
        _ids: &'a [TaskId],
    ) -> BoxFuture<'a, Result<Vec<TaskOutcome>, ExtensionError>> {
        Box::pin(async {
            Err(ExtensionError::unsupported(
                "task_outcomes is not supported in this context",
            ))
        })
    }

    fn abort_owned_task(
        &self,
        _task_id: TaskId,
        reason: Option<String>,
    ) -> BoxFuture<'_, Result<(), ExtensionError>> {
        drop(reason);
        Box::pin(async {
            Err(ExtensionError::unsupported(
                "abort_owned_task is not supported in this context",
            ))
        })
    }

    fn execute_tool(
        &self,
        req: NestedToolRequest,
    ) -> BoxFuture<'_, Result<NestedToolOutcome, ExtensionError>> {
        drop(req);
        Box::pin(async {
            Err(ExtensionError::unsupported(
                "nested execute_tool is not supported in this context",
            ))
        })
    }
}

pub trait ExtensionTaskRuntime: HookContext {
    fn memo_get<'a>(
        &'a self,
        name: &'a str,
    ) -> BoxFuture<'a, Result<Option<JsonValue>, ExtensionError>>;

    fn commit(
        &self,
        batch: ExtensionCommitBatch,
        next_state: Option<ExtensionTaskStep>,
    ) -> BoxFuture<'_, Result<ExtensionCommitReceipt, ExtensionError>>;

    fn outcomes<'a>(
        &'a self,
        ids: &'a [TaskId],
    ) -> BoxFuture<'a, Result<Vec<TaskOutcome>, ExtensionError>>;

    fn abort_owned(&self, task_id: TaskId) -> BoxFuture<'_, Result<(), ExtensionError>>;

    fn get_task(
        &self,
        task_id: TaskId,
    ) -> BoxFuture<'_, Result<Option<TaskRecord>, ExtensionError>>;

    fn wait_for_task(&self, task_id: TaskId) -> BoxFuture<'_, Result<TaskOutcome, ExtensionError>>;

    fn report_error(&self, message: String);
}

pub trait ExtensionTaskHandler: Send + Sync {
    fn kind(&self) -> &str;

    fn version(&self) -> u32;

    fn initial_checkpoint(&self, input: &JsonValue) -> Result<JsonValue, ExtensionError>;

    fn migrate(
        &self,
        _input: JsonValue,
        _checkpoint: JsonValue,
        from_version: u32,
    ) -> Result<(JsonValue, JsonValue), ExtensionError> {
        Err(ExtensionError::unsupported(format!(
            "task `{}` v{} has no migrator from v{from_version}",
            self.kind(),
            self.version()
        )))
    }

    fn run_phase<'a>(
        &'a self,
        input: &'a JsonValue,
        checkpoint: &'a JsonValue,
        wake: Option<&'a WakeReason>,
        runtime: &'a dyn ExtensionTaskRuntime,
    ) -> BoxFuture<'a, Result<ExtensionTaskStep, ExtensionError>>;

    fn run_abort<'a>(
        &'a self,
        _input: &'a JsonValue,
        _checkpoint: &'a JsonValue,
        _runtime: &'a dyn ExtensionTaskRuntime,
    ) -> BoxFuture<'a, Result<TaskOutcome, ExtensionError>> {
        Box::pin(async {
            Ok(TaskOutcome::Aborted {
                reason: Some("aborted".to_owned()),
                result: None,
            })
        })
    }
}

pub trait ToolHandler: Send + Sync {
    fn descriptor(&self) -> ToolDescriptor;

    fn prepare_arguments(&self, raw: JsonObject) -> JsonObject {
        raw
    }

    fn execute<'a>(
        &'a self,
        arguments: &'a JsonObject,
        ctx: &'a ToolExecutionContext<'a>,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>>;

    fn cancel<'a>(
        &'a self,
        _arguments: &'a JsonObject,
        _ctx: &'a dyn ToolWrapContext,
    ) -> BoxFuture<'a, Result<(), ExtensionError>> {
        Box::pin(async { Ok(()) })
    }

    fn subject(
        &self,
        _arguments: &JsonObject,
        _outcome: Option<&ToolSubjectOutcome>,
    ) -> Option<JsonObject> {
        None
    }
}

pub trait PromptSectionHandler: Send + Sync {
    fn key(&self) -> &str;

    fn tagged(&self) -> bool {
        true
    }

    fn render<'a>(
        &'a self,
        input: &'a PromptInput,
        ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Option<String>>;
}

pub trait ExtensionHooks: Send + Sync {
    /// Execution phase governing ordering and argument-freeze boundaries for [`Self::before_tool`].
    fn hook_phase(&self) -> HookPhase {
        HookPhase::Transform
    }

    /// Synchronously produces an atomic initialization batch when a new conversation is created.
    fn on_conversation_created(
        &self,
        _record: &ConversationRecord,
    ) -> Result<ExtensionCommitBatch, ExtensionError> {
        Ok(ExtensionCommitBatch::new())
    }

    fn before_request<'a>(
        &'a self,
        messages: Vec<ModelMessage>,
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<Vec<ModelMessage>, ExtensionError>> {
        Box::pin(async move { Ok(messages) })
    }

    fn before_provider_request<'a>(
        &'a self,
        _model: &'a ModelInfo,
        payload: JsonValue,
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<JsonValue, ExtensionError>> {
        Box::pin(async move { Ok(payload) })
    }

    fn after_response<'a>(
        &'a self,
        _message: &'a AssistantMessage,
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<(), ExtensionError>> {
        Box::pin(async { Ok(()) })
    }

    fn on_yield<'a>(
        &'a self,
        _answer: &'a AssistantMessage,
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<Option<YieldHookDecision>, ExtensionError>> {
        Box::pin(async { Ok(None) })
    }

    fn before_tool<'a>(
        &'a self,
        _call: &'a ToolHookCall,
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<BeforeToolDecision, ExtensionError>> {
        Box::pin(async { Ok(BeforeToolDecision::Allow { arguments: None }) })
    }

    fn after_tool<'a>(
        &'a self,
        _call: &'a ToolHookCall,
        _input: &'a AfterToolInput,
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<Option<AfterToolDecision>, ExtensionError>> {
        Box::pin(async { Ok(None) })
    }

    fn after_tools<'a>(
        &'a self,
        _assistant_entry: EntryId,
        _result_entries: &'a [EntryId],
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<AfterToolsDecision, ExtensionError>> {
        Box::pin(async { Ok(AfterToolsDecision::default()) })
    }

    fn after_run<'a>(
        &'a self,
        _summary: &'a RunSummary,
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<Vec<HookTaskRequest>, ExtensionError>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    /// Invoked asynchronously by the host after a run-concluding commit is published.
    ///
    /// Covers every terminal run transition (`Answered`, `Unanswered`, and scheduler
    /// `Faulted`/`Orphaned` cleanup). Returned errors are routed to the host `Reporter`.
    fn on_run_end<'a>(
        &'a self,
        _end: &'a RunEnd,
        _ctx: &'a dyn RunEndContext,
    ) -> BoxFuture<'a, Result<(), ExtensionError>> {
        Box::pin(async { Ok(()) })
    }

    fn before_compact<'a>(
        &'a self,
        _input: &'a BeforeCompactInput,
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<Option<BeforeCompactDecision>, ExtensionError>> {
        Box::pin(async { Ok(None) })
    }
}

pub trait ExtensionBundle: Send + Sync {
    fn metadata(&self) -> ExtensionMetadata;

    fn tools(&self) -> Vec<Arc<dyn ToolHandler>> {
        Vec::new()
    }

    fn sections(&self) -> Vec<Arc<dyn PromptSectionHandler>> {
        Vec::new()
    }

    fn hooks(&self) -> Option<Arc<dyn ExtensionHooks>> {
        None
    }

    fn tasks(&self) -> Vec<Arc<dyn ExtensionTaskHandler>> {
        Vec::new()
    }

    fn namespaces(&self) -> Vec<ExtensionNamespace> {
        Vec::new()
    }

    fn wrap_tool(&self, _descriptor: &ToolDescriptor) -> Option<Arc<dyn ToolWrapper>> {
        None
    }

    fn wrap_section(
        &self,
        section: Arc<dyn PromptSectionHandler>,
    ) -> Arc<dyn PromptSectionHandler> {
        section
    }
}
