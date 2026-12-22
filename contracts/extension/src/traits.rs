use pcode_contracts_core::{
    BoxFuture, ConversationId, DocumentAddress, EntryId, SignalSpec, SignalState, SubmissionId,
    TaskId, TaskOutcome, WakeReason,
};
use pcode_delta::{JsonObject, JsonValue};
use std::sync::Arc;

use crate::{
    AfterToolDecision, AfterToolInput, AfterToolsDecision, BeforeCompactDecision,
    BeforeCompactInput, BeforeToolDecision, ExtensionMetadata, ExtensionNamespace,
    ExtensionTaskStep, HookTaskRequest, NestedToolOutcome, NestedToolRequest, PromptInput,
    RunEndSummary, ToolDescriptor, ToolExecutionOutput, YieldHookDecision,
};

pub trait HookContext: Send + Sync {
    fn conversation_id(&self) -> ConversationId;

    fn task_id(&self) -> TaskId;

    fn now_ms(&self) -> u64;

    fn read_signal<'a>(
        &'a self,
        spec: &'a SignalSpec,
        key: &'a str,
    ) -> BoxFuture<'a, Result<Option<SignalState>, String>>;

    fn memo_put<'a>(
        &'a self,
        name: &'a str,
        candidate: JsonValue,
    ) -> BoxFuture<'a, Result<JsonValue, String>>;

    fn snapshot_doc<'a>(
        &'a self,
        address: &'a DocumentAddress,
    ) -> BoxFuture<'a, Result<Option<Arc<JsonObject>>, String>>;
}

pub trait ToolExecutionContext: HookContext {
    fn call_id(&self) -> &str;

    fn wake(&self) -> Option<&WakeReason>;

    fn checkpoint(&self) -> Option<&JsonValue>;

    fn is_cancelled(&self) -> bool {
        false
    }

    fn report_output<'a>(&'a self, chunk: String) -> BoxFuture<'a, Result<(), String>> {
        drop(chunk);
        Box::pin(async { Ok(()) })
    }

    fn create_owned_conversation<'a>(
        &'a self,
        agent_patch: Option<JsonObject>,
    ) -> BoxFuture<'a, Result<ConversationId, String>>;

    fn submit_input<'a>(
        &'a self,
        target_conversation_id: ConversationId,
        content: String,
        notify_key: Option<String>,
    ) -> BoxFuture<'a, Result<SubmissionId, String>>;

    fn task_outcomes<'a>(
        &'a self,
        _ids: &'a [TaskId],
    ) -> BoxFuture<'a, Result<Vec<TaskOutcome>, String>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    fn execute_tool<'a>(
        &'a self,
        req: NestedToolRequest,
    ) -> BoxFuture<'a, Result<NestedToolOutcome, String>> {
        drop(req);
        Box::pin(async { Err("nested execute_tool is not supported in this context".to_owned()) })
    }
}

pub trait ExtensionTaskRuntime: HookContext {
    fn memo_get<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<Option<JsonValue>, String>>;

    fn submit_steer<'a>(&'a self, content: String) -> BoxFuture<'a, Result<SubmissionId, String>>;
}

pub trait ExtensionTaskHandler: Send + Sync {
    fn kind(&self) -> &str;

    fn version(&self) -> u32;

    fn initial_checkpoint(&self, input: &JsonValue) -> Result<JsonValue, String>;

    fn run_phase<'a>(
        &'a self,
        input: &'a JsonValue,
        checkpoint: &'a JsonValue,
        wake: Option<&'a WakeReason>,
        runtime: &'a dyn ExtensionTaskRuntime,
    ) -> BoxFuture<'a, Result<ExtensionTaskStep, String>>;

    fn run_abort<'a>(
        &'a self,
        _input: &'a JsonValue,
        _checkpoint: &'a JsonValue,
        _runtime: &'a dyn ExtensionTaskRuntime,
    ) -> BoxFuture<'a, Result<TaskOutcome, String>> {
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

    fn execute<'a>(
        &'a self,
        arguments: &'a JsonObject,
        ctx: &'a dyn ToolExecutionContext,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, String>>;

    fn cancel<'a>(
        &'a self,
        _arguments: &'a JsonObject,
        _ctx: &'a dyn ToolExecutionContext,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async { Ok(()) })
    }

    fn subject(&self, _arguments: &JsonObject, _outcome: Option<&str>) -> Option<JsonValue> {
        None
    }
}

pub trait PromptSectionHandler: Send + Sync {
    fn key(&self) -> &str;

    fn tagged(&self) -> bool {
        false
    }

    fn render<'a>(&'a self, input: &'a PromptInput) -> BoxFuture<'a, Option<String>>;
}

pub trait ExtensionHooks: Send + Sync {
    fn before_request<'a>(
        &'a self,
        messages: Vec<JsonValue>,
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<Vec<JsonValue>, String>> {
        Box::pin(async move { Ok(messages) })
    }

    fn before_provider_request<'a>(
        &'a self,
        payload: JsonValue,
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<JsonValue, String>> {
        Box::pin(async move { Ok(payload) })
    }

    fn after_response<'a>(
        &'a self,
        _stop_reason: &'a str,
        _content: &'a str,
        _tool_call_count: usize,
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async { Ok(()) })
    }

    fn on_run_end(&self, _summary: &RunEndSummary) {}

    fn before_tool<'a>(
        &'a self,
        _tool_name: &'a str,
        _arguments: &'a JsonObject,
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<BeforeToolDecision, String>> {
        Box::pin(async { Ok(BeforeToolDecision::Allow { arguments: None }) })
    }

    fn after_tool<'a>(
        &'a self,
        _input: &'a AfterToolInput,
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<Option<AfterToolDecision>, String>> {
        Box::pin(async { Ok(None) })
    }

    fn after_tools<'a>(
        &'a self,
        _assistant_entry: EntryId,
        _result_entries: &'a [EntryId],
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<AfterToolsDecision, String>> {
        Box::pin(async { Ok(AfterToolsDecision::default()) })
    }

    fn on_yield<'a>(
        &'a self,
        _answer_text: &'a str,
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<Option<YieldHookDecision>, String>> {
        Box::pin(async { Ok(None) })
    }

    fn after_run<'a>(
        &'a self,
        _answer_entry: EntryId,
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<Vec<HookTaskRequest>, String>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    fn before_compact<'a>(
        &'a self,
        _input: &'a BeforeCompactInput,
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<Option<BeforeCompactDecision>, String>> {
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

    fn wrap_tool(&self, tool: Arc<dyn ToolHandler>) -> Arc<dyn ToolHandler> {
        tool
    }

    fn wrap_section(
        &self,
        section: Arc<dyn PromptSectionHandler>,
    ) -> Arc<dyn PromptSectionHandler> {
        section
    }
}
