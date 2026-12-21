//! Pure protocol traits implemented by zero-intrusion external extensions (`ADR-0004`).

use pcode_delta::{JsonObject, JsonValue};
use pcode_session::{
    BoxFuture, ConversationId, DocumentAddress, EntryId, SessionError, SignalSpec, SignalState,
    TaskHandler, TaskId,
};
use std::sync::Arc;

use crate::{
    AfterToolDecision, AfterToolInput, AfterToolsDecision, BeforeToolDecision, ExtensionMetadata,
    HookTaskRequest, PromptInput, ToolDescriptor, ToolExecutionOutput, YieldHookDecision,
};

/// Read-only / controlled host context passed to hooks (never exposes raw `Session::commit`, `suspendable/spec.md §5.3`).
pub trait HookContext: Send + Sync {
    /// Conversation owning the current task.
    fn conversation_id(&self) -> ConversationId;

    /// Task currently invoking the hook.
    fn task_id(&self) -> TaskId;

    /// Current deterministic or wall clock timestamp in epoch milliseconds.
    fn now_ms(&self) -> u64;

    /// Reads a committed signal value or expiry marker on the current task.
    fn read_signal<'a>(
        &'a self,
        spec: &'a SignalSpec,
        key: &'a str,
    ) -> BoxFuture<'a, Result<Option<SignalState>, SessionError>>;

    /// Reads or inserts a first-writer-wins memo on the current task (e.g., fixing gate deadlines).
    fn memo_put<'a>(
        &'a self,
        name: &'a str,
        candidate: JsonValue,
    ) -> BoxFuture<'a, Result<JsonValue, SessionError>>;

    /// Reads an immutable committed snapshot of a document.
    fn snapshot_doc<'a>(
        &'a self,
        address: &'a DocumentAddress,
    ) -> BoxFuture<'a, Result<Option<Arc<JsonObject>>, SessionError>>;
}

/// Execution context passed to [`ToolHandler::execute`] and [`ToolHandler::cancel`].
pub trait ToolExecutionContext: HookContext {
    /// Model-assigned tool call identifier.
    fn call_id(&self) -> &str;

    /// Optional wake reason when resumed from a [`crate::ToolPark`].
    fn wake(&self) -> Option<&pcode_session::WakeReason>;

    /// Optional checkpoint payload carried across a [`crate::ToolPark`].
    fn checkpoint(&self) -> Option<&JsonValue>;

    /// Creates a sub-conversation owned by this tool task (for Subagent extensions).
    fn create_owned_conversation<'a>(
        &'a self,
        agent_patch: Option<JsonObject>,
    ) -> BoxFuture<'a, Result<ConversationId, SessionError>>;

    /// Submits a user input to a target conversation (optionally notifying this task via signal upon settlement).
    fn submit_input<'a>(
        &'a self,
        target_conversation_id: ConversationId,
        content: String,
        notify_key: Option<String>,
    ) -> BoxFuture<'a, Result<pcode_session::SubmissionId, SessionError>>;
}

/// Contract implemented by every external or built-in tool (`spec.md §7.3`).
pub trait ToolHandler: Send + Sync {
    /// Returns static tool metadata, schema, and replay safety policy.
    fn descriptor(&self) -> ToolDescriptor;

    /// Validates raw JSON arguments before `beforeTool` gates and execution.
    fn validate_arguments(&self, args: &JsonObject) -> Result<(), String> {
        let _ = args;
        Ok(())
    }

    /// Executes the tool off the Session commit line, returning a final result or a zero-process park.
    fn execute<'a>(
        &'a self,
        args: &'a JsonObject,
        ctx: &'a dyn ToolExecutionContext,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, String>>;

    /// Idempotent cancellation hook run when a parked tool is aborted or interrupted after wake.
    fn cancel<'a>(
        &'a self,
        args: &'a JsonObject,
        ctx: &'a dyn ToolExecutionContext,
    ) -> BoxFuture<'a, Result<(), String>> {
        let _ = (args, ctx);
        Box::pin(async { Ok(()) })
    }
}

/// Contract for a named dynamic system prompt section (`spec.md §7.4`).
pub trait PromptSectionHandler: Send + Sync {
    /// Unique section key (also used as XML tag when [`Self::tagged`] is true).
    fn key(&self) -> &str;

    /// Whether to wrap rendered text in `<key>\n...\n</key>` (default true).
    fn tagged(&self) -> bool {
        true
    }

    /// Renders section text for the current turn, or returns `None` to omit/remove it.
    fn render<'a>(&'a self, input: &'a PromptInput) -> BoxFuture<'a, Option<String>>;
}

/// Lifecycle hooks provided by an extension (`spec.md §7.2`, `suspendable/spec.md §5–§6`).
pub trait ExtensionHooks: Send + Sync {
    /// Gate run before intent commit on every tool call (re-runs on every wake and reload).
    fn before_tool<'a>(
        &'a self,
        tool_name: &'a str,
        args: &'a JsonObject,
        ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<BeforeToolDecision, String>> {
        let _ = (tool_name, args, ctx);
        Box::pin(async { Ok(BeforeToolDecision::Allow { arguments: None }) })
    }

    /// Hook run on every tool result before committing the `pi.tool-result` entry.
    fn after_tool<'a>(
        &'a self,
        input: &'a AfterToolInput,
        ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<AfterToolDecision, String>> {
        let _ = (input, ctx);
        Box::pin(async { Ok(AfterToolDecision::default()) })
    }

    /// Hook run after a complete tool round finishes.
    fn after_tools<'a>(
        &'a self,
        assistant_entry: EntryId,
        result_entries: &'a [EntryId],
        ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<AfterToolsDecision, String>> {
        let _ = (assistant_entry, result_entries, ctx);
        Box::pin(async { Ok(AfterToolsDecision::default()) })
    }

    /// Hook run before a `stop` answer settles inputs; first non-`None` decision wins.
    fn on_yield<'a>(
        &'a self,
        answer_text: &'a str,
        ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<Option<YieldHookDecision>, String>> {
        let _ = (answer_text, ctx);
        Box::pin(async { Ok(None) })
    }

    /// Hook run after a run's inputs settled `done` to request post-run tasks.
    fn after_run<'a>(
        &'a self,
        answer_entry: EntryId,
        ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<Vec<HookTaskRequest>, String>> {
        let _ = (answer_entry, ctx);
        Box::pin(async { Ok(Vec::new()) })
    }
}

/// Complete versioned extension bundle registered by name into the Harness (`spec.md §7.1`).
pub trait ExtensionBundle: Send + Sync {
    /// Extension identity and version.
    fn metadata(&self) -> ExtensionMetadata;

    /// Tools exported by this extension.
    fn tools(&self) -> Vec<Arc<dyn ToolHandler>> {
        Vec::new()
    }

    /// Dynamic prompt sections exported by this extension.
    fn sections(&self) -> Vec<Arc<dyn PromptSectionHandler>> {
        Vec::new()
    }

    /// Optional lifecycle hooks contributed by this extension.
    fn hooks(&self) -> Option<Arc<dyn ExtensionHooks>> {
        None
    }

    /// Custom durable task definitions exported by this extension.
    fn tasks(&self) -> Vec<Arc<dyn TaskHandler>> {
        Vec::new()
    }
}
