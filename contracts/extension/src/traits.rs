//! Versioned runtime-free traits implemented by external extensions (`ADR-0004`).

use pcode_contracts_core::{
    BoxFuture, ConversationId, DocumentAddress, EntryId, SignalSpec, SignalState, SubmissionId,
    TaskId, TaskOutcome, WakeReason,
};
use pcode_delta::{JsonObject, JsonValue};
use std::sync::Arc;

use crate::{
    AfterToolDecision, AfterToolInput, AfterToolsDecision, BeforeCompactDecision,
    BeforeCompactInput, BeforeToolDecision, ExtensionMetadata, ExtensionTaskStep, HookTaskRequest,
    PromptInput, ToolDescriptor, ToolExecutionOutput, YieldHookDecision,
};

/// Scoped, runtime-free context exposed to extension lifecycle hooks (`spec.md §7.2`).
pub trait HookContext: Send + Sync {
    /// Current conversation identifier.
    fn conversation_id(&self) -> ConversationId;

    /// Current executing task identifier.
    fn task_id(&self) -> TaskId;

    /// Current deterministic or wall-clock epoch ms.
    fn now_ms(&self) -> u64;

    /// Reads and migrates the committed state of signal `(spec, key)` in this task.
    fn read_signal<'a>(
        &'a self,
        spec: &'a SignalSpec,
        key: &'a str,
    ) -> BoxFuture<'a, Result<Option<SignalState>, String>>;

    /// Atomically fixes a first-write-wins memo value (e.g., deadline across restarts).
    fn memo_put<'a>(
        &'a self,
        name: &'a str,
        candidate: JsonValue,
    ) -> BoxFuture<'a, Result<JsonValue, String>>;

    /// Reads a committed document snapshot at `address`.
    fn snapshot_doc<'a>(
        &'a self,
        address: &'a DocumentAddress,
    ) -> BoxFuture<'a, Result<Option<Arc<JsonObject>>, String>>;
}

/// Scoped context exposed to a running [`ToolHandler`] (`spec.md §8.5`, `suspendable/spec.md §4`).
pub trait ToolExecutionContext: HookContext {
    /// Current tool call ID from the assistant entry.
    fn call_id(&self) -> &str;

    /// Wake reason if re-entering from a durable park (`Sleep` or `Wait`).
    fn wake(&self) -> Option<&WakeReason>;

    /// Saved tool checkpoint if re-entering from a durable park.
    fn checkpoint(&self) -> Option<&JsonValue>;

    /// Returns true if the current tool invocation has been cancelled or ended.
    fn is_cancelled(&self) -> bool {
        false
    }

    /// Streams incremental tool output into `pi.live` via a deferred commit (`spec.md §8.5`).
    fn report_output<'a>(&'a self, chunk: String) -> BoxFuture<'a, Result<(), String>> {
        drop(chunk);
        Box::pin(async { Ok(()) })
    }

    /// Creates a task-owned sub-conversation configured with `agent_patch` (for zero-process subagents).
    fn create_owned_conversation<'a>(
        &'a self,
        agent_patch: Option<JsonObject>,
    ) -> BoxFuture<'a, Result<ConversationId, String>>;

    /// Submits an input into `target_conversation_id` with optional `pi.submission-settled` notification
    /// targeting the calling tool task under `notify_key`.
    fn submit_input<'a>(
        &'a self,
        target_conversation_id: ConversationId,
        content: String,
        notify_key: Option<String>,
    ) -> BoxFuture<'a, Result<SubmissionId, String>>;
}

/// Scoped runtime exposed to an external [`ExtensionTaskHandler`] without exposing Session internals.
pub trait ExtensionTaskRuntime: HookContext {
    /// Reads a previously fixed memo value without writing.
    fn memo_get<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<Option<JsonValue>, String>>;

    /// Submits a steering input into this task's conversation.
    fn submit_steer<'a>(&'a self, content: String) -> BoxFuture<'a, Result<SubmissionId, String>>;
}

/// Custom durable task state machine contributed by an external extension (`spec.md §5.1`).
pub trait ExtensionTaskHandler: Send + Sync {
    /// Stable persisted task kind name (must not start with `pi.`).
    fn kind(&self) -> &str;

    /// Positive task definition version.
    fn version(&self) -> u32;

    /// Computes initial checkpoint JSON from durable task `input`.
    fn initial_checkpoint(&self, input: &JsonValue) -> Result<JsonValue, String>;

    /// Executes one phase step and returns the next durable state transition.
    fn run_phase<'a>(
        &'a self,
        input: &'a JsonValue,
        checkpoint: &'a JsonValue,
        wake: Option<&'a WakeReason>,
        runtime: &'a dyn ExtensionTaskRuntime,
    ) -> BoxFuture<'a, Result<ExtensionTaskStep, String>>;

    /// Executes durable abort cleanup and returns the terminal outcome.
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

/// External model-callable tool implementation (`spec.md §7.3, §8.5`).
pub trait ToolHandler: Send + Sync {
    /// Static descriptor published to the model and prompt diff engine.
    fn descriptor(&self) -> ToolDescriptor;

    /// Executes or resumes this tool call off the Session commit line.
    fn execute<'a>(
        &'a self,
        arguments: &'a JsonObject,
        ctx: &'a dyn ToolExecutionContext,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, String>>;
}

/// Contributed system prompt section (`spec.md §7.4`).
pub trait PromptSectionHandler: Send + Sync {
    /// Unique section key in the active system prompt map.
    fn key(&self) -> &str;

    /// If true, wraps rendered content in `<key>...</key>` tags.
    fn tagged(&self) -> bool {
        false
    }

    /// Renders section text for the current turn, or `None` to omit/remove it.
    fn render<'a>(&'a self, input: &'a PromptInput) -> BoxFuture<'a, Option<String>>;
}

/// Lifecycle hooks implemented by an extension bundle (`spec.md §7.2`, `suspendable/spec.md §5–§6`).
pub trait ExtensionHooks: Send + Sync {
    /// Gate invoked before a tool executes; may allow, block, or park in `Sleeping`.
    fn before_tool<'a>(
        &'a self,
        _tool_name: &'a str,
        _arguments: &'a JsonObject,
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<BeforeToolDecision, String>> {
        Box::pin(async { Ok(BeforeToolDecision::Allow { arguments: None }) })
    }

    /// Hook invoked after a tool executes and before its `pi.toolResult` entry is committed.
    fn after_tool<'a>(
        &'a self,
        _input: &'a AfterToolInput,
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<Option<AfterToolDecision>, String>> {
        Box::pin(async { Ok(None) })
    }

    /// Hook invoked after a tool round finishes.
    fn after_tools<'a>(
        &'a self,
        _assistant_entry: EntryId,
        _result_entries: &'a [EntryId],
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<AfterToolsDecision, String>> {
        Box::pin(async { Ok(AfterToolsDecision::default()) })
    }

    /// Hook invoked when the model produces a non-tool answer (`onYield`).
    fn on_yield<'a>(
        &'a self,
        _answer_text: &'a str,
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<Option<YieldHookDecision>, String>> {
        Box::pin(async { Ok(None) })
    }

    /// Hook invoked after a run answers to spawn post-run drain tasks (`afterRun`).
    fn after_run<'a>(
        &'a self,
        _answer_entry: EntryId,
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<Vec<HookTaskRequest>, String>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    /// Hook invoked during `pi.compaction` `select` before calling the summarization model (`spec.md §8.7`).
    fn before_compact<'a>(
        &'a self,
        _input: &'a BeforeCompactInput,
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<Option<BeforeCompactDecision>, String>> {
        Box::pin(async { Ok(None) })
    }
}

/// Top-level zero-intrusion extension bundle registered with the Harness (`ADR-0004`).
pub trait ExtensionBundle: Send + Sync {
    /// Extension identity and version.
    fn metadata(&self) -> ExtensionMetadata;

    /// Tools contributed by this extension.
    fn tools(&self) -> Vec<Arc<dyn ToolHandler>> {
        Vec::new()
    }

    /// Prompt sections contributed by this extension.
    fn sections(&self) -> Vec<Arc<dyn PromptSectionHandler>> {
        Vec::new()
    }

    /// Optional lifecycle hooks contributed by this extension.
    fn hooks(&self) -> Option<Arc<dyn ExtensionHooks>> {
        None
    }

    /// Custom durable task definitions contributed by this extension.
    fn tasks(&self) -> Vec<Arc<dyn ExtensionTaskHandler>> {
        Vec::new()
    }
}
