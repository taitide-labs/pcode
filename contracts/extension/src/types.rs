//! Versioned value objects for external Harness extensions (`ADR-0004`, ).

use pcode_contracts_core::{ConversationId, EntryId, JoinPolicy, SignalKey, TaskId, TaskOutcome};
use pcode_delta::{JsonObject, JsonValue};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Metadata identifying an external extension bundle.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExtensionMetadata {
    /// Stable unique extension identifier (e.g., `app.coding`, `app.approval-gate`).
    pub name: String,
    /// Positive schema/implementation version.
    pub version: u32,
}

/// Replay policy controlling crash recovery behavior for a tool.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ReplayPolicy {
    /// Idempotent/read-only tool that may safely re-run after a host crash.
    Safe,
    /// Side-effectful tool; host crash during execution records `tool_interrupted` instead of replaying.
    #[default]
    Unsafe,
}

/// Who may invoke a registered tool.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ToolCaller {
    /// Directly callable by the LLM model turn.
    Model,
    /// Callable by other tools via nested `execute_tool`.
    Tools,
}

fn default_callers() -> Vec<ToolCaller> {
    vec![ToolCaller::Model, ToolCaller::Tools]
}

/// Model-facing tool schema descriptor.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolDescriptor {
    /// Tool name offered to the model.
    pub name: String,
    /// Natural-language description for the model.
    pub description: String,
    /// JSON Schema describing expected arguments.
    pub parameters_schema: JsonValue,
    /// Crash recovery replay policy (defaults to [`ReplayPolicy::Unsafe`]).
    #[serde(default)]
    pub replay_policy: ReplayPolicy,
    /// Allowed callers (defaults to both `Model` and `Tools`).
    #[serde(default = "default_callers")]
    pub callers: Vec<ToolCaller>,
    /// When true, omitted from initial model tool declarations until activated via `control.add_tools`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub deferred: bool,
    /// Optional namespace owning this tool (e.g., an MCP server namespace).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,
    /// Optional JSON Schema validating structured output produced by this tool.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub structured_output_schema: Option<JsonValue>,
}

impl Default for ToolDescriptor {
    fn default() -> Self {
        Self {
            name: String::new(),
            description: String::new(),
            parameters_schema: serde_json::json!({ "type": "object" }),
            replay_policy: ReplayPolicy::Unsafe,
            callers: default_callers(),
            deferred: false,
            namespace: None,
            structured_output_schema: None,
        }
    }
}

/// Tool namespace metadata declared by extensions (e.g., pending MCP server connections).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExtensionNamespace {
    /// Unique namespace name (prefix before `__`).
    pub name: String,
    /// Optional human/model-readable description.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Optional instructions injected when tools in this namespace are active.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instructions: Option<String>,
    /// True while external transport/MCP tools for this namespace are still connecting.
    #[serde(default)]
    pub pending: bool,
}

/// Request parameters for invoking a nested child tool via `ToolExecutionContext::execute_tool`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NestedToolRequest {
    /// Stable idempotency key within the calling tool task.
    pub key: String,
    /// Target tool name (or suffix when `namespace` is specified).
    pub tool_name: String,
    /// Tool arguments object.
    pub arguments: JsonObject,
    /// Optional namespace for pending-namespace resolution (`<ns>__<tool>`).
    pub namespace: Option<String>,
    /// When `true`, await completion; when `false`, return immediately with `task_id` for `ToolPark::Wait`.
    pub wait: bool,
}

/// Result returned by a completed nested tool execution.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NestedToolExecutionResult {
    /// Child `pcode.tool` task ID.
    pub task_id: TaskId,
    /// Model-facing content produced by the nested tool.
    pub content: String,
    /// True when the nested tool produced an error result.
    pub is_error: bool,
    /// Optional structured display details.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<JsonValue>,
    /// Optional compact subject summary (`<= 1024` JSON chars).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subject: Option<JsonValue>,
    /// Total duration in ms from child start to settlement.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
    /// Structured diagnostics produced by the nested call.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub diagnostics: Vec<JsonValue>,
}

/// Outcome returned by `ToolExecutionContext::execute_tool`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NestedToolOutcome {
    /// Nested tool finished synchronously (when `wait: true` or cached replay hit).
    Completed(NestedToolExecutionResult),
    /// Nested tool spawned asynchronously (`wait: false`); caller may pass `task_id` to `ToolPark::Wait`.
    Handle { task_id: TaskId },
}

/// Classification of how a run ended, passed to pure observation hook `on_run_end`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum RunEndKind {
    /// Run produced a final answer entry.
    Answered { answer_entry_id: EntryId },
    /// Run ended without answering (failed, aborted, turn_limit, etc.).
    Unanswered { reason: String },
    /// Run was cut short by a context reset.
    Cut,
}

/// Pure post-publish observation summary emitted once per run end.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RunEndSummary {
    /// Conversation whose run ended.
    pub conversation_id: ConversationId,
    /// Generation task that ended the run.
    pub task_id: TaskId,
    /// How the run ended.
    pub end: RunEndKind,
}

/// Nine-category structured report taxonomy emitted via `on_report`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReportKind {
    /// Fatal storage failure that poisoned the Session.
    StorageFailed,
    /// Scheduler faulted a task (e.g., restart limit or unrecoverable error).
    TaskFaulted,
    /// Unsafe tool or task was interrupted across a host restart.
    TaskInterrupted,
    /// Task or document schema migration failed.
    MigrationFailed,
    /// Registered task handler version is older than stored record.
    TaskOutdated,
    /// Task handler returned a non-fatal error.
    TaskError,
    /// Extension hook, tool wrapper, or section renderer threw an error.
    ExtensionError,
    /// Host callback (clock, wake, timer) failed.
    HostError,
    /// Synchronous observer/listener failed.
    ListenerError,
}

/// Structured diagnostic report delivered to the host `on_report` callback.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HarnessReport {
    /// Canonical report category.
    pub kind: ReportKind,
    /// Human-readable error message.
    pub message: String,
    /// Optional conversation attribution.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conversation_id: Option<ConversationId>,
    /// Optional task attribution.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<TaskId>,
    /// Optional extension attribution.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub extension: Option<String>,
}

/// Post-execution control directives returned alongside a tool result.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolControl {
    /// If every tool in the round sets `terminate: true`, the run settles after this round without another model call.
    #[serde(default)]
    pub terminate: bool,
    /// Appends a `pcode.reset` (`head: "self"`) handoff entry carrying this text before the next turn.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handoff: Option<String>,
    /// Tool names to append to the conversation's `pcode.agent.tools` allowlist before the next turn.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub add_tools: Vec<String>,
}

/// Durable suspension instruction returned by a suspendable tool.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum ToolPark {
    /// Park waiting on a deadline and/or one or more single-use signals.
    Sleep {
        /// Tool-private checkpoint persisted across restarts.
        checkpoint: JsonValue,
        /// Optional wake deadline in epoch milliseconds.
        until: Option<u64>,
        /// Signal keys awaited while sleeping.
        signals: Vec<SignalKey>,
    },
    /// Park waiting on child or peer tasks.
    Wait {
        /// Tool-private checkpoint persisted across restarts.
        checkpoint: JsonValue,
        /// Target task IDs awaited.
        on: Vec<TaskId>,
        /// Join policy (`AllSettled` or `FailFast`).
        policy: JoinPolicy,
    },
}

/// Result returned by one invocation of a tool handler.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ToolExecutionOutput {
    /// Tool finished and produced its model-facing result.
    Result {
        /// Model-facing text content.
        content: String,
        /// Optional structured display details stored in entry `data`.
        details: Option<JsonValue>,
        /// True when the tool result represents a tool-level error.
        is_error: bool,
        /// Optional control directives (`terminate`, `handoff`, `add_tools`).
        control: ToolControl,
    },
    /// Tool parked durably and will be re-entered on wake.
    Park(ToolPark),
}

/// Durable state transition returned by an [`crate::ExtensionTaskHandler`] phase.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExtensionTaskStep {
    /// Advance to another running phase with a new checkpoint.
    Running { checkpoint: JsonValue },
    /// Park waiting on target tasks.
    Waiting {
        checkpoint: JsonValue,
        on: Vec<TaskId>,
        policy: JoinPolicy,
    },
    /// Park sleeping on a deadline and/or signals.
    Sleeping {
        checkpoint: JsonValue,
        until: Option<u64>,
        signals: Vec<SignalKey>,
    },
    /// Finish the task with a terminal outcome.
    Terminal { outcome: TaskOutcome },
}

/// Decision returned by a `beforeTool` lifecycle hook.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BeforeToolDecision {
    /// Allow tool execution, optionally substituting normalized arguments.
    Allow { arguments: Option<JsonObject> },
    /// Block tool execution and write an error `pcode.tool-result` with `reason`.
    Block { reason: String },
    /// Park `pcode.tool` in `Sleeping` (`phase: "call"`) before execution; gates re-run on wake.
    Sleep {
        until: Option<u64>,
        signals: Vec<SignalKey>,
    },
}

/// Input handed to an `afterTool` hook.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AfterToolInput {
    /// Tool call identifier.
    pub call_id: String,
    /// Tool name.
    pub tool_name: String,
    /// Current model-facing text content.
    pub content: String,
    /// Optional structured display details.
    pub details: Option<JsonValue>,
    /// True if tool reported an error.
    pub is_error: bool,
}

/// Optional rewrite returned by an `afterTool` hook.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AfterToolDecision {
    /// Replacement text content if provided.
    pub content: Option<String>,
    /// Replacement details if provided.
    pub details: Option<JsonValue>,
    /// Replacement error flag if provided.
    pub is_error: Option<bool>,
}

/// Hook request to spawn a durable child task owned by `pcode.generation`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HookTaskRequest {
    /// Registered task kind name (non-`pcode.*`).
    pub kind: String,
    /// Durable JSON task input.
    pub input: JsonValue,
}

/// Decision returned by an `afterTools` hook.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AfterToolsDecision {
    /// Optional child tasks to wait for before continuing the round.
    pub tasks: Vec<HookTaskRequest>,
    /// If true, terminate the run after the current tool round.
    pub terminate: bool,
}

/// Decision returned by an `onYield` hook.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum YieldHookDecision {
    /// Keep the run open and append a continuation input entry for another generation turn.
    Continue { content: String },
    /// Spawn review/verification child tasks while keeping run inputs open (`LiveRun.yield_answer`).
    Tasks { tasks: Vec<HookTaskRequest> },
}

/// Input handed to a `beforeCompact` hook.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BeforeCompactInput {
    /// Conversation being compacted.
    pub conversation_id: ConversationId,
    /// Reason string (`manual`, `threshold`, `overflow`).
    pub reason: String,
    /// First kept verbatim entry ID.
    pub first_kept: EntryId,
    /// Ordered messages from the prefix selected for summarization.
    pub messages: Vec<JsonValue>,
    /// Optional user/caller instructions.
    pub instructions: Option<String>,
}

/// Decision returned by a `beforeCompact` hook.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BeforeCompactDecision {
    /// Decline compaction cleanly (completes without writing a summary entry).
    Decline,
    /// Provide a custom summary directly, skipping the model summarization call.
    Summary { summary: String },
}

/// Read-only context handed to a [`crate::PromptSectionHandler`] during `pcode.generation` `prepare`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PromptInput {
    /// Target conversation ID.
    pub conversation_id: ConversationId,
    /// Tool names currently offered for this turn.
    pub offered_tools: Vec<String>,
    /// Sections currently active in the conversation's system prompt history.
    pub shown_sections: BTreeMap<String, String>,
    /// Latest visible entry ID in the active conversation, if any.
    pub latest_entry_id: Option<EntryId>,
}
