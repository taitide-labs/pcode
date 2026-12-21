//! Versioned value objects for external Harness extensions (`ADR-0004`, `spec.md §7`, `suspendable/spec.md`).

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

/// Replay policy controlling crash recovery behavior for a tool (`spec.md §8.5`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ReplayPolicy {
    /// Idempotent/read-only tool that may safely re-run after a host crash.
    Safe,
    /// Side-effectful tool; host crash during execution records `tool_interrupted` instead of replaying.
    #[default]
    Unsafe,
}

/// Model-facing tool schema descriptor (`spec.md §7.3`).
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
}

/// Post-execution control directives returned alongside a tool result (`spec.md §8.5`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolControl {
    /// If every tool in the round sets `terminate: true`, the run settles after this round without another model call.
    #[serde(default)]
    pub terminate: bool,
    /// Appends a `pi.reset` (`head: "self"`) handoff entry carrying this text before the next turn.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handoff: Option<String>,
    /// Tool names to append to the conversation's `pi.agent.tools` allowlist before the next turn.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub add_tools: Vec<String>,
}

/// Durable suspension instruction returned by a suspendable tool (`suspendable/spec.md §4`).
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

/// Result returned by one invocation of a tool handler (`spec.md §8.5`, `suspendable/spec.md §4`).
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
    /// Tool parked durably and will be re-entered on wake (`suspendable/spec.md §4`).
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

/// Decision returned by a `beforeTool` lifecycle hook (`spec.md §7.2`, `suspendable/spec.md §5`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BeforeToolDecision {
    /// Allow tool execution, optionally substituting normalized arguments.
    Allow { arguments: Option<JsonObject> },
    /// Block tool execution and write an error `pi.toolResult` with `reason`.
    Block { reason: String },
    /// Park `pi.tool` in `Sleeping` (`phase: "call"`) before execution; gates re-run on wake (`suspendable/spec.md §5`).
    Sleep {
        until: Option<u64>,
        signals: Vec<SignalKey>,
    },
}

/// Input handed to an `afterTool` hook (`spec.md §7.2`).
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

/// Hook request to spawn a durable child task owned by `pi.generation` (`suspendable/spec.md §6`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HookTaskRequest {
    /// Registered task kind name (non-`pi.*`).
    pub kind: String,
    /// Durable JSON task input.
    pub input: JsonValue,
}

/// Decision returned by an `afterTools` hook (`suspendable/spec.md §6`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AfterToolsDecision {
    /// Optional child tasks to wait for before continuing the round.
    pub tasks: Vec<HookTaskRequest>,
    /// If true, terminate the run after the current tool round.
    pub terminate: bool,
}

/// Decision returned by an `onYield` hook (`spec.md §7.2`, `suspendable/spec.md §6`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum YieldHookDecision {
    /// Keep the run open and append a continuation input entry for another generation turn.
    Continue { content: String },
    /// Spawn review/verification child tasks while keeping run inputs open (`LiveRun.yield_answer`).
    Tasks { tasks: Vec<HookTaskRequest> },
}

/// Input handed to a `beforeCompact` hook (`spec.md §8.7`).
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

/// Decision returned by a `beforeCompact` hook (`spec.md §8.7`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BeforeCompactDecision {
    /// Decline compaction cleanly (completes without writing a summary entry).
    Decline,
    /// Provide a custom summary directly, skipping the model summarization call.
    Summary { summary: String },
}

/// Read-only context handed to a [`crate::PromptSectionHandler`] during `pi.generation` `prepare`.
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
