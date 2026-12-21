//! Pure protocol DTOs for versioned extensions, tools, hooks, prompt sections, and custom tasks (`ADR-0004`).

use pcode_contracts_core::{ConversationId, EntryId, JoinPolicy, SignalKey, TaskId, TaskOutcome};
use pcode_delta::{JsonObject, JsonValue};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Metadata identifying a versioned extension bundle.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExtensionMetadata {
    /// Globally unique extension name (e.g., `ext.coding`, `ext.approval`, `ext.subagent`).
    pub name: String,
    /// Monotonic contract version.
    pub version: u32,
}

/// Explicit crash-replay safety policy for a tool (`harness:INV-03`: defaults to `Unsafe`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ReplayPolicy {
    /// Never rerun automatically after a crash past intent commit; report `interrupted`.
    #[default]
    Unsafe,
    /// Idempotent tool that may safely re-execute after a crash past intent commit.
    Safe,
}

/// Static declaration of a tool exposed to the model and Harness.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolDescriptor {
    /// Unique tool name offered to the model.
    pub name: String,
    /// Short model-facing description.
    pub description: String,
    /// JSON Schema describing accepted object arguments.
    pub parameters_schema: JsonValue,
    /// Crash-replay policy (defaults to [`ReplayPolicy::Unsafe`]).
    #[serde(default)]
    pub replay_policy: ReplayPolicy,
}

/// Optional run-control directives returned by a completed tool result (`spec.md §8.5`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolControl {
    /// Request ending the current run after this tool round completes.
    #[serde(default)]
    pub terminate: bool,
    /// Optional handoff text that appends a `pi.reset` entry before the next turn.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handoff: Option<String>,
    /// Tool names to add to the conversation's `pi.agent` tool list for subsequent turns.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub add_tools: Vec<String>,
}

/// Zero-process suspension request returned by `ToolHandler::execute` (`suspendable/spec.md §4`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum ToolPark {
    /// Park the tool task in `Sleeping` waiting for a deadline and/or external signals.
    Sleeping {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        until: Option<u64>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        signals: Vec<SignalKey>,
        checkpoint: JsonValue,
    },
    /// Park the tool task in `Waiting` waiting for child tasks to settle.
    Waiting {
        on: Vec<TaskId>,
        policy: JoinPolicy,
        checkpoint: JsonValue,
    },
}

/// Result returned by `ToolHandler::execute`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum ToolExecutionOutput {
    /// Tool settled with a final model-facing result.
    Result {
        content: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        details: Option<JsonValue>,
        #[serde(default)]
        is_error: bool,
        #[serde(default)]
        control: ToolControl,
    },
    /// Tool parked without holding a process invocation.
    Park(ToolPark),
}

/// Next durable state returned by an [`crate::ExtensionTaskHandler`] phase.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExtensionTaskStep {
    /// Advance to a new checkpoint while continuing to run.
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
    /// Finalize task outcome.
    Terminal { outcome: TaskOutcome },
}

/// Decision returned by a `beforeTool` gate hook (`suspendable/spec.md §5`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum BeforeToolDecision {
    /// Allow execution, optionally rewriting the validated arguments.
    Allow {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        arguments: Option<JsonObject>,
    },
    /// Block execution with an explanatory error message (no intent committed).
    Block { reason: String },
    /// Park the tool call at the gate in `Sleeping` until a signal or deadline wakes it (`harness:INV-04`).
    Sleep {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        until: Option<u64>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        signals: Vec<SignalKey>,
    },
}

/// Input passed to `afterTool` hooks.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AfterToolInput {
    /// Tool name.
    pub tool_name: String,
    /// Tool call ID.
    pub call_id: String,
    /// Final result content text.
    pub content: String,
    /// Whether the result is an error.
    pub is_error: bool,
    /// Optional structured details.
    pub details: Option<JsonValue>,
}

/// Optional mutation returned by an `afterTool` hook.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AfterToolDecision {
    /// Replacement content text if provided.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content: Option<String>,
    /// Replacement error flag if provided.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub is_error: Option<bool>,
}

/// Task creation request returned by `afterTools`, `onYield`, or `afterRun` hooks (`suspendable/spec.md §6`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HookTaskRequest {
    /// Registered custom task kind name (must not be a built-in `pi.*` kind).
    pub kind: String,
    /// Durable JSON input for the spawned task.
    pub input: JsonValue,
}

/// Decision returned by an `afterTools` hook after a tool round completes.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AfterToolsDecision {
    /// Optional tasks spawned as children of the generation and awaited with `AllSettled`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tasks: Vec<HookTaskRequest>,
    /// Direct request to terminate the run after this tool round.
    #[serde(default)]
    pub terminate: bool,
}

/// Decision returned by an `onYield` hook before a `stop` answer settles inputs (`suspendable/spec.md §6`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum YieldHookDecision {
    /// Send the agent back to work in the same run with a continuation user input.
    Continue { content: String },
    /// Spawn review tasks and hold run settlement until they finish.
    Tasks { tasks: Vec<HookTaskRequest> },
}

/// Context passed when rendering dynamic system prompt sections (`spec.md §7.1, §7.4`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PromptInput {
    /// Target conversation ID.
    pub conversation_id: ConversationId,
    /// Resolved tool names currently offered to the model.
    pub offered_tools: Vec<String>,
    /// Sections already active in the conversation transcript.
    pub shown_sections: BTreeMap<String, String>,
    /// Latest assistant/user entry ID if present.
    pub latest_entry_id: Option<EntryId>,
}
