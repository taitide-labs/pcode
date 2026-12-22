use pcode_contracts_core::{ConversationId, EntryId, JoinPolicy, SignalKey, TaskId, TaskOutcome};
use pcode_delta::{JsonObject, JsonValue};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExtensionMetadata {
    pub name: String,
    pub version: u32,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ReplayPolicy {
    Safe,
    #[default]
    Unsafe,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ToolCaller {
    Model,
    Tools,
}

fn default_callers() -> Vec<ToolCaller> {
    vec![ToolCaller::Model, ToolCaller::Tools]
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolDescriptor {
    pub name: String,
    pub description: String,
    pub parameters_schema: JsonValue,
    #[serde(default)]
    pub replay_policy: ReplayPolicy,
    #[serde(default = "default_callers")]
    pub callers: Vec<ToolCaller>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub deferred: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExtensionNamespace {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instructions: Option<String>,
    #[serde(default)]
    pub pending: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NestedToolRequest {
    pub key: String,
    pub tool_name: String,
    pub arguments: JsonObject,
    pub namespace: Option<String>,
    pub wait: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NestedToolExecutionResult {
    pub task_id: TaskId,
    pub content: String,
    pub is_error: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<JsonValue>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subject: Option<JsonValue>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub diagnostics: Vec<JsonValue>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NestedToolOutcome {
    Completed(NestedToolExecutionResult),
    Handle { task_id: TaskId },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum RunEndKind {
    Answered { answer_entry_id: EntryId },
    Unanswered { reason: String },
    Cut,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RunEndSummary {
    pub conversation_id: ConversationId,
    pub task_id: TaskId,
    pub end: RunEndKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ReportKind {
    StorageFailed,
    TaskFaulted,
    TaskInterrupted,
    MigrationFailed,
    TaskOutdated,
    TaskError,
    ExtensionError,
    HostError,
    ListenerError,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HarnessReport {
    pub kind: ReportKind,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conversation_id: Option<ConversationId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<TaskId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub extension: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolControl {
    #[serde(default)]
    pub terminate: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handoff: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub add_tools: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum ToolPark {
    Sleep {
        checkpoint: JsonValue,
        until: Option<u64>,
        signals: Vec<SignalKey>,
    },
    Wait {
        checkpoint: JsonValue,
        on: Vec<TaskId>,
        policy: JoinPolicy,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ToolExecutionOutput {
    Result {
        content: String,
        details: Option<JsonValue>,
        is_error: bool,
        control: ToolControl,
    },
    Park(ToolPark),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExtensionTaskStep {
    Running {
        checkpoint: JsonValue,
    },
    Waiting {
        checkpoint: JsonValue,
        on: Vec<TaskId>,
        policy: JoinPolicy,
    },
    Sleeping {
        checkpoint: JsonValue,
        until: Option<u64>,
        signals: Vec<SignalKey>,
    },
    Terminal {
        outcome: TaskOutcome,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BeforeToolDecision {
    Allow {
        arguments: Option<JsonObject>,
    },
    Block {
        reason: String,
    },
    Sleep {
        until: Option<u64>,
        signals: Vec<SignalKey>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AfterToolInput {
    pub call_id: String,
    pub tool_name: String,
    pub content: String,
    pub details: Option<JsonValue>,
    pub is_error: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AfterToolDecision {
    pub content: Option<String>,
    pub details: Option<JsonValue>,
    pub is_error: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HookTaskRequest {
    pub kind: String,
    pub input: JsonValue,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AfterToolsDecision {
    pub tasks: Vec<HookTaskRequest>,
    pub terminate: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum YieldHookDecision {
    Continue { content: String },
    Tasks { tasks: Vec<HookTaskRequest> },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BeforeCompactInput {
    pub conversation_id: ConversationId,
    pub reason: String,
    pub first_kept: EntryId,
    pub messages: Vec<JsonValue>,
    pub instructions: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BeforeCompactDecision {
    Decline,
    Summary { summary: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PromptInput {
    pub conversation_id: ConversationId,
    pub offered_tools: Vec<String>,
    pub shown_sections: BTreeMap<String, String>,
    pub latest_entry_id: Option<EntryId>,
}
