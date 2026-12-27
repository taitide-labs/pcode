use crate::{ExtensionCommitBatch, ExtensionError};
use pcode_contracts_core::{
    ContractError, ConversationId, EntryId, EntryRecord, JoinPolicy, SignalKey, TaskId,
    TaskOutcome, ToolExecutionMode,
};
use pcode_delta::{JsonObject, JsonValue};
use pcode_model::{
    ModelMessage, ModelRef, ModelToolDeclaration, ModelUsage, ToolResultContentBlock,
    UserContentBlock,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Built-in signal name emitted when a pending extension namespace finishes connecting.
pub const NAMESPACE_READY_SIGNAL: &str = "sys.namespace-ready";

/// Returns the deterministic [`SignalKey`] emitted when `namespace` finishes connecting.
pub fn namespace_ready_signal_key(namespace: &str) -> Result<SignalKey, ContractError> {
    SignalKey::new(NAMESPACE_READY_SIGNAL, namespace)
}

/// Execution phase for [`crate::ExtensionHooks::before_tool`] gating.
///
/// Hooks execute stably ordered by phase: [`Self::Transform`], then [`Self::Policy`],
/// then [`Self::Observe`]. Arguments become frozen once the pipeline leaves [`Self::Transform`].
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub enum HookPhase {
    #[default]
    Transform,
    Policy,
    Observe,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExtensionMetadata {
    pub name: String,
    pub version: u32,
    #[serde(default)]
    pub mandatory: bool,
}

impl ExtensionMetadata {
    /// Constructs non-mandatory extension metadata.
    #[must_use]
    pub fn new(name: impl Into<String>, version: u32) -> Self {
        Self {
            name: name.into(),
            version,
            mandatory: false,
        }
    }

    /// Marks this extension as mandatory so selection filters cannot drop it.
    #[must_use]
    pub const fn with_mandatory(mut self, mandatory: bool) -> Self {
        self.mandatory = mandatory;
        self
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[expect(
    clippy::exhaustive_enums,
    reason = "closed two-way crash replay safety policy"
)]
pub enum ReplayPolicy {
    Safe,
    #[default]
    Unsafe,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub enum ToolCaller {
    Model,
    Tools,
}

fn default_callers() -> Vec<ToolCaller> {
    vec![ToolCaller::Model, ToolCaller::Tools]
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[expect(
    clippy::exhaustive_enums,
    reason = "closed two-way output truncation retention side"
)]
pub enum OutputRetain {
    #[default]
    Head,
    Tail,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolOutputLimits {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_bytes: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_lines: Option<usize>,
    #[serde(default)]
    pub retain: OutputRetain,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OutputWindow {
    pub max_bytes: usize,
    pub max_lines: usize,
    pub min_interval_ms: u64,
    pub bytes_per_second: usize,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OutputSkip {
    pub bytes: usize,
    pub lines: usize,
    #[serde(default)]
    pub ends_with_newline: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RetainedOutput {
    pub text: String,
    pub truncated: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub enum DiagnosticSeverity {
    Info,
    Warn,
    Error,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolDiagnostic {
    pub severity: DiagnosticSeverity,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
}

impl ToolDiagnostic {
    #[must_use]
    pub fn info(message: impl Into<String>, code: Option<String>) -> Self {
        Self {
            severity: DiagnosticSeverity::Info,
            message: message.into(),
            code,
        }
    }

    #[must_use]
    pub fn warn(message: impl Into<String>, code: Option<String>) -> Self {
        Self {
            severity: DiagnosticSeverity::Warn,
            message: message.into(),
            code,
        }
    }

    #[must_use]
    pub fn error(message: impl Into<String>, code: Option<String>) -> Self {
        Self {
            severity: DiagnosticSeverity::Error,
            message: message.into(),
            code,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolSubjectOutcome {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub structured_output: Option<JsonValue>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<JsonValue>,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution_mode: Option<ToolExecutionMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_limits: Option<ToolOutputLimits>,
}

impl ToolDescriptor {
    #[must_use]
    pub fn to_model_declaration(&self) -> ModelToolDeclaration {
        ModelToolDeclaration {
            name: self.name.clone(),
            description: self.description.clone(),
            parameters_schema: self.parameters_schema.clone(),
        }
    }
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
            execution_mode: None,
            output_limits: None,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wait_timeout_ms: Option<u64>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentSnapshot {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<ModelRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub offered_tools: Vec<ToolDescriptor>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub callable_tools: Vec<ToolDescriptor>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub deferred_tools: Vec<ToolDescriptor>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub namespaces: Vec<ExtensionNamespace>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NestedToolRequest {
    pub key: Option<String>,
    pub tool_name: String,
    pub arguments: JsonObject,
    pub namespace: Option<String>,
    pub wait: bool,
    pub progress: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NestedToolExecutionResult {
    pub task_id: TaskId,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub structured: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub structured_output: Option<JsonValue>,
    pub is_error: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_text: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<JsonValue>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub diagnostics: Vec<ToolDiagnostic>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<ModelUsage>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subject: Option<JsonObject>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
}

#[derive(Debug, Clone, PartialEq)]
#[expect(
    clippy::exhaustive_enums,
    reason = "closed two-way nested tool return: completed result or deferred handle"
)]
pub enum NestedToolOutcome {
    Completed(Box<NestedToolExecutionResult>),
    Handle { task_id: TaskId },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub enum RunAnswerReason {
    Answer,
    Terminate,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RunSummary {
    pub reason: RunAnswerReason,
    pub first: EntryId,
    pub answer: EntryId,
    pub last: EntryId,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum RunCut {
    Aborted,
    Faulted,
    Orphaned,
    RestartLimit,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
#[non_exhaustive]
pub enum RunEnd {
    Answered {
        task_id: TaskId,
        summary: RunSummary,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cut: Option<RunCut>,
    },
    Unanswered {
        task_id: TaskId,
        reason: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        detail: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        first: Option<EntryId>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        last: Option<EntryId>,
    },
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
#[non_exhaustive]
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

/// Unforgeable, single-use proof token authorizing a [`ToolExecutionOutput::Park`] return.
///
/// Only constructible via [`crate::ToolExecutionContext::park`] inside a leaf [`crate::ToolHandler`],
/// bound to the active `call_id` and intentionally non-`Clone` so [`crate::ToolWrapper`] layers
/// cannot synthesize, cache-and-replay, or swap park outcomes across calls.
#[derive(Debug, PartialEq, Eq)]
pub struct ParkTicket {
    call_id: String,
    park: ToolPark,
}

impl ParkTicket {
    #[must_use]
    pub(crate) const fn new(call_id: String, park: ToolPark) -> Self {
        Self { call_id, park }
    }

    /// Returns the tool call identifier this ticket was minted for.
    #[must_use]
    pub fn call_id(&self) -> &str {
        &self.call_id
    }

    /// Borrows the underlying [`ToolPark`] directive.
    #[must_use]
    pub const fn park(&self) -> &ToolPark {
        &self.park
    }

    /// Consumes this ticket and returns the underlying [`ToolPark`] directive.
    #[must_use]
    pub fn into_park(self) -> ToolPark {
        self.park
    }

    /// Consumes this ticket only if its bound `call_id` matches `expected_call_id`.
    pub fn into_park_for_call(self, expected_call_id: &str) -> Result<ToolPark, ExtensionError> {
        if self.call_id != expected_call_id {
            return Err(ExtensionError::invalid_input(format!(
                "park ticket call_id `{}` does not match active call `{expected_call_id}`",
                self.call_id
            )));
        }
        Ok(self.park)
    }
}

#[derive(Debug, PartialEq)]
#[expect(
    clippy::exhaustive_enums,
    reason = "closed two-way tool execution outcome: terminal result or park"
)]
pub enum ToolExecutionOutput {
    Result {
        output: Option<Vec<ToolResultContentBlock>>,
        structured_output: Option<JsonValue>,
        details: Option<JsonValue>,
        diagnostics: Vec<ToolDiagnostic>,
        usage: Option<ModelUsage>,
        is_error: bool,
        control: ToolControl,
    },
    Park(ParkTicket),
}

impl ToolExecutionOutput {
    #[must_use]
    pub fn text(content: impl Into<String>) -> Self {
        Self::Result {
            output: Some(vec![ToolResultContentBlock::text(content)]),
            structured_output: None,
            details: None,
            diagnostics: Vec::new(),
            usage: None,
            is_error: false,
            control: ToolControl::default(),
        }
    }

    #[must_use]
    pub fn error_text(content: impl Into<String>) -> Self {
        Self::Result {
            output: Some(vec![ToolResultContentBlock::text(content)]),
            structured_output: None,
            details: None,
            diagnostics: Vec::new(),
            usage: None,
            is_error: true,
            control: ToolControl::default(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ParentCallRef {
    pub task_id: TaskId,
    pub call_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolHookCall {
    pub id: String,
    pub name: String,
    #[serde(default)]
    pub arguments: JsonObject,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<ParentCallRef>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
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
        batch: Option<ExtensionCommitBatch>,
    },
}

impl BeforeToolDecision {
    /// Constructs a [`Self::Sleep`] decision without an atomic commit batch.
    #[must_use]
    pub const fn sleep(until: Option<u64>, signals: Vec<SignalKey>) -> Self {
        Self::Sleep {
            until,
            signals,
            batch: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct AfterToolInput {
    pub output: Vec<ToolResultContentBlock>,
    pub structured_output: Option<JsonValue>,
    pub details: Option<JsonValue>,
    pub diagnostics: Vec<ToolDiagnostic>,
    pub usage: Option<ModelUsage>,
    pub is_error: bool,
    pub control: ToolControl,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct AfterToolDecision {
    pub output: Option<Vec<ToolResultContentBlock>>,
    pub structured_output: Option<JsonValue>,
    pub details: Option<JsonValue>,
    pub diagnostics: Option<Vec<ToolDiagnostic>>,
    pub is_error: Option<bool>,
    pub control: Option<ToolControl>,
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
#[non_exhaustive]
pub enum YieldHookDecision {
    Continue { content: Vec<UserContentBlock> },
    Tasks { tasks: Vec<HookTaskRequest> },
}

#[derive(Debug, Clone, PartialEq)]
pub struct BeforeCompactInput {
    pub conversation_id: ConversationId,
    pub reason: String,
    pub first_kept: EntryId,
    pub entries: Vec<EntryRecord>,
    pub messages: Vec<ModelMessage>,
    pub instructions: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum BeforeCompactDecision {
    Decline,
    Summary { summary: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PromptInput {
    pub conversation_id: ConversationId,
    pub agent: AgentSnapshot,
    pub shown_sections: BTreeMap<String, String>,
    pub latest_entry_id: Option<EntryId>,
}
