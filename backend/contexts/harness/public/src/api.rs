//! Synchronous command/query DTOs published by the Harness bounded context.

use pcode_delta::{JsonObject, JsonValue};
use pcode_session::{
    ConversationId, ConversationRecord, EntryDraft, EntryId, JoinPolicy, SignalKey, SubmissionId,
    SubmissionStatus, TaskBlockedReason, TaskId,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Deterministic queue drain mode for steer and follow-up items.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum QueueMode {
    /// Select only the oldest queued item of that mode per boundary.
    #[default]
    OneAtATime,
    /// Select every queued item of that mode in ID order per boundary.
    All,
}

/// Execution strategy for multiple tool calls returned in one assistant turn.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ToolExecutionMode {
    /// Spawn all tool calls in the round concurrently and wait with `AllSettled`.
    #[default]
    Parallel,
    /// Spawn and wait for one tool call at a time in call order.
    Sequential,
}

/// Admission policy when submitting an input to a busy conversation.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum WhenBusy {
    /// Queue as a steering input placed at the next `postTools` boundary.
    #[default]
    Steer,
    /// Queue as a follow-up input placed only at the run's `final` boundary.
    FollowUp,
    /// Reject with `ConversationBusy` without writing a submission.
    Reject,
}

/// Admission policy when submitting an input to an idle conversation.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum WhenIdle {
    /// Start a new run immediately (or drain behind existing inbox items).
    #[default]
    Start,
    /// Reject with `ConversationIdle` without writing a submission.
    Reject,
}

/// Policy controlling whether a queued input survives `Conversation::abort`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum OnAbortPolicy {
    /// Withdraw the queued input during conversation abort.
    #[default]
    Withdraw,
    /// Keep the queued input in `pcode.inbox` during conversation abort.
    Keep,
}

/// Policy controlling queued inputs when a run fails.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum AfterFailedRunPolicy {
    /// Leave queued inputs in `pcode.inbox`.
    #[default]
    Keep,
    /// Immediately run a final boundary to start the next queued input.
    Continue,
    /// Settle queued inputs as `unanswered` (`run_failed`), preserving queued writes.
    Withdraw,
}

/// Closed taxonomy of reasons a run ended without answering.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunFailureReason {
    /// Model request failed after retries, or required blocking compaction failed.
    ModelError,
    /// No model is configured or available.
    NoModel,
    /// Conversation or run task was aborted.
    Aborted,
    /// A queued reset started a new context at `postTools` before answering.
    Reset,
    /// Run task faulted unrecoverably or storage rejected its commit.
    Faulted,
    /// Run task was aborted while no registered handler could execute it.
    Orphaned,
    /// Host stopped mid-request more times than retry policy allows.
    Interrupted,
    /// Generation task hit `restart_limit` consecutive restarts without durable progress.
    RestartLimit,
    /// Active context did not end in a user message or tool result.
    NothingToAnswer,
    /// Tool rounds reached `max_turns`; a `Continue` submission can resume.
    TurnLimit,
}

impl RunFailureReason {
    /// Returns the canonical snake_case wire tag used in submission settlement metadata.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ModelError => "model_error",
            Self::NoModel => "no_model",
            Self::Aborted => "aborted",
            Self::Reset => "reset",
            Self::Faulted => "faulted",
            Self::Orphaned => "orphaned",
            Self::Interrupted => "interrupted",
            Self::RestartLimit => "restart_limit",
            Self::NothingToAnswer => "nothing_to_answer",
            Self::TurnLimit => "turn_limit",
        }
    }
}

/// Durable backoff retry policy for transient model provider errors.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RetrySettings {
    /// Maximum retry attempts after an initial retryable failure (`0` disables retries).
    pub max_retries: u32,
    /// Initial backoff delay in milliseconds (doubles each attempt).
    pub base_delay_ms: u64,
    /// Upper bound on backoff delay in milliseconds.
    pub max_delay_ms: u64,
}

impl Default for RetrySettings {
    fn default() -> Self {
        Self {
            max_retries: 2,
            base_delay_ms: 1_000,
            max_delay_ms: 30_000,
        }
    }
}

impl RetrySettings {
    /// Computes deterministic exponential backoff delay for zero-based `attempt`.
    #[must_use]
    pub fn delay_ms(&self, attempt: u32) -> u64 {
        let shift = attempt.min(16);
        let factor = 1u64.checked_shl(shift).unwrap_or(u64::MAX);
        self.base_delay_ms
            .saturating_mul(factor)
            .min(self.max_delay_ms)
    }
}

/// Automatic and manual compaction token thresholds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompactionSettings {
    /// Recent token budget preserved verbatim when selecting a compaction cut.
    pub keep_recent_tokens: usize,
    /// Optional token threshold at which `pcode.generation` triggers blocking compaction before a request.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub threshold_tokens: Option<usize>,
}

impl Default for CompactionSettings {
    fn default() -> Self {
        Self {
            keep_recent_tokens: 20_000,
            threshold_tokens: None,
        }
    }
}

/// Optional notification target delivered `pcode.submission-settled` when a submission settles.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubmissionNotify {
    /// Live task receiving `pcode.submission-settled`.
    pub task_id: TaskId,
    /// Single-use signal key under `pcode.submission-settled`.
    pub key: String,
}

/// Submission request admitted into a conversation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SubmitDraft {
    /// User input that starts or steers an agent run.
    Input {
        content: String,
        request_id: Option<String>,
        when_busy: WhenBusy,
        when_idle: WhenIdle,
        on_abort: OnAbortPolicy,
        entry_kind: Option<String>,
        entry_data: Option<JsonValue>,
        notify: Option<SubmissionNotify>,
    },
    /// Transcript write (display-only writes land immediately unless behind a queued reset).
    Write {
        draft: EntryDraft,
        request_id: Option<String>,
        notify: Option<SubmissionNotify>,
    },
    /// Continue an idle conversation on existing context without adding a user entry.
    Continue {
        request_id: Option<String>,
        notify: Option<SubmissionNotify>,
    },
}

/// Outcome returned by submitting a draft to a conversation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubmitOutcome {
    /// Assigned or deduplicated submission ID.
    pub submission_id: SubmissionId,
    /// Current durable status after admission.
    pub status: SubmissionStatus,
    /// True if `request_id` matched an existing submission without creating a duplicate (`harness:INV-01`).
    pub deduplicated: bool,
    /// Entry ID if placed or written immediately.
    pub entry_id: Option<EntryId>,
    /// Generation task ID if a new run started.
    pub run_task_id: Option<TaskId>,
}

/// Ordered item queued inside `pcode.inbox`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "camelCase")]
pub enum InboxItem {
    /// Steering input selected at `postTools` or `final`.
    Steer {
        id: SubmissionId,
        content: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        entry_kind: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        entry_data: Option<JsonValue>,
        #[serde(default)]
        on_abort: OnAbortPolicy,
    },
    /// Follow-up input selected at `final`.
    FollowUp {
        id: SubmissionId,
        content: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        entry_kind: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        entry_data: Option<JsonValue>,
        #[serde(default)]
        on_abort: OnAbortPolicy,
    },
    /// Queued transcript write entry.
    Write { id: SubmissionId, entry: JsonObject },
}

impl InboxItem {
    /// Returns the submission ID backing this inbox item.
    #[must_use]
    pub const fn submission_id(&self) -> SubmissionId {
        match self {
            Self::Steer { id, .. } | Self::FollowUp { id, .. } | Self::Write { id, .. } => *id,
        }
    }
}

/// One queued input withdrawn during `Conversation::abort`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WithdrawnInput {
    /// Conversation from which the input was withdrawn.
    pub conversation_id: ConversationId,
    /// Original queued item.
    pub item: InboxItem,
}

/// Result returned by `Conversation::abort`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConversationAbortResult {
    /// Queued inputs withdrawn atomically in the abort commit (excluding `on_abort: Keep`).
    pub withdrawn: Vec<WithdrawnInput>,
    /// Live tasks marked or orphaned by the abort.
    pub aborted_tasks: Vec<TaskId>,
}

/// Conversation-level agent configuration persisted in `pcode.agent`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentState {
    /// Model reference string (e.g., `mock/default`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    /// Selected extension names (resolved from `ExtensionRegistry` by name, never code).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub extensions: Option<Vec<String>>,
    /// Explicit tool allowlist (`None` enables all tools from selected extensions).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tools: Option<Vec<String>>,
    /// Optional base system instructions text.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instructions: Option<String>,
    /// Optional per-run maximum turn budget.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_turns: Option<u32>,
    /// Optional working directory hint for execution environment.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    /// Optional model thinking level passed through to the provider.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thinking_level: Option<String>,
    /// Optional model-visible tool filter separate from `tools` (supports deferred tool discovery).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_tools: Option<Vec<String>>,
    /// Deferred tools explicitly activated during this conversation via `ToolControl.add_tools`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub added_tools: Vec<String>,
    /// Optional conversation-specific compaction policy override.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compaction: Option<CompactionSettings>,
}

/// Runtime Harness settings controlling queue drainage, retries, streaming, and compaction defaults.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HarnessSettings {
    /// Steering item selection mode at boundaries.
    pub steering_mode: QueueMode,
    /// Follow-up item selection mode at final boundaries.
    pub follow_up_mode: QueueMode,
    /// Tool round execution strategy (`Parallel` or `Sequential`).
    pub tool_execution_mode: ToolExecutionMode,
    /// Handling of queued inputs after a failed run.
    pub after_failed_run: AfterFailedRunPolicy,
    /// Default model when `pcode.agent.model` is unset.
    pub default_model: String,
    /// Default max turns per run when `pcode.agent.max_turns` is unset.
    pub default_max_turns: u32,
    /// Retry backoff policy for transient model failures.
    pub retry: RetrySettings,
    /// Automatic and manual compaction settings.
    pub compaction: CompactionSettings,
    /// Flush window in milliseconds for deferred streaming progress commits to `pcode.live`.
    pub stream_persist_within_ms: u64,
    /// Consecutive host-crash restart limit.
    pub restart_limit: Option<u32>,
    /// Per-model compaction threshold overrides.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub model_compaction_overrides: BTreeMap<String, CompactionSettings>,
    /// Open underlying Session in read-only inspection mode.
    #[serde(default)]
    pub read_only: bool,
    /// Idle cache retention window in milliseconds for unobserved documents.
    #[serde(default = "default_retention_ms")]
    pub document_retention_ms: u64,
}

const fn default_retention_ms() -> u64 {
    600_000
}

impl HarnessSettings {
    /// Resolves effective compaction policy: conversation override -> model override -> global default.
    #[must_use]
    pub fn resolve_compaction(&self, agent: &AgentState, model: &str) -> CompactionSettings {
        if let Some(conv_override) = agent.compaction {
            return conv_override;
        }
        if let Some(model_override) = self.model_compaction_overrides.get(model) {
            return *model_override;
        }
        self.compaction
    }
}

impl Default for HarnessSettings {
    fn default() -> Self {
        Self {
            steering_mode: QueueMode::OneAtATime,
            follow_up_mode: QueueMode::OneAtATime,
            tool_execution_mode: ToolExecutionMode::Parallel,
            after_failed_run: AfterFailedRunPolicy::Keep,
            default_model: "default/model".to_owned(),
            default_max_turns: 16,
            retry: RetrySettings::default(),
            compaction: CompactionSettings::default(),
            stream_persist_within_ms: 500,
            restart_limit: Some(5),
            model_compaction_overrides: BTreeMap::new(),
            read_only: false,
            document_retention_ms: default_retention_ms(),
        }
    }
}

/// Reason a compaction task was triggered.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum CompactionReason {
    /// Requested explicitly by the user or host.
    Manual,
    /// Triggered by token threshold policy.
    Threshold,
    /// Triggered by model context overflow.
    Overflow,
}

impl CompactionReason {
    /// Returns the canonical wire string for hook inputs.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Manual => "manual",
            Self::Threshold => "threshold",
            Self::Overflow => "overflow",
        }
    }
}

/// Result receipt of a `pcode.compaction` task.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompactionResult {
    /// Entry ID when appended directly by a blocking compaction.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entry_id: Option<EntryId>,
    /// Submission ID when placed as a passive write submission.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub submission_id: Option<SubmissionId>,
    /// True if compaction was declined or discarded due to a newer active range head.
    #[serde(default)]
    pub skipped: bool,
}

/// Sliding window parameters for [`ConversationView`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConversationWindow {
    /// Optional inclusive starting entry ID for initial window attachment.
    pub from: Option<EntryId>,
    /// Minimum entries retained on splice (default 50).
    pub min: usize,
    /// Maximum entries before splicing down to `min` (default `2 * min`).
    pub max: usize,
}

impl Default for ConversationWindow {
    fn default() -> Self {
        Self {
            from: None,
            min: 50,
            max: 100,
        }
    }
}

/// Zero-replay CQRS read view of one conversation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConversationView {
    /// Conversation metadata record.
    pub conversation: ConversationRecord,
    /// Windowed visible transcript entries in ascending ID order.
    pub entries: Vec<pcode_session::EntryRecord>,
    /// Entry ID immediately preceding `entries`, if older history exists.
    pub before: Option<EntryId>,
    /// Mounted built-in documents (`pcode.agent`, `pcode.live`, `pcode.inbox`, `pcode.provider`, `pcode.usage`).
    pub docs: BTreeMap<String, JsonObject>,
}

/// Live task state summary projected into [`TaskGraph`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "camelCase")]
pub enum TaskGraphState {
    /// Ready for reservation.
    Pending { phase: String },
    /// Currently running off the commit line.
    Running { phase: String },
    /// Parked waiting on target tasks.
    Waiting {
        phase: String,
        on: Vec<TaskId>,
        policy: JoinPolicy,
    },
    /// Parked sleeping on deadline and/or signals.
    Sleeping {
        phase: String,
        until: Option<u64>,
        signals: Vec<SignalKey>,
    },
    /// Outcome decided; draining ordinary owned children.
    Completing { outcome_status: String },
}

/// One live task node in [`TaskGraph`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskGraphNode {
    /// Task identifier.
    pub id: TaskId,
    /// Task kind name.
    pub kind: String,
    /// Owning conversation scope.
    pub conversation_id: ConversationId,
    /// Optional owning parent task.
    pub owner: Option<TaskId>,
    /// Background boundary flag.
    pub background: bool,
    /// Durable cancellation intent flag.
    pub abort_requested: bool,
    /// Current live state summary.
    pub state: TaskGraphState,
    /// Sub-conversations owned by this task, in ascending ID order.
    pub conversations: Vec<ConversationId>,
    /// Derived runtime blocked reason, if currently unable to reserve.
    pub blocked: Option<TaskBlockedReason>,
}

/// Read-only live task graph projection across the entire Session.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskGraph {
    /// Every live task keyed by its decimal string ID.
    pub tasks: BTreeMap<String, TaskGraphNode>,
}
