use pcode_delta::{JsonObject, JsonValue};
use pcode_harness_session::{
    ConversationId, ConversationRecord, EntryDraft, EntryId, JoinPolicy, SignalKey, SubmissionId,
    SubmissionStatus, TaskBlockedReason, TaskId,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::num::NonZeroU32;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum QueueMode {
    #[default]
    OneAtATime,
    All,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ToolExecutionMode {
    #[default]
    Parallel,
    Sequential,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum WhenBusy {
    #[default]
    Steer,
    FollowUp,
    Reject,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum WhenIdle {
    #[default]
    Start,
    Reject,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum OnAbortPolicy {
    #[default]
    Withdraw,
    Keep,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum AfterFailedRunPolicy {
    #[default]
    Keep,
    Continue,
    Withdraw,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunFailureReason {
    ModelError,
    NoModel,
    Aborted,
    Reset,
    Faulted,
    Orphaned,
    Interrupted,
    RestartLimit,
    NothingToAnswer,
    TurnLimit,
}

impl RunFailureReason {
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RetrySettings {
    pub max_retries: u32,
    pub base_delay_ms: u64,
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
    #[must_use]
    pub fn delay_ms(&self, attempt: u32) -> u64 {
        let shift = attempt.min(16);
        let factor = 1u64.checked_shl(shift).unwrap_or(u64::MAX);
        self.base_delay_ms
            .saturating_mul(factor)
            .min(self.max_delay_ms)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompactionSettings {
    pub keep_recent_tokens: usize,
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubmissionNotify {
    pub task_id: TaskId,
    pub key: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SubmitDraft {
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
    Write {
        draft: EntryDraft,
        request_id: Option<String>,
        notify: Option<SubmissionNotify>,
    },
    Continue {
        request_id: Option<String>,
        notify: Option<SubmissionNotify>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubmitOutcome {
    pub submission_id: SubmissionId,
    pub status: SubmissionStatus,
    pub deduplicated: bool,
    pub entry_id: Option<EntryId>,
    pub run_task_id: Option<TaskId>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "camelCase")]
pub enum InboxItem {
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
    Write {
        id: SubmissionId,
        entry: JsonObject,
    },
}

impl InboxItem {
    #[must_use]
    pub const fn submission_id(&self) -> SubmissionId {
        match self {
            Self::Steer { id, .. } | Self::FollowUp { id, .. } | Self::Write { id, .. } => *id,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WithdrawnInput {
    pub conversation_id: ConversationId,
    pub item: InboxItem,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConversationAbortResult {
    pub withdrawn: Vec<WithdrawnInput>,
    pub aborted_tasks: Vec<TaskId>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentState {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub extensions: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tools: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instructions: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_turns: Option<NonZeroU32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thinking_level: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_tools: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub added_tools: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compaction: Option<CompactionSettings>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HarnessSettings {
    pub steering_mode: QueueMode,
    pub follow_up_mode: QueueMode,
    pub tool_execution_mode: ToolExecutionMode,
    pub after_failed_run: AfterFailedRunPolicy,
    pub default_model: String,
    pub default_max_turns: NonZeroU32,
    pub retry: RetrySettings,
    pub compaction: CompactionSettings,
    pub stream_persist_within_ms: u64,
    pub restart_limit: Option<u32>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub model_compaction_overrides: BTreeMap<String, CompactionSettings>,
    #[serde(default)]
    pub read_only: bool,
    #[serde(default = "default_retention_ms")]
    pub document_retention_ms: u64,
}

const fn default_retention_ms() -> u64 {
    600_000
}

impl HarnessSettings {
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
            default_max_turns: NonZeroU32::MIN.saturating_add(15),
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum CompactionReason {
    Manual,
    Threshold,
    Overflow,
}

impl CompactionReason {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Manual => "manual",
            Self::Threshold => "threshold",
            Self::Overflow => "overflow",
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompactionResult {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entry_id: Option<EntryId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub submission_id: Option<SubmissionId>,
    #[serde(default)]
    pub skipped: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConversationWindow {
    pub from: Option<EntryId>,
    pub min: usize,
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConversationView {
    pub conversation: ConversationRecord,
    pub entries: Vec<pcode_harness_session::EntryRecord>,
    pub before: Option<EntryId>,
    pub docs: BTreeMap<String, JsonObject>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "camelCase")]
pub enum TaskGraphState {
    Pending {
        phase: String,
    },
    Running {
        phase: String,
    },
    Waiting {
        phase: String,
        on: Vec<TaskId>,
        policy: JoinPolicy,
    },
    Sleeping {
        phase: String,
        until: Option<u64>,
        signals: Vec<SignalKey>,
    },
    Completing {
        outcome_status: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskGraphNode {
    pub id: TaskId,
    pub kind: String,
    pub conversation_id: ConversationId,
    pub owner: Option<TaskId>,
    pub background: bool,
    pub abort_requested: bool,
    pub state: TaskGraphState,
    pub conversations: Vec<ConversationId>,
    pub blocked: Option<TaskBlockedReason>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskGraph {
    pub tasks: BTreeMap<String, TaskGraphNode>,
}
