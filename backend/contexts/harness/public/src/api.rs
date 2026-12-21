//! Synchronous command/query DTOs published by the Harness bounded context (`spec.md §2.2, §6, §9`).

use pcode_delta::{JsonObject, JsonValue};
use pcode_session::{
    ConversationId, ConversationRecord, EntryDraft, EntryId, JoinPolicy, SignalKey, SubmissionId,
    SubmissionStatus, TaskBlockedReason, TaskId,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Deterministic queue drain mode for steer and follow-up items (`spec.md §6`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum QueueMode {
    /// Select only the oldest queued item of that mode per boundary.
    #[default]
    OneAtATime,
    /// Select every queued item of that mode in ID order per boundary.
    All,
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
    /// Keep the queued input in `pi.inbox` during conversation abort (`spec.md §6`).
    Keep,
}

/// Policy controlling queued inputs when a run fails (`spec.md §6`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum AfterFailedRunPolicy {
    /// Leave queued inputs in `pi.inbox`.
    #[default]
    Keep,
    /// Immediately run a final boundary to start the next queued input.
    Continue,
    /// Settle queued inputs as `unanswered` (`run_failed`), preserving queued writes.
    Withdraw,
}

/// Optional notification target delivered `pi.submission-settled` when a submission settles.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubmissionNotify {
    /// Live task receiving `pi.submission-settled`.
    pub task_id: TaskId,
    /// Single-use signal key under `pi.submission-settled`.
    pub key: String,
}

/// Submission request admitted into a conversation (`spec.md §6`).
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

/// Ordered item queued inside `pi.inbox` (`spec.md §6`).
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

/// One queued input withdrawn during `Conversation::abort` (`spec.md §6`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WithdrawnInput {
    /// Conversation from which the input was withdrawn.
    pub conversation_id: ConversationId,
    /// Original queued item.
    pub item: InboxItem,
}

/// Result returned by `Conversation::abort` (`spec.md §5.4, §6`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConversationAbortResult {
    /// Queued inputs withdrawn atomically in the abort commit (excluding `on_abort: Keep`).
    pub withdrawn: Vec<WithdrawnInput>,
    /// Live tasks marked or orphaned by the abort.
    pub aborted_tasks: Vec<TaskId>,
}

/// Conversation-level agent configuration persisted in `pi.agent` (`spec.md §2.2, §7.1`).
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
}

/// Runtime Harness settings controlling queue drainage, retries, and compaction defaults.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HarnessSettings {
    /// Steering item selection mode at boundaries.
    pub steering_mode: QueueMode,
    /// Follow-up item selection mode at final boundaries.
    pub follow_up_mode: QueueMode,
    /// Handling of queued inputs after a failed run.
    pub after_failed_run: AfterFailedRunPolicy,
    /// Default model when `pi.agent.model` is unset.
    pub default_model: String,
    /// Default max turns per run when `pi.agent.max_turns` is unset.
    pub default_max_turns: u32,
    /// Token budget kept verbatim during compaction range selection.
    pub compaction_keep_recent_tokens: usize,
    /// Consecutive host-crash restart limit.
    pub restart_limit: Option<u32>,
}

impl Default for HarnessSettings {
    fn default() -> Self {
        Self {
            steering_mode: QueueMode::OneAtATime,
            follow_up_mode: QueueMode::OneAtATime,
            after_failed_run: AfterFailedRunPolicy::Keep,
            default_model: "default/model".to_owned(),
            default_max_turns: 16,
            compaction_keep_recent_tokens: 20_000,
            restart_limit: Some(5),
        }
    }
}

/// Reason a compaction task was triggered (`spec.md §8.7`).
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

/// Result receipt of a `pi.compaction` task (`spec.md §8.7`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompactionResult {
    /// Entry ID when appended directly by a blocking compaction.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entry_id: Option<EntryId>,
    /// Submission ID when placed as a passive write submission.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub submission_id: Option<SubmissionId>,
}

/// Sliding window parameters for [`ConversationView`] (`spec.md §9.3`).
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

/// Zero-replay CQRS read view of one conversation (`spec.md §9.3`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConversationView {
    /// Conversation metadata record.
    pub conversation: ConversationRecord,
    /// Windowed visible transcript entries in ascending ID order.
    pub entries: Vec<pcode_session::EntryRecord>,
    /// Entry ID immediately preceding `entries`, if older history exists.
    pub before: Option<EntryId>,
    /// Mounted built-in documents (`pi.agent`, `pi.live`, `pi.inbox`, `pi.provider`, `pi.usage`).
    pub docs: BTreeMap<String, JsonObject>,
}

/// Live task state summary projected into [`TaskGraph`] (`spec.md §9.4`).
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

/// One live task node in [`TaskGraph`] (`spec.md §9.4`).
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

/// Read-only live task graph projection across the entire Session (`spec.md §9.4`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskGraph {
    /// Every live task keyed by its decimal string ID.
    pub tasks: BTreeMap<String, TaskGraphNode>,
}
