//! Typed state models for `pcode.live`, `pcode.provider`, and `pcode.usage` built-in documents.

use pcode_harness_public::{CompactionReason, RunFailureReason};
use pcode_session::{EntryId, SubmissionId, TaskId};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Active run control record inside `pcode.live.run`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RunState {
    /// Current `pcode.generation` task responsible for settling `inputs`.
    pub task_id: TaskId,
    /// Placed user submissions that will settle when this run ends.
    #[serde(default)]
    pub inputs: Vec<SubmissionId>,
    /// Tool rounds completed so far in this run (bounded by `max_turns`).
    #[serde(default)]
    pub turns: u32,
    /// First entry placed for this run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_entry: Option<EntryId>,
    /// Answer entry awaiting `onYield` review tasks before settling `inputs`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub yield_answer: Option<EntryId>,
    /// True once inputs are settled and the run is only draining `afterRun` tasks.
    #[serde(default)]
    pub after_run: bool,
}

/// Live streaming assistant message draft persisted via deferred commits.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LiveGenerationMessage {
    /// Model reference currently streaming.
    pub model: String,
    /// Accumulated streaming text content so far.
    #[serde(default)]
    pub content: String,
}

/// Execution status of one tool slot in `pcode.live.tools`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ToolSlotStatus {
    /// Waiting to start.
    #[default]
    Pending,
    /// Executing off the commit line.
    Running,
    /// Parked in `Sleeping` (gate or tool sleep).
    Sleeping,
    /// Parked in `Waiting` on child tasks.
    Waiting,
    /// Finished and committed its `pcode.tool-result` (or faulted/orphaned).
    Done,
}

/// Presentation slot for one tool call in the current round.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolSlot {
    /// Backing `pcode.tool` task ID (`None` if not yet spawned in a sequential round).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<TaskId>,
    /// Model call ID.
    pub call_id: String,
    /// Invoked tool name.
    pub tool_name: String,
    /// Current slot status.
    #[serde(default)]
    pub status: ToolSlotStatus,
    /// True when the model called a tool name not offered in the turn's request.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub unoffered: bool,
    /// Retained streaming output text (cleared while parked).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub output: String,
    /// Committed `pcode.tool-result` entry ID once finished.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result_entry_id: Option<EntryId>,
    /// Bytes truncated from tool output when exceeding output size limit.
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub dropped_bytes: usize,
    /// Lines truncated from tool output when exceeding output line limit.
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub dropped_lines: usize,
    /// Total duration in ms from `task.started_at` to tool result settlement.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
    /// Structured diagnostics emitted alongside tool execution.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub diagnostics: Vec<pcode_delta::JsonValue>,
}

const fn is_zero_usize(v: &usize) -> bool {
    *v == 0
}

/// Durable retry window recorded on a live compaction status.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompactionRetry {
    /// Timestamp when backoff started (epoch ms).
    pub from: u64,
    /// Timestamp when next attempt is due (epoch ms).
    pub at: u64,
    /// Transient error text from the previous attempt.
    pub error: String,
}

/// Live presentation of one active `pcode.compaction` task.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompactionStatus {
    /// Backing `pcode.compaction` task ID.
    pub task_id: TaskId,
    /// What triggered this compaction.
    pub trigger: CompactionReason,
    /// True when a `pcode.generation` task owns and waits on this compaction.
    pub blocking: bool,
    /// Current attempt counter (starts at 1).
    pub attempt: u32,
    /// Optional backoff window before the next attempt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry: Option<CompactionRetry>,
}

/// Summary of the most recent failed run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RunFailure {
    /// Task that ended the failed run.
    pub task_id: TaskId,
    /// Placed inputs settled as `unanswered`.
    #[serde(default)]
    pub inputs: Vec<SubmissionId>,
    /// Closed canonical failure reason.
    pub reason: RunFailureReason,
    /// Optional human-readable diagnostic detail.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    /// First entry of the failed run (carried forward on `Continue`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_entry: Option<EntryId>,
}

/// Summary of the most recent failed compaction.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompactionFailure {
    /// Failed compaction task ID.
    pub task_id: TaskId,
    /// What triggered the failed compaction.
    pub trigger: CompactionReason,
    /// Failure or orphan message.
    pub error: String,
}

/// Strongly-typed `pcode.live` document state.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LiveState {
    /// Active run control record (`None` when idle).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run: Option<RunState>,
    /// Streaming assistant message draft (`None` when not actively generating).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generation_message: Option<LiveGenerationMessage>,
    /// Active tool round slots.
    #[serde(default)]
    pub tools: Vec<ToolSlot>,
    /// Active nested tool slots spawned via `execute_tool`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub nested_tools: Vec<ToolSlot>,
    /// Live compaction tasks currently in flight.
    #[serde(default)]
    pub compactions: Vec<CompactionStatus>,
    /// Most recent run failure.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_failure: Option<RunFailure>,
    /// Most recent compaction failure.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compaction_failure: Option<CompactionFailure>,
}

impl LiveState {
    /// Inserts or updates a live compaction entry by `status.task_id`.
    pub fn upsert_compaction(&mut self, status: CompactionStatus) {
        if let Some(existing) = self
            .compactions
            .iter_mut()
            .find(|c| c.task_id == status.task_id)
        {
            *existing = status;
        } else {
            self.compactions.push(status);
        }
    }

    /// Removes and returns a live compaction status by `task_id`.
    pub fn remove_compaction(&mut self, task_id: TaskId) -> Option<CompactionStatus> {
        let pos = self.compactions.iter().position(|c| c.task_id == task_id)?;
        Some(self.compactions.remove(pos))
    }
}

/// Strongly-typed `pcode.provider` document state.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderState {
    /// Stable provider correlation/session ID reused across model turns.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
}

/// Cumulative token counters for one model.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UsageCounters {
    /// Cumulative input/prompt tokens.
    pub input_tokens: u64,
    /// Cumulative output/completion tokens.
    pub output_tokens: u64,
    /// Cumulative completed requests.
    pub calls: u64,
}

impl UsageCounters {
    /// Adds `other` counters into `self` with saturating arithmetic.
    pub const fn add_assign(&mut self, other: Self) {
        self.input_tokens = self.input_tokens.saturating_add(other.input_tokens);
        self.output_tokens = self.output_tokens.saturating_add(other.output_tokens);
        self.calls = self.calls.saturating_add(other.calls);
    }
}

/// Strongly-typed `pcode.usage` durable spend ledger.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UsageState {
    /// Spend totals keyed by model reference string.
    #[serde(default)]
    pub models: BTreeMap<String, UsageCounters>,
}
