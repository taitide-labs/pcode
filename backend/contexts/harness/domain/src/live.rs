//! Durable `pi.live` run-control/progress state and `pi.usage` spend ledger models (`spec.md §8.2, §8.6`).

use pcode_delta::JsonValue;
use pcode_session::{EntryId, SubmissionId, TaskId};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Active run control block stored inside `pi.live.run` (`spec.md §6, §8.2`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RunState {
    /// Generation task currently responsible for settling `inputs`.
    pub task_id: TaskId,
    /// Placed input/continue submission IDs owned by this run.
    pub inputs: Vec<SubmissionId>,
    /// Number of tool-calling turns executed so far in this run.
    pub turns: u32,
    /// First entry ID created for this run, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_entry: Option<EntryId>,
    /// Set while the run answered and waits for `onYield` tasks (`suspendable/spec.md §6`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub yield_answer: Option<EntryId>,
    /// Set while the run answered and waits for `afterRun` tasks (`spec.md §6`).
    #[serde(default)]
    pub after_run: bool,
}

/// Live lifecycle status of one tool call slot inside `pi.live.tools` (`suspendable/spec.md §7`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ToolSlotStatus {
    /// Created and awaiting reservation.
    Pending,
    /// Currently executing.
    Running,
    /// Parked sleeping at a gate or in `execute()`.
    Sleeping,
    /// Parked waiting on child tasks.
    Waiting,
    /// Settled.
    Done,
}

/// Presentation slot for one tool call in the current round (`spec.md §8.2`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolSlot {
    /// Backing `pi.tool` task ID.
    pub task_id: TaskId,
    /// Model-assigned call ID.
    pub call_id: String,
    /// Tool name.
    pub tool_name: String,
    /// Current slot lifecycle status.
    pub status: ToolSlotStatus,
    /// Streamed partial output text (cleared while parked).
    #[serde(default)]
    pub output: String,
    /// Optional result entry ID once settled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result_entry_id: Option<EntryId>,
}

/// Recorded run failure metadata shown until the next run starts (`spec.md §8.2`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RunFailure {
    /// Machine-readable reason (`model_error`, `interrupted`, `restart_limit`, `turn_limit`, etc.).
    pub reason: String,
    /// Optional diagnostic detail text.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

/// Recorded compaction failure metadata (`spec.md §8.7`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompactionFailure {
    /// Failure reason.
    pub reason: String,
    /// Diagnostic detail.
    pub detail: String,
}

/// Full persisted shape of `pi.live` (`spec.md §8.2`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LiveState {
    /// Present iff the conversation is busy.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run: Option<RunState>,
    /// Streamed partial assistant message during an active model request.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generation_message: Option<JsonValue>,
    /// Tool call slots for the current tool round.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tools: Vec<ToolSlot>,
    /// Active compaction task IDs.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub compactions: Vec<TaskId>,
    /// Last run failure, cleared when a subsequent run starts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_failure: Option<RunFailure>,
    /// Last compaction failure.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compaction_failure: Option<CompactionFailure>,
}

/// Aggregated token counters for one model or tool (`spec.md §8.6`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UsageCounters {
    /// Prompt / input tokens.
    pub input_tokens: u64,
    /// Completion / output tokens.
    pub output_tokens: u64,
    /// Number of billed calls.
    pub calls: u64,
}

impl UsageCounters {
    /// Adds `other` counters saturating on overflow.
    pub const fn add_assign(&mut self, other: Self) {
        self.input_tokens = self.input_tokens.saturating_add(other.input_tokens);
        self.output_tokens = self.output_tokens.saturating_add(other.output_tokens);
        self.calls = self.calls.saturating_add(other.calls);
    }
}

/// Per-conversation spend ledger stored in `pi.usage` (`spec.md §8.6`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UsageState {
    /// Model spend keyed by `provider/model`.
    #[serde(default)]
    pub models: BTreeMap<String, UsageCounters>,
    /// Tool spend keyed by tool name.
    #[serde(default)]
    pub tools: BTreeMap<String, UsageCounters>,
}
