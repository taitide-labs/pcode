use pcode_durable_core::{EntryId, SubmissionId, TaskId};
use pcode_harness_public::{CompactionReason, RunFailureReason};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "stage", rename_all = "camelCase")]
pub enum RunStage {
    #[default]
    Active,
    Yielding {
        answer: EntryId,
    },
    AfterRun,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RunState {
    pub task_id: TaskId,
    #[serde(default)]
    pub inputs: Vec<SubmissionId>,
    #[serde(default)]
    pub turns: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_entry: Option<EntryId>,
    #[serde(default)]
    pub stage: RunStage,
}

impl RunState {
    #[must_use]
    pub const fn new_active(
        task_id: TaskId,
        inputs: Vec<SubmissionId>,
        first_entry: Option<EntryId>,
    ) -> Self {
        Self {
            task_id,
            inputs,
            turns: 0,
            first_entry,
            stage: RunStage::Active,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LiveGenerationMessage {
    pub model: String,
    #[serde(default)]
    pub content: String,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ToolSlotStatus {
    #[default]
    Pending,
    Running,
    Sleeping,
    Waiting,
    Done,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolSlot {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<TaskId>,
    pub call_id: String,
    pub tool_name: String,
    #[serde(default)]
    pub status: ToolSlotStatus,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub unoffered: bool,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub output: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result_entry_id: Option<EntryId>,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub dropped_bytes: usize,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub dropped_lines: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub diagnostics: Vec<pcode_delta::JsonValue>,
}

#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "serde skip_serializing_if requires &T"
)]
const fn is_zero_usize(v: &usize) -> bool {
    *v == 0
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompactionRetry {
    pub from: u64,
    pub at: u64,
    pub error: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompactionStatus {
    pub task_id: TaskId,
    pub trigger: CompactionReason,
    pub blocking: bool,
    pub attempt: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry: Option<CompactionRetry>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RunFailure {
    pub task_id: TaskId,
    #[serde(default)]
    pub inputs: Vec<SubmissionId>,
    pub reason: RunFailureReason,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_entry: Option<EntryId>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompactionFailure {
    pub task_id: TaskId,
    pub trigger: CompactionReason,
    pub error: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LiveState {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run: Option<RunState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generation_message: Option<LiveGenerationMessage>,
    #[serde(default)]
    pub tools: Vec<ToolSlot>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub nested_tools: Vec<ToolSlot>,
    #[serde(default)]
    pub compactions: Vec<CompactionStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_failure: Option<RunFailure>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compaction_failure: Option<CompactionFailure>,
}

impl LiveState {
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

    pub fn remove_compaction(&mut self, task_id: TaskId) -> Option<CompactionStatus> {
        let pos = self.compactions.iter().position(|c| c.task_id == task_id)?;
        Some(self.compactions.remove(pos))
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderState {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UsageCounters {
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub calls: u64,
}

impl std::ops::AddAssign for UsageCounters {
    fn add_assign(&mut self, other: Self) {
        self.input_tokens = self.input_tokens.saturating_add(other.input_tokens);
        self.output_tokens = self.output_tokens.saturating_add(other.output_tokens);
        self.calls = self.calls.saturating_add(other.calls);
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UsageState {
    #[serde(default)]
    pub models: BTreeMap<String, UsageCounters>,
}
