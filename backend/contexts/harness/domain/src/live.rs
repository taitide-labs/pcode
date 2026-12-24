use pcode_delta::{JsonObject, JsonValue, StreamingJsonParser};
use pcode_durable_core::{EntryId, SubmissionId, TaskId};
pub use pcode_harness_public::UsageState;
use pcode_harness_public::{CompactionReason, RunFailureReason};
use pcode_model::{
    AssistantContentBlock, AssistantMessage, AssistantStopReason, ModelStreamEvent, ModelUsage,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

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

#[derive(Debug, Clone)]
pub(crate) struct ActiveToolStream {
    pub(crate) block_idx: usize,
    pub(crate) id: String,
    pub(crate) parser: StreamingJsonParser,
    pub(crate) root_checked: bool,
    pub(crate) parser_abandoned: bool,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct StreamAccumulator {
    pub(crate) index_to_block: BTreeMap<usize, usize>,
    pub(crate) ended_indices: BTreeSet<usize>,
    pub(crate) active_tools: BTreeMap<usize, ActiveToolStream>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LiveGenerationMessage {
    #[serde(default)]
    pub api: String,
    #[serde(default)]
    pub provider: String,
    #[serde(default)]
    pub model: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub blocks: Vec<AssistantContentBlock>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thinking_level: Option<String>,
    #[serde(default)]
    pub usage: ModelUsage,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub pending_tool_args: BTreeMap<String, String>,
    #[serde(skip)]
    pub(crate) stream: StreamAccumulator,
}

impl PartialEq for LiveGenerationMessage {
    fn eq(&self, other: &Self) -> bool {
        self.api == other.api
            && self.provider == other.provider
            && self.model == other.model
            && self.blocks == other.blocks
            && self.thinking_level == other.thinking_level
            && self.usage == other.usage
            && self.pending_tool_args == other.pending_tool_args
    }
}

impl Eq for LiveGenerationMessage {}

impl LiveGenerationMessage {
    #[must_use]
    pub fn new(
        api: impl Into<String>,
        provider: impl Into<String>,
        model: impl Into<String>,
        thinking_level: Option<String>,
    ) -> Self {
        Self {
            api: api.into(),
            provider: provider.into(),
            model: model.into(),
            blocks: Vec::new(),
            thinking_level,
            usage: ModelUsage::default(),
            pending_tool_args: BTreeMap::new(),
            stream: StreamAccumulator::default(),
        }
    }

    #[must_use]
    pub fn text_content(&self) -> String {
        let mut out = String::new();
        for block in &self.blocks {
            if let Some(text) = block.as_text() {
                out.push_str(text);
            }
        }
        out
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.blocks.is_empty()
    }

    pub fn apply_stream_event(&mut self, event: &ModelStreamEvent) {
        let _ops = crate::typed_delta::apply_stream_event_to_message(self, event);
    }

    #[must_use]
    pub fn into_aborted_assistant(mut self, error_message: Option<String>) -> AssistantMessage {
        for block in &mut self.blocks {
            if let AssistantContentBlock::ToolCall(call) = block
                && let Some(raw_args) = self.pending_tool_args.remove(&call.id)
                && !raw_args.trim().is_empty()
            {
                match serde_json::from_str::<JsonObject>(&raw_args) {
                    Ok(parsed) => {
                        call.arguments = parsed;
                        call.arguments_error = None;
                    }
                    Err(err) => {
                        call.arguments_error = Some(format!("incomplete tool arguments: {err}"));
                    }
                }
            }
        }
        AssistantMessage {
            api: self.api,
            provider: self.provider,
            model: self.model,
            content: self.blocks,
            usage: self.usage,
            stop_reason: AssistantStopReason::Aborted,
            thinking_level: self.thinking_level,
            deferred: None,
            error_message,
            duration_ms: None,
        }
    }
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
    pub details: Option<JsonValue>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result_entry_id: Option<EntryId>,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub dropped_bytes: usize,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub dropped_lines: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub diagnostics: Vec<JsonValue>,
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
