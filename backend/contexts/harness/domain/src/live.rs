use pcode_delta::{JsonObject, JsonValue};
use pcode_durable_core::{EntryId, SubmissionId, TaskId};
pub use pcode_harness_public::UsageState;
use pcode_harness_public::{CompactionReason, RunFailureReason};
use pcode_model::{
    AssistantContentBlock, AssistantMessage, AssistantStopReason, ModelStreamEvent, ModelUsage,
    ThinkingBlock,
};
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
}

impl LiveGenerationMessage {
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
        match event {
            ModelStreamEvent::TextDelta { delta } => {
                if let Some(AssistantContentBlock::Text(block)) = self.blocks.last_mut() {
                    block.text.push_str(delta);
                } else {
                    self.blocks.push(AssistantContentBlock::text(delta.clone()));
                }
            }
            ModelStreamEvent::ThinkingDelta { delta } => {
                if let Some(AssistantContentBlock::Thinking(block)) = self.blocks.last_mut() {
                    block.thinking.push_str(delta);
                } else {
                    self.blocks
                        .push(AssistantContentBlock::thinking(delta.clone()));
                }
            }
            ModelStreamEvent::ThinkingSignature { signature } => {
                if let Some(AssistantContentBlock::Thinking(block)) = self
                    .blocks
                    .iter_mut()
                    .rev()
                    .find(|block| matches!(block, AssistantContentBlock::Thinking(_)))
                {
                    block.thinking_signature = Some(signature.clone());
                } else {
                    self.blocks
                        .push(AssistantContentBlock::Thinking(ThinkingBlock {
                            thinking: String::new(),
                            thinking_signature: Some(signature.clone()),
                            redacted: false,
                        }));
                }
            }
            ModelStreamEvent::ToolCallStart { id, name } => {
                self.blocks.push(AssistantContentBlock::tool_call(
                    id.clone(),
                    name.clone(),
                    JsonObject::new(),
                ));
            }
            ModelStreamEvent::ToolCallDelta {
                id,
                arguments_delta,
            } => {
                let entry = self.pending_tool_args.entry(id.clone()).or_default();
                entry.push_str(arguments_delta);
                if let Ok(parsed) = serde_json::from_str::<JsonObject>(entry)
                    && let Some(AssistantContentBlock::ToolCall(call)) =
                        self.blocks.iter_mut().rev().find(|block| {
                            matches!(
                                block,
                                AssistantContentBlock::ToolCall(call) if call.id == *id
                            )
                        })
                {
                    call.arguments = parsed;
                }
            }
            _ => {}
        }
    }

    #[must_use]
    pub fn into_aborted_assistant(mut self, error_message: Option<String>) -> AssistantMessage {
        for block in &mut self.blocks {
            if let AssistantContentBlock::ToolCall(call) = block
                && let Some(raw_args) = self.pending_tool_args.remove(&call.id)
                && !raw_args.trim().is_empty()
                && call.arguments.is_empty()
            {
                match serde_json::from_str::<JsonObject>(&raw_args) {
                    Ok(parsed) => call.arguments = parsed,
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
