use pcode_delta::{JsonObject, JsonValue};
use pcode_durable_core::{EntryId, SessionError, TaskId, WakeReason};
use pcode_extension::{HookPhase, ToolControl};
use pcode_harness_public::CompactionReason;
use pcode_model::ModelRef;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum PrepareTrigger {
    #[default]
    Fresh,
    PostThresholdCompaction {
        task_id: TaskId,
    },
    PostOverflowCompaction {
        task_id: TaskId,
        overflow_error: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "camelCase")]
pub enum GenerationCheckpoint {
    Prepare {
        #[serde(default)]
        attempt: u32,
        #[serde(default)]
        trigger: PrepareTrigger,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        compacted: Option<TaskId>,
    },
    Request {
        #[serde(default)]
        attempt: u32,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        compacted: Option<TaskId>,
        model: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cutoff: Option<EntryId>,
    },
    Retry {
        attempt: u32,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        compacted: Option<TaskId>,
        until: u64,
        error: String,
    },
    Poll {
        attempt: u32,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        compacted: Option<TaskId>,
        model: String,
        handle: String,
        until: u64,
    },
    Tools {
        assistant: EntryId,
        tools: Vec<TaskId>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        pending: Vec<String>,
        #[serde(
            default,
            rename = "offeredTools",
            skip_serializing_if = "Vec::is_empty"
        )]
        offered_tools: Vec<String>,
    },
    AfterTools {
        assistant: EntryId,
        tools: Vec<TaskId>,
        tasks: Vec<TaskId>,
        #[serde(default, rename = "hookTerminate")]
        hook_terminate: bool,
    },
    Yield {
        answer: EntryId,
        tasks: Vec<TaskId>,
    },
    Finish {
        answer: EntryId,
    },
    Drain {
        answer: EntryId,
        tasks: Vec<TaskId>,
    },
}

impl GenerationCheckpoint {
    pub fn to_json(&self) -> Result<JsonValue, SessionError> {
        serde_json::to_value(self).map_err(|err| SessionError::InvalidTaskState {
            detail: format!("failed to encode sys.generation checkpoint: {err}"),
        })
    }

    pub fn from_json(value: &JsonValue) -> Result<Self, SessionError> {
        serde_json::from_value(value.clone()).map_err(|err| SessionError::InvalidTaskState {
            detail: format!("invalid sys.generation checkpoint: {err}"),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GenerationTaskResult {
    pub entry_id: EntryId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolTaskInput {
    pub assistant: EntryId,
    pub call_id: String,
    #[serde(default = "default_true")]
    pub offered: bool,
}

const fn default_true() -> bool {
    true
}

impl ToolTaskInput {
    pub fn from_json(value: &JsonValue) -> Result<Self, SessionError> {
        serde_json::from_value(value.clone()).map_err(|err| SessionError::InvalidTaskState {
            detail: format!("invalid sys.tool input: {err}"),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "camelCase")]
pub enum ToolCheckpoint {
    Call {
        #[serde(default, rename = "resumeHookIdx")]
        resume_hook_idx: usize,
        #[serde(
            default,
            rename = "resumeHookExtension",
            skip_serializing_if = "Option::is_none"
        )]
        resume_hook_extension: Option<String>,
        #[serde(
            default,
            rename = "resumeHookPhase",
            skip_serializing_if = "Option::is_none"
        )]
        resume_hook_phase: Option<HookPhase>,
        #[serde(
            default,
            rename = "resumeRegistryGen",
            skip_serializing_if = "Option::is_none"
        )]
        resume_registry_gen: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        arguments: Option<JsonObject>,
    },
    Execute {
        tool: String,
        arguments: JsonObject,
        #[serde(default, rename = "intentSafe")]
        intent_safe: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        wake: Option<WakeReason>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        checkpoint: Option<JsonValue>,
    },
    Parked {
        tool: String,
        arguments: JsonObject,
        checkpoint: JsonValue,
    },
}

impl ToolCheckpoint {
    pub fn to_json(&self) -> Result<JsonValue, SessionError> {
        serde_json::to_value(self).map_err(|err| SessionError::InvalidTaskState {
            detail: format!("failed to encode sys.tool checkpoint: {err}"),
        })
    }

    pub fn from_json(value: &JsonValue) -> Result<Self, SessionError> {
        serde_json::from_value(value.clone()).map_err(|err| SessionError::InvalidTaskState {
            detail: format!("invalid sys.tool checkpoint: {err}"),
        })
    }

    #[must_use]
    pub const fn call_initial() -> Self {
        Self::Call {
            resume_hook_idx: 0,
            resume_hook_extension: None,
            resume_hook_phase: None,
            resume_registry_gen: None,
            arguments: None,
        }
    }

    #[must_use]
    pub const fn is_gate_parked(&self) -> bool {
        matches!(self, Self::Call { .. })
    }

    #[must_use]
    pub const fn is_exempt_from_abandon(&self) -> bool {
        matches!(self, Self::Call { .. } | Self::Parked { .. })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolTaskResult {
    pub entry_id: EntryId,
    #[serde(default)]
    pub control: ToolControl,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompactionTaskInput {
    pub reason: CompactionReason,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instructions: Option<String>,
}

impl CompactionTaskInput {
    pub fn from_json(value: &JsonValue) -> Result<Self, SessionError> {
        serde_json::from_value(value.clone()).map_err(|err| SessionError::InvalidTaskState {
            detail: format!("invalid sys.compaction input: {err}"),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "camelCase")]
pub enum CompactionCheckpoint {
    Select,
    Summarize {
        tail: EntryId,
        #[serde(rename = "firstKept")]
        first_kept: EntryId,
        #[serde(default)]
        attempt: u32,
        #[serde(default)]
        model: ModelRef,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        thinking_level: Option<String>,
    },
    Retry {
        tail: EntryId,
        #[serde(rename = "firstKept")]
        first_kept: EntryId,
        attempt: u32,
        until: u64,
        error: String,
        #[serde(default)]
        model: ModelRef,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        thinking_level: Option<String>,
    },
}

impl CompactionCheckpoint {
    pub fn to_json(&self) -> Result<JsonValue, SessionError> {
        serde_json::to_value(self).map_err(|err| SessionError::InvalidTaskState {
            detail: format!("failed to encode sys.compaction checkpoint: {err}"),
        })
    }

    pub fn from_json(value: &JsonValue) -> Result<Self, SessionError> {
        serde_json::from_value(value.clone()).map_err(|err| SessionError::InvalidTaskState {
            detail: format!("invalid sys.compaction checkpoint: {err}"),
        })
    }
}
