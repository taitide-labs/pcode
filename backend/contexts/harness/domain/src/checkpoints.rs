//! Strongly-typed durable task inputs, phase checkpoints, and terminal results for the three
//! built-in Harness tasks (`pcode.generation`, `pcode.tool`, `pcode.compaction`).

use pcode_delta::{JsonObject, JsonValue};
use pcode_extension::ToolControl;
use pcode_harness_public::CompactionReason;
use pcode_session::{EntryId, SessionError, TaskId};
use serde::{Deserialize, Serialize};

/// Strongly-typed phase checkpoint for `pcode.generation` v3.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "camelCase")]
pub enum GenerationCheckpoint {
    /// Compute system prompt diff, optionally trigger blocking threshold compaction, and capture request cutoff.
    Prepare {
        #[serde(default)]
        attempt: u32,
        /// Blocking compaction task already completed for this generation (prevents repeated compaction loops).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        compacted: Option<TaskId>,
        /// Overflow error message that triggered `compacted`, checked once on resume.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        overflow: Option<String>,
        /// True when threshold policy triggered `compacted`, checked once on resume.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        threshold: bool,
    },
    /// Send the model request on the immutable context up to `cutoff`.
    Request {
        #[serde(default)]
        attempt: u32,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        compacted: Option<TaskId>,
        model: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cutoff: Option<EntryId>,
    },
    /// Backoff sleep after a retryable model failure before returning to `Prepare`.
    Retry {
        attempt: u32,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        compacted: Option<TaskId>,
        until: u64,
        error: String,
    },
    /// Durable polling sleep for a deferred provider response handle.
    Poll {
        attempt: u32,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        compacted: Option<TaskId>,
        model: String,
        handle: String,
        until: u64,
    },
    /// Waiting on spawned `pcode.tool` child tasks (and remaining sequential call IDs in `pending`).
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
    /// Waiting on child tasks spawned by `afterTools` hooks before deciding round termination.
    AfterTools {
        assistant: EntryId,
        tools: Vec<TaskId>,
        tasks: Vec<TaskId>,
        #[serde(default, rename = "hookTerminate")]
        hook_terminate: bool,
    },
    /// Answer entry appended; run inputs remain open while `onYield` review tasks run.
    Yield { answer: EntryId, tasks: Vec<TaskId> },
    /// Answer committed and inputs settled; holding `pcode.live.run` while `afterRun` hooks are queried.
    Finish { answer: EntryId },
    /// Waiting on `afterRun` child tasks before running the final inbox boundary and closing the run.
    Drain { answer: EntryId, tasks: Vec<TaskId> },
}

impl GenerationCheckpoint {
    /// Serializes checkpoint to JSON for `Session` persistence.
    pub fn to_json(&self) -> Result<JsonValue, SessionError> {
        serde_json::to_value(self).map_err(|err| SessionError::InvalidTaskState {
            detail: format!("failed to encode pcode.generation checkpoint: {err}"),
        })
    }

    /// Decodes a persisted JSON checkpoint into a typed [`GenerationCheckpoint`].
    pub fn from_json(value: &JsonValue) -> Result<Self, SessionError> {
        serde_json::from_value(value.clone()).map_err(|err| SessionError::InvalidTaskState {
            detail: format!("invalid pcode.generation checkpoint: {err}"),
        })
    }
}

/// Terminal result payload of `pcode.generation`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GenerationTaskResult {
    /// Assistant answer or tool-calling entry ID produced by this generation task.
    pub entry_id: EntryId,
}

/// Durable input payload of `pcode.tool` v5.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolTaskInput {
    /// Assistant entry containing the model tool call.
    pub assistant: EntryId,
    /// Tool call identifier within `assistant`.
    pub call_id: String,
    /// Whether the model turn actually offered this tool name (`false` -> immediate `tool_unavailable`).
    #[serde(default = "default_true")]
    pub offered: bool,
}

const fn default_true() -> bool {
    true
}

impl ToolTaskInput {
    /// Decodes persisted JSON task input into a typed [`ToolTaskInput`].
    pub fn from_json(value: &JsonValue) -> Result<Self, SessionError> {
        serde_json::from_value(value.clone()).map_err(|err| SessionError::InvalidTaskState {
            detail: format!("invalid pcode.tool input: {err}"),
        })
    }
}

/// Strongly-typed three-phase checkpoint for `pcode.tool` v5.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "camelCase")]
pub enum ToolCheckpoint {
    /// Initial / gate-re-entry phase evaluating `beforeTool` hooks before committing execution intent.
    Call,
    /// Execution intent committed durably prior to running `ToolHandler::execute`.
    Execute {
        tool: String,
        arguments: JsonObject,
        #[serde(default, rename = "intentSafe")]
        intent_safe: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        wake: Option<pcode_session::WakeReason>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        checkpoint: Option<JsonValue>,
    },
    /// Tool durably parked via `Sleep` or `Wait` and awaiting wake re-entry.
    Parked {
        tool: String,
        arguments: JsonObject,
        checkpoint: JsonValue,
    },
}

impl ToolCheckpoint {
    /// Serializes checkpoint to JSON for `Session` persistence.
    pub fn to_json(&self) -> Result<JsonValue, SessionError> {
        serde_json::to_value(self).map_err(|err| SessionError::InvalidTaskState {
            detail: format!("failed to encode pcode.tool checkpoint: {err}"),
        })
    }

    /// Decodes a persisted JSON checkpoint into a typed [`ToolCheckpoint`].
    pub fn from_json(value: &JsonValue) -> Result<Self, SessionError> {
        serde_json::from_value(value.clone()).map_err(|err| SessionError::InvalidTaskState {
            detail: format!("invalid pcode.tool checkpoint: {err}"),
        })
    }
}

/// Terminal result payload of `pcode.tool`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolTaskResult {
    /// Committed `pcode.tool-result` entry ID.
    pub entry_id: EntryId,
    /// Post-execution control directives consumed by `pcode.generation`.
    #[serde(default)]
    pub control: ToolControl,
}

/// Durable input payload of `pcode.compaction` v1.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompactionTaskInput {
    /// Why this compaction was triggered.
    pub reason: CompactionReason,
    /// Optional caller/user summarization instructions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instructions: Option<String>,
}

impl CompactionTaskInput {
    /// Decodes persisted JSON task input into a typed [`CompactionTaskInput`].
    pub fn from_json(value: &JsonValue) -> Result<Self, SessionError> {
        serde_json::from_value(value.clone()).map_err(|err| SessionError::InvalidTaskState {
            detail: format!("invalid pcode.compaction input: {err}"),
        })
    }
}

/// Strongly-typed O(1) three-phase checkpoint for `pcode.compaction` v1.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "camelCase")]
pub enum CompactionCheckpoint {
    /// Select cut point and invoke `beforeCompact` hooks.
    Select,
    /// Summarize the immutable context range up to `tail` before `first_kept`.
    Summarize {
        tail: EntryId,
        #[serde(rename = "firstKept")]
        first_kept: EntryId,
        #[serde(default)]
        attempt: u32,
    },
    /// Backoff sleep after a retryable summarization failure before retrying `Summarize`.
    Retry {
        tail: EntryId,
        #[serde(rename = "firstKept")]
        first_kept: EntryId,
        attempt: u32,
        until: u64,
        error: String,
    },
}

impl CompactionCheckpoint {
    /// Serializes checkpoint to JSON for `Session` persistence.
    pub fn to_json(&self) -> Result<JsonValue, SessionError> {
        serde_json::to_value(self).map_err(|err| SessionError::InvalidTaskState {
            detail: format!("failed to encode pcode.compaction checkpoint: {err}"),
        })
    }

    /// Decodes a persisted JSON checkpoint into a typed [`CompactionCheckpoint`].
    pub fn from_json(value: &JsonValue) -> Result<Self, SessionError> {
        serde_json::from_value(value.clone()).map_err(|err| SessionError::InvalidTaskState {
            detail: format!("invalid pcode.compaction checkpoint: {err}"),
        })
    }
}
