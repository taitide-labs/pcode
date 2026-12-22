//! Strongly-typed model transcript message ADT eliminating ad-hoc JSON construction/parsing.

use pcode_delta::{JsonObject, JsonValue};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Model stop reason recorded on assistant messages.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum AssistantStopReason {
    /// Assistant completed a text turn.
    #[default]
    Stop,
    /// Assistant requested one or more tool calls.
    ToolUse,
    /// Output stopped at token limit.
    Length,
    /// Partial streaming turn aborted before completion.
    Aborted,
    /// Provider reported a terminal turn error.
    Error,
}

/// One tool call issued by an assistant turn.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelToolCall {
    /// Call identifier matched by the corresponding `pcode.tool-result`.
    pub id: String,
    /// Invoked tool name.
    pub name: String,
    /// Structured tool arguments object.
    #[serde(default)]
    pub arguments: JsonObject,
}

/// Strongly-typed model message persisted in `EntryDraft.model`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "role", rename_all = "camelCase")]
pub enum ModelMessage {
    /// System prompt diff message.
    System {
        content: String,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        sections: BTreeMap<String, String>,
    },
    /// User input, compaction summary, or handoff reset message.
    User { content: String },
    /// Assistant answer or tool-calling turn.
    Assistant {
        #[serde(default, rename = "stopReason")]
        stop_reason: AssistantStopReason,
        #[serde(default)]
        content: String,
        #[serde(default, rename = "toolCalls", skip_serializing_if = "Vec::is_empty")]
        tool_calls: Vec<ModelToolCall>,
    },
    /// Model-facing tool execution result.
    ToolResult {
        #[serde(rename = "toolCallId")]
        call_id: String,
        #[serde(rename = "toolName")]
        tool_name: String,
        content: String,
        #[serde(default, rename = "isError")]
        is_error: bool,
    },
}

impl ModelMessage {
    /// Serializes this strongly-typed message to its wire JSON representation.
    #[must_use]
    pub fn to_json(&self) -> JsonValue {
        serde_json::to_value(self).unwrap_or(JsonValue::Null)
    }

    /// Attempts to decode a wire JSON message into a typed [`ModelMessage`].
    #[must_use]
    pub fn from_json(value: &JsonValue) -> Option<Self> {
        serde_json::from_value(value.clone()).ok()
    }

    /// Returns true if the message is a user prompt or tool result awaiting a model answer.
    #[must_use]
    pub const fn is_pending_prompt(&self) -> bool {
        matches!(self, Self::User { .. } | Self::ToolResult { .. })
    }

    /// Returns true if the message is a system prompt message.
    #[must_use]
    pub const fn is_system(&self) -> bool {
        matches!(self, Self::System { .. })
    }
}
