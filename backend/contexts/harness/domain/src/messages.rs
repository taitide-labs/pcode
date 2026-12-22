use pcode_delta::{JsonObject, JsonValue};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum AssistantStopReason {
    #[default]
    Stop,
    ToolUse,
    Length,
    Aborted,
    Error,
    Deferred,
}

impl AssistantStopReason {
    #[must_use]
    pub const fn is_excluded_from_context(self) -> bool {
        matches!(self, Self::Aborted | Self::Error | Self::Deferred)
    }

    #[must_use]
    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "stop" => Some(Self::Stop),
            "toolUse" => Some(Self::ToolUse),
            "length" => Some(Self::Length),
            "aborted" => Some(Self::Aborted),
            "error" => Some(Self::Error),
            "deferred" => Some(Self::Deferred),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelToolCall {
    pub id: String,
    pub name: String,
    #[serde(default)]
    pub arguments: JsonObject,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "role", rename_all = "camelCase")]
pub enum ModelMessage {
    System {
        content: String,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        sections: BTreeMap<String, String>,
    },
    User {
        content: String,
    },
    Assistant {
        #[serde(default, rename = "stopReason")]
        stop_reason: AssistantStopReason,
        #[serde(default)]
        content: String,
        #[serde(default, rename = "toolCalls", skip_serializing_if = "Vec::is_empty")]
        tool_calls: Vec<ModelToolCall>,
    },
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
    #[must_use]
    pub fn to_json(&self) -> JsonValue {
        serde_json::to_value(self).unwrap_or(JsonValue::Null)
    }

    #[must_use]
    pub fn from_json(value: &JsonValue) -> Option<Self> {
        serde_json::from_value(value.clone()).ok()
    }

    #[must_use]
    pub const fn is_pending_prompt(&self) -> bool {
        matches!(self, Self::User { .. } | Self::ToolResult { .. })
    }

    #[must_use]
    pub const fn is_system(&self) -> bool {
        matches!(self, Self::System { .. })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MessageRole {
    System,
    User,
    Assistant,
    ToolResult,
    Other,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolCallRef {
    pub id: String,
    pub name: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParsedMessage {
    System,
    User,
    Assistant {
        stop_reason: Option<AssistantStopReason>,
        tool_calls: Vec<ToolCallRef>,
    },
    ToolResult {
        call_id: Option<String>,
    },
    Other,
}

impl ParsedMessage {
    #[must_use]
    pub fn parse(value: &JsonValue) -> Self {
        match value.get("role").and_then(JsonValue::as_str) {
            Some("system") => Self::System,
            Some("user") => Self::User,
            Some("assistant") => {
                let stop_reason = value
                    .get("stopReason")
                    .and_then(JsonValue::as_str)
                    .and_then(AssistantStopReason::parse);
                let tool_calls = value
                    .get("toolCalls")
                    .and_then(JsonValue::as_array)
                    .map_or_default(|calls| {
                        calls
                            .iter()
                            .filter_map(|call| {
                                let id = call.get("id").and_then(JsonValue::as_str)?.to_owned();
                                let name = call
                                    .get("name")
                                    .and_then(JsonValue::as_str)
                                    .unwrap_or("unknown")
                                    .to_owned();
                                Some(ToolCallRef { id, name })
                            })
                            .collect()
                    });
                Self::Assistant {
                    stop_reason,
                    tool_calls,
                }
            }
            Some("toolResult") => {
                let call_id = value
                    .get("toolCallId")
                    .and_then(JsonValue::as_str)
                    .map(str::to_owned);
                Self::ToolResult { call_id }
            }
            Some(_) | None => Self::Other,
        }
    }

    #[must_use]
    pub const fn role(&self) -> MessageRole {
        match self {
            Self::System => MessageRole::System,
            Self::User => MessageRole::User,
            Self::Assistant { .. } => MessageRole::Assistant,
            Self::ToolResult { .. } => MessageRole::ToolResult,
            Self::Other => MessageRole::Other,
        }
    }

    #[must_use]
    pub const fn is_excluded_assistant(&self) -> bool {
        match self {
            Self::Assistant {
                stop_reason: Some(reason),
                ..
            } => reason.is_excluded_from_context(),
            Self::System
            | Self::User
            | Self::Assistant {
                stop_reason: None, ..
            }
            | Self::ToolResult { .. }
            | Self::Other => false,
        }
    }
}
