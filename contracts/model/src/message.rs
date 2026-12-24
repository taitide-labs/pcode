use pcode_delta::{JsonObject, JsonValue};
use serde::{Deserialize, Serialize};

use crate::ModelUsage;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub enum AssistantStopReason {
    Pending,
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
            "pending" => Some(Self::Pending),
            "stop" => Some(Self::Stop),
            "toolUse" => Some(Self::ToolUse),
            "length" => Some(Self::Length),
            "aborted" => Some(Self::Aborted),
            "error" => Some(Self::Error),
            "deferred" => Some(Self::Deferred),
            _ => None,
        }
    }

    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Stop => "stop",
            Self::ToolUse => "toolUse",
            Self::Length => "length",
            Self::Aborted => "aborted",
            Self::Error => "error",
            Self::Deferred => "deferred",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeferredHandle {
    pub provider: String,
    pub model_id: String,
    pub api: String,
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub poll_after_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<JsonValue>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelToolDeclaration {
    pub name: String,
    pub description: String,
    pub parameters_schema: JsonValue,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TextBlock {
    pub text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text_signature: Option<String>,
}

impl TextBlock {
    #[must_use]
    pub fn new(text: impl Into<String>) -> Self {
        Self {
            text: text.into(),
            text_signature: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ThinkingBlock {
    pub thinking: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thinking_signature: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub redacted: bool,
}

impl ThinkingBlock {
    #[must_use]
    pub fn new(thinking: impl Into<String>) -> Self {
        Self {
            thinking: thinking.into(),
            thinking_signature: None,
            redacted: false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ImageBlock {
    pub data: String,
    pub mime_type: String,
}

impl ImageBlock {
    #[must_use]
    pub fn new(data: impl Into<String>, mime_type: impl Into<String>) -> Self {
        Self {
            data: data.into(),
            mime_type: mime_type.into(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolCallBlock {
    pub id: String,
    pub name: String,
    #[serde(default)]
    pub arguments: JsonObject,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thought_signature: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub arguments_error: Option<String>,
}

impl ToolCallBlock {
    #[must_use]
    pub fn new(id: impl Into<String>, name: impl Into<String>, arguments: JsonObject) -> Self {
        Self {
            id: id.into(),
            name: name.into(),
            arguments,
            thought_signature: None,
            namespace: None,
            arguments_error: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
#[non_exhaustive]
pub enum UserContentBlock {
    Text(TextBlock),
    Image(ImageBlock),
}

impl UserContentBlock {
    #[must_use]
    pub fn text(text: impl Into<String>) -> Self {
        Self::Text(TextBlock::new(text))
    }

    #[must_use]
    pub fn image(data: impl Into<String>, mime_type: impl Into<String>) -> Self {
        Self::Image(ImageBlock::new(data, mime_type))
    }

    #[must_use]
    pub fn as_text(&self) -> Option<&str> {
        match self {
            Self::Text(block) => Some(block.text.as_str()),
            Self::Image(_) => None,
        }
    }
}

impl From<String> for UserContentBlock {
    fn from(value: String) -> Self {
        Self::text(value)
    }
}

impl From<&str> for UserContentBlock {
    fn from(value: &str) -> Self {
        Self::text(value)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
#[non_exhaustive]
pub enum AssistantContentBlock {
    Text(TextBlock),
    Thinking(ThinkingBlock),
    ToolCall(ToolCallBlock),
}

impl AssistantContentBlock {
    #[must_use]
    pub fn text(text: impl Into<String>) -> Self {
        Self::Text(TextBlock::new(text))
    }

    #[must_use]
    pub fn thinking(thinking: impl Into<String>) -> Self {
        Self::Thinking(ThinkingBlock::new(thinking))
    }

    #[must_use]
    pub fn tool_call(
        id: impl Into<String>,
        name: impl Into<String>,
        arguments: JsonObject,
    ) -> Self {
        Self::ToolCall(ToolCallBlock::new(id, name, arguments))
    }

    #[must_use]
    pub fn as_text(&self) -> Option<&str> {
        match self {
            Self::Text(block) => Some(block.text.as_str()),
            Self::Thinking(_) | Self::ToolCall(_) => None,
        }
    }

    #[must_use]
    pub const fn as_tool_call(&self) -> Option<&ToolCallBlock> {
        match self {
            Self::ToolCall(call) => Some(call),
            Self::Text(_) | Self::Thinking(_) => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
#[non_exhaustive]
pub enum ToolResultContentBlock {
    Text(TextBlock),
    Image(ImageBlock),
}

impl ToolResultContentBlock {
    #[must_use]
    pub fn text(text: impl Into<String>) -> Self {
        Self::Text(TextBlock::new(text))
    }

    #[must_use]
    pub fn image(data: impl Into<String>, mime_type: impl Into<String>) -> Self {
        Self::Image(ImageBlock::new(data, mime_type))
    }

    #[must_use]
    pub fn as_text(&self) -> Option<&str> {
        match self {
            Self::Text(block) => Some(block.text.as_str()),
            Self::Image(_) => None,
        }
    }
}

impl From<String> for ToolResultContentBlock {
    fn from(value: String) -> Self {
        Self::text(value)
    }
}

impl From<&str> for ToolResultContentBlock {
    fn from(value: &str) -> Self {
        Self::text(value)
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SystemMessage {
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub content: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sections: Vec<(String, Option<String>)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tools_added: Vec<ModelToolDeclaration>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tools_removed: Vec<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UserMessage {
    #[serde(default)]
    pub content: Vec<UserContentBlock>,
}

impl UserMessage {
    #[must_use]
    pub fn text(content: impl Into<String>) -> Self {
        Self {
            content: vec![UserContentBlock::text(content)],
        }
    }

    #[must_use]
    pub fn text_content(&self) -> String {
        let mut out = String::new();
        for block in &self.content {
            if let Some(text) = block.as_text() {
                out.push_str(text);
            }
        }
        out
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AssistantMessage {
    #[serde(default)]
    pub api: String,
    #[serde(default)]
    pub provider: String,
    #[serde(default)]
    pub model: String,
    #[serde(default)]
    pub content: Vec<AssistantContentBlock>,
    #[serde(default)]
    pub usage: ModelUsage,
    #[serde(default)]
    pub stop_reason: AssistantStopReason,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thinking_level: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deferred: Option<DeferredHandle>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_message: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
}

impl AssistantMessage {
    #[must_use]
    pub fn text_content(&self) -> String {
        let mut out = String::new();
        for block in &self.content {
            if let Some(text) = block.as_text() {
                out.push_str(text);
            }
        }
        out
    }

    pub fn tool_calls(&self) -> impl Iterator<Item = &ToolCallBlock> {
        self.content
            .iter()
            .filter_map(AssistantContentBlock::as_tool_call)
    }

    #[must_use]
    pub fn has_tool_calls(&self) -> bool {
        self.tool_calls().next().is_some()
    }

    #[must_use]
    pub fn has_model_identity(&self) -> bool {
        !self.model.trim().is_empty()
    }

    #[must_use]
    pub fn is_excluded_from_context(&self) -> bool {
        !self.has_model_identity() || self.stop_reason.is_excluded_from_context()
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolResultMessage {
    pub tool_call_id: String,
    pub tool_name: String,
    #[serde(default)]
    pub content: Vec<ToolResultContentBlock>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<JsonValue>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<ModelUsage>,
    #[serde(default)]
    pub is_error: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
}

impl ToolResultMessage {
    #[must_use]
    pub fn text(
        tool_call_id: impl Into<String>,
        tool_name: impl Into<String>,
        text: impl Into<String>,
        is_error: bool,
    ) -> Self {
        Self {
            tool_call_id: tool_call_id.into(),
            tool_name: tool_name.into(),
            content: vec![ToolResultContentBlock::text(text)],
            details: None,
            usage: None,
            is_error,
            duration_ms: None,
        }
    }

    #[must_use]
    pub fn text_content(&self) -> String {
        let mut out = String::new();
        for block in &self.content {
            if let Some(text) = block.as_text() {
                out.push_str(text);
            }
        }
        out
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "role", rename_all = "camelCase")]
#[non_exhaustive]
pub enum ModelMessage {
    System(SystemMessage),
    User(UserMessage),
    Assistant(AssistantMessage),
    ToolResult(ToolResultMessage),
}

impl ModelMessage {
    #[must_use]
    pub fn system_text(content: impl Into<String>) -> Self {
        Self::System(SystemMessage {
            content: content.into(),
            ..SystemMessage::default()
        })
    }

    #[must_use]
    pub fn user_text(content: impl Into<String>) -> Self {
        Self::User(UserMessage::text(content))
    }

    #[must_use]
    pub const fn user(content: Vec<UserContentBlock>) -> Self {
        Self::User(UserMessage { content })
    }

    #[must_use]
    pub const fn assistant(message: AssistantMessage) -> Self {
        Self::Assistant(message)
    }

    #[must_use]
    pub fn tool_result_text(
        tool_call_id: impl Into<String>,
        tool_name: impl Into<String>,
        text: impl Into<String>,
        is_error: bool,
    ) -> Self {
        Self::ToolResult(ToolResultMessage::text(
            tool_call_id,
            tool_name,
            text,
            is_error,
        ))
    }

    pub fn to_json(&self) -> Result<JsonValue, serde_json::Error> {
        serde_json::to_value(self)
    }

    pub fn from_json(value: &JsonValue) -> Result<Self, serde_json::Error> {
        Self::deserialize(value)
    }

    #[must_use]
    pub const fn is_pending_prompt(&self) -> bool {
        matches!(self, Self::User(_) | Self::ToolResult(_))
    }

    #[must_use]
    pub const fn is_system(&self) -> bool {
        matches!(self, Self::System(_))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[expect(
    clippy::exhaustive_enums,
    reason = "closed five-way role classification including unknown fallback"
)]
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
#[expect(
    clippy::exhaustive_enums,
    reason = "closed five-way parsed message summary for transcript projection"
)]
pub enum ParsedMessage {
    System,
    User,
    Assistant {
        has_model: bool,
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
    pub fn from_message(message: &ModelMessage) -> Self {
        match message {
            ModelMessage::System(_) => Self::System,
            ModelMessage::User(_) => Self::User,
            ModelMessage::Assistant(assistant) => Self::Assistant {
                has_model: assistant.has_model_identity(),
                stop_reason: Some(assistant.stop_reason),
                tool_calls: assistant
                    .tool_calls()
                    .map(|call| ToolCallRef {
                        id: call.id.clone(),
                        name: call.name.clone(),
                    })
                    .collect(),
            },
            ModelMessage::ToolResult(result) => Self::ToolResult {
                call_id: Some(result.tool_call_id.clone()),
            },
        }
    }

    #[must_use]
    pub fn parse_role(value: &JsonValue) -> MessageRole {
        match value.get("role").and_then(JsonValue::as_str) {
            Some("system") => MessageRole::System,
            Some("user") => MessageRole::User,
            Some("assistant") => MessageRole::Assistant,
            Some("toolResult") => MessageRole::ToolResult,
            Some(_) | None => MessageRole::Other,
        }
    }

    #[must_use]
    pub fn parse(value: &JsonValue) -> Self {
        match value.get("role").and_then(JsonValue::as_str) {
            Some("system") => Self::System,
            Some("user") => Self::User,
            Some("assistant") => {
                let has_model = value
                    .get("model")
                    .and_then(JsonValue::as_str)
                    .is_some_and(|model| !model.trim().is_empty());
                let stop_reason = match value.get("stopReason") {
                    None => Some(AssistantStopReason::Stop),
                    Some(raw) => raw.as_str().and_then(AssistantStopReason::parse),
                };
                let tool_calls = value
                    .get("content")
                    .and_then(JsonValue::as_array)
                    .map_or_default(|blocks| {
                        blocks
                            .iter()
                            .filter(|block| {
                                block.get("type").and_then(JsonValue::as_str) == Some("toolCall")
                            })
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
                    has_model,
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
                has_model,
                stop_reason,
                ..
            } => {
                if !*has_model {
                    return true;
                }
                match stop_reason {
                    Some(reason) => reason.is_excluded_from_context(),
                    None => false,
                }
            }
            Self::System | Self::User | Self::ToolResult { .. } | Self::Other => false,
        }
    }
}
