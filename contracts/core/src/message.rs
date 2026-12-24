mod blocks;

pub use blocks::{
    AssistantContentBlock, AssistantStopReason, DeferredHandle, ImageBlock, ModelToolDeclaration,
    TextBlock, ThinkingBlock, ToolCallBlock, ToolResultContentBlock, UserContentBlock,
};

use pcode_delta::JsonValue;
use serde::{Deserialize, Serialize};

use crate::ModelUsage;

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
    pub const fn role(&self) -> MessageRole {
        match self {
            Self::System(_) => MessageRole::System,
            Self::User(_) => MessageRole::User,
            Self::Assistant(_) => MessageRole::Assistant,
            Self::ToolResult(_) => MessageRole::ToolResult,
        }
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
    reason = "closed four-way model message role classification"
)]
pub enum MessageRole {
    System,
    User,
    Assistant,
    ToolResult,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolCallRef {
    pub id: String,
    pub name: String,
}
