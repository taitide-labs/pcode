//! Outbound port traits decouple Harness workflows from concrete model HTTP providers.

use pcode_delta::{JsonObject, JsonValue};
use pcode_extension::ToolDescriptor;
use pcode_harness_domain::HarnessError;
use pcode_session::BoxFuture;
use serde::{Deserialize, Serialize};

/// Tool call emitted by a model response.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelToolCall {
    /// Model-assigned call identifier.
    pub id: String,
    /// Tool name.
    pub name: String,
    /// Structured JSON object arguments.
    pub arguments: JsonObject,
}

/// Stop reason reported by a model response.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ModelStopReason {
    /// Final answer complete.
    Stop,
    /// Response cut off by output token budget.
    Length,
    /// Response issued tool calls requiring a tool round.
    ToolUse,
}

/// Token spend reported by one model response.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelUsage {
    /// Input/prompt tokens.
    pub input_tokens: u64,
    /// Output/completion tokens.
    pub output_tokens: u64,
}

/// Provider-agnostic model request built by `pi.generation` or `pi.compaction`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelRequest {
    /// Target model reference string (e.g., `mock/default`).
    pub model: String,
    /// Ordered derived model messages.
    pub messages: Vec<JsonValue>,
    /// Offered tool descriptors for this turn.
    pub tools: Vec<ToolDescriptor>,
}

/// Provider-agnostic model response returned by [`ModelProvider::complete`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelResponse {
    /// Assistant response text content.
    pub content: String,
    /// Tool calls issued in this response (non-empty when `stop_reason == ToolUse`).
    pub tool_calls: Vec<ModelToolCall>,
    /// Stop classification.
    pub stop_reason: ModelStopReason,
    /// Billed token usage.
    pub usage: ModelUsage,
}

/// Outbound port implemented by concrete LLM providers or deterministic test fakes.
pub trait ModelProvider: Send + Sync {
    /// Executes one model completion off the Session commit line.
    fn complete<'a>(
        &'a self,
        request: &'a ModelRequest,
    ) -> BoxFuture<'a, Result<ModelResponse, HarnessError>>;
}
