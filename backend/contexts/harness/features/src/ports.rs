//! Outbound ports implemented by adapters (e.g., LLM providers or deterministic test fakes).

use pcode_delta::JsonValue;
use pcode_extension::ToolDescriptor;
use pcode_harness_domain::{AssistantStopReason, ModelToolCall};
use pcode_session::BoxFuture;
use std::sync::Arc;
use thiserror::Error;

/// Structured error taxonomy returned by a [`ModelProvider`].
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ModelProviderError {
    /// Transient failure (rate limit, 5xx, network timeout) eligible for durable backoff retry.
    #[error("retryable model error: {detail}")]
    Retryable { detail: String },
    /// Prompt exceeded model context window; triggers automatic blocking compaction once per generation.
    #[error("context overflow: {detail}")]
    ContextOverflow { detail: String },
    /// Non-retryable provider or configuration failure.
    #[error("fatal model error: {detail}")]
    Fatal { detail: String },
}

/// Token spend reported by a [`ModelProvider`] response.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ModelUsage {
    /// Prompt/input tokens consumed.
    pub input_tokens: u64,
    /// Completion/output tokens generated.
    pub output_tokens: u64,
}

/// Request handed to a [`ModelProvider`] during `pcode.generation` or `pcode.compaction`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelRequest {
    /// Resolved model reference string (e.g., `anthropic/claude-sonnet-4`).
    pub model: String,
    /// Derived model context messages in transcript order.
    pub messages: Vec<JsonValue>,
    /// Offered tool descriptors for this turn.
    pub tools: Vec<ToolDescriptor>,
    /// Persistent conversation-scoped provider session ID (`pcode.provider.sessionId`) for prompt cache affinity.
    pub session_id: Option<String>,
    /// Optional resolved thinking level from `pcode.agent`.
    pub thinking_level: Option<String>,
}

/// Poll outcome returned by [`ModelProvider::fetch_deferred`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeferredPollOutcome {
    /// Remote job is still running; retry after `next_poll_ms`.
    Pending { next_poll_ms: u64 },
    /// Remote job finished with a full model response.
    Ready(ModelResponse),
}

/// Response returned by a [`ModelProvider`] turn.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelResponse {
    /// Assistant text content (may be empty when issuing tool calls).
    pub content: String,
    /// Tool calls emitted by the model.
    pub tool_calls: Vec<ModelToolCall>,
    /// Terminal stop reason for this turn.
    pub stop_reason: AssistantStopReason,
    /// Token spend for this request.
    pub usage: ModelUsage,
    /// Optional deferred handle returned by async/batch providers.
    pub deferred_handle: Option<String>,
}

/// Async sink receiving incremental assistant text chunks during streaming generation.
pub type ModelStreamSink = Arc<dyn Fn(String) -> BoxFuture<'static, ()> + Send + Sync>;

/// Outbound port for executing model completions off the Session commit line.
pub trait ModelProvider: Send + Sync {
    /// Executes one non-streaming model completion request.
    fn complete<'a>(
        &'a self,
        request: &'a ModelRequest,
    ) -> BoxFuture<'a, Result<ModelResponse, ModelProviderError>>;

    /// Executes a streaming model completion, invoking `on_chunk` for each incremental text delta.
    /// Defaults to delegating to [`Self::complete`].
    fn complete_streaming<'a>(
        &'a self,
        request: &'a ModelRequest,
        on_chunk: ModelStreamSink,
    ) -> BoxFuture<'a, Result<ModelResponse, ModelProviderError>> {
        Box::pin(async move {
            let response = self.complete(request).await?;
            if !response.content.is_empty() {
                on_chunk(response.content.clone()).await;
            }
            Ok(response)
        })
    }

    /// Polls a deferred provider handle returned during `pcode.generation` `Request`.
    fn fetch_deferred<'a>(
        &'a self,
        _handle: &'a str,
    ) -> BoxFuture<'a, Result<DeferredPollOutcome, ModelProviderError>> {
        Box::pin(async {
            Err(ModelProviderError::Fatal {
                detail: "provider does not support deferred polling".to_owned(),
            })
        })
    }

    /// Cancels a deferred provider handle when `pcode.generation` is aborted during `Poll`.
    fn cancel_deferred<'a>(&'a self, _handle: &'a str) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async { Ok(()) })
    }
}
