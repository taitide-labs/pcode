use pcode_delta::JsonValue;
use pcode_durable_engine::BoxFuture;
use pcode_extension::ToolDescriptor;
use pcode_harness_domain::{AssistantStopReason, ModelToolCall};
use std::sync::Arc;
use thiserror::Error;

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ModelProviderError {
    #[error("retryable model error: {detail}")]
    Retryable { detail: String },
    #[error("context overflow: {detail}")]
    ContextOverflow { detail: String },
    #[error("fatal model error: {detail}")]
    Fatal { detail: String },
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ModelUsage {
    pub input_tokens: u64,
    pub output_tokens: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelRequest {
    pub model: String,
    pub messages: Vec<JsonValue>,
    pub tools: Vec<ToolDescriptor>,
    pub session_id: Option<String>,
    pub thinking_level: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeferredPollOutcome {
    Pending { next_poll_ms: u64 },
    Ready(ModelResponse),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelResponse {
    pub content: String,
    pub tool_calls: Vec<ModelToolCall>,
    pub stop_reason: AssistantStopReason,
    pub usage: ModelUsage,
    pub deferred_handle: Option<String>,
}

pub type ModelStreamSink = Arc<dyn Fn(String) -> BoxFuture<'static, ()> + Send + Sync>;

pub trait ModelProvider: Send + Sync {
    fn complete<'a>(
        &'a self,
        request: &'a ModelRequest,
    ) -> BoxFuture<'a, Result<ModelResponse, ModelProviderError>>;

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

    fn cancel_deferred<'a>(
        &'a self,
        _handle: &'a str,
    ) -> BoxFuture<'a, Result<(), ModelProviderError>> {
        Box::pin(async { Ok(()) })
    }
}
