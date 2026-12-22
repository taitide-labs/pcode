use pcode_delta::JsonValue;
use pcode_durable_engine::{BoxFuture, TaskRegistry, TaskRuntime, WakeReason};
use pcode_extension::{
    ExtensionHooks, ExtensionNamespace, PromptSectionHandler, ToolDescriptor, ToolExecutionContext,
    ToolHandler,
};
use pcode_harness_domain::{AssistantStopReason, ModelToolCall};
use pcode_harness_public::AgentState;
use std::collections::{BTreeMap, BTreeSet};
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

#[derive(Clone, Default)]
pub struct ResolvedAgent {
    pub generation: u64,
    pub tools: BTreeMap<String, Arc<dyn ToolHandler>>,
    pub callable: BTreeMap<String, Arc<dyn ToolHandler>>,
    pub deferred: BTreeSet<String>,
    pub namespaces: BTreeMap<String, ExtensionNamespace>,
    pub sections: Vec<Arc<dyn PromptSectionHandler>>,
    pub hooks: Vec<Arc<dyn ExtensionHooks>>,
}

impl std::fmt::Debug for ResolvedAgent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResolvedAgent")
            .field("generation", &self.generation)
            .field("tool_count", &self.tools.len())
            .field("callable_count", &self.callable.len())
            .field("deferred_count", &self.deferred.len())
            .field("namespace_count", &self.namespaces.len())
            .field("section_count", &self.sections.len())
            .field("hook_count", &self.hooks.len())
            .finish()
    }
}

#[derive(Debug, Clone, Default)]
pub struct ToolContextOptions {
    pub call_id: String,
    pub wake: Option<WakeReason>,
    pub checkpoint: Option<JsonValue>,
    pub caller_is_unsafe: bool,
    pub allow_nested_tools: bool,
}

pub trait ExtensionHost: Send + Sync {
    fn resolve_agent(&self, agent: &AgentState) -> ResolvedAgent;

    fn task_registry(&self) -> TaskRegistry;

    fn tool_context<'a>(
        &self,
        runtime: &'a TaskRuntime,
        options: ToolContextOptions,
    ) -> Box<dyn ToolExecutionContext + 'a>;
}
