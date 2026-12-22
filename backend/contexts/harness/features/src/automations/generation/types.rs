use crate::automations::model_types::{
    DeferredPollOutcome, ModelProviderError, ModelRequest, ModelResponse, ModelStreamSink,
    ResolvedAgent, ToolContextOptions,
};
use pcode_durable_engine::{BoxFuture, TaskRegistry, TaskRuntime};
use pcode_extension::ToolExecutionContext;
use pcode_harness_public::AgentState;

pub trait GenerationModelPort: Send + Sync {
    fn complete_streaming<'a>(
        &'a self,
        request: &'a ModelRequest,
        on_chunk: ModelStreamSink,
    ) -> BoxFuture<'a, Result<ModelResponse, ModelProviderError>>;

    fn fetch_deferred<'a>(
        &'a self,
        handle: &'a str,
    ) -> BoxFuture<'a, Result<DeferredPollOutcome, ModelProviderError>>;

    fn cancel_deferred<'a>(
        &'a self,
        handle: &'a str,
    ) -> BoxFuture<'a, Result<(), ModelProviderError>>;
}

pub trait GenerationExtensionPort: Send + Sync {
    fn resolve_agent(&self, agent: &AgentState) -> ResolvedAgent;

    fn task_registry(&self) -> TaskRegistry;

    fn tool_context<'a>(
        &self,
        runtime: &'a TaskRuntime,
        options: ToolContextOptions,
    ) -> Box<dyn ToolExecutionContext + 'a>;
}
