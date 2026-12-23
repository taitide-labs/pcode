use crate::shared::model_types::{
    DeferredHandle, DeferredPollOutcome, ModelCallOptions, ModelInfo, ModelProviderError, ModelRef,
    ModelRequest, ModelResponse, ModelStreamSink, ResolvedAgent, ToolContextOptions,
};
use pcode_contracts_core::ConversationId;
use pcode_durable_engine::{BoxFuture, TaskRegistry, TaskRuntime};
use pcode_extension::{RunEndContext, ToolExecutionContext};
use pcode_harness_public::AgentState;
use pcode_model::ModelRouter;

pub trait GenerationModelPort: Send + Sync {
    fn model_info(&self, model: &ModelRef) -> Option<ModelInfo>;

    fn complete_streaming<'a>(
        &'a self,
        request: &'a ModelRequest,
        options: &'a ModelCallOptions,
        on_event: ModelStreamSink,
    ) -> BoxFuture<'a, Result<ModelResponse, ModelProviderError>>;

    fn fetch_deferred<'a>(
        &'a self,
        handle: &'a DeferredHandle,
        options: &'a ModelCallOptions,
    ) -> BoxFuture<'a, Result<DeferredPollOutcome, ModelProviderError>>;

    fn cancel_deferred<'a>(
        &'a self,
        handle: &'a DeferredHandle,
        options: &'a ModelCallOptions,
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

    fn run_end_context(&self, conversation_id: ConversationId) -> Box<dyn RunEndContext>;

    fn models(&self) -> Option<ModelRouter> {
        None
    }
}
