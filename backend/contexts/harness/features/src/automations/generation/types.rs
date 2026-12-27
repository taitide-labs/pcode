use crate::shared::model_types::{
    DeferredHandle, DeferredPollOutcome, ModelCallOptions, ModelInfo, ModelProviderError, ModelRef,
    ModelRequest, ModelResponse, ModelStreamSink, ResolvedAgent, ToolContextOptions,
};
use pcode_contracts_core::ConversationId;
use pcode_durable_engine::{BoxFuture, TaskRegistry, TaskRuntime};
use pcode_extension::{RunEndContext, ToolWrapContext};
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

    fn resolve_agent_with_ceiling(
        &self,
        agent: &AgentState,
        ceiling: Option<&pcode_harness_domain::AgentCeiling>,
    ) -> ResolvedAgent {
        match ceiling {
            Some(parent_ceiling) => {
                let clamped =
                    pcode_harness_domain::attenuate_agent_state_with_ceiling(parent_ceiling, agent);
                self.resolve_agent(&clamped)
            }
            None => self.resolve_agent(agent),
        }
    }

    fn task_registry(&self) -> TaskRegistry;

    fn tool_context<'a>(
        &self,
        runtime: &'a TaskRuntime,
        options: ToolContextOptions,
    ) -> Box<dyn ToolWrapContext + 'a>;

    fn run_end_context(&self, conversation_id: ConversationId) -> Box<dyn RunEndContext>;

    fn models(&self) -> Option<ModelRouter> {
        None
    }
}
