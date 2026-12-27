use crate::shared::model_types::{
    ModelCallOptions, ModelProviderError, ModelRequest, ModelResponse, ResolvedAgent,
};
use pcode_durable_engine::{BoxFuture, TaskRuntime};
use pcode_extension::HookContext;
use pcode_harness_public::AgentState;

pub trait CompactionModelPort: Send + Sync {
    fn complete<'a>(
        &'a self,
        request: &'a ModelRequest,
        options: &'a ModelCallOptions,
    ) -> BoxFuture<'a, Result<ModelResponse, ModelProviderError>>;
}

pub trait CompactionExtensionPort: Send + Sync {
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

    fn hook_context<'a>(&self, runtime: &'a TaskRuntime) -> Box<dyn HookContext + 'a>;
}
