use crate::automations::model_types::{
    ModelProviderError, ModelRequest, ModelResponse, ResolvedAgent,
};
use pcode_durable_engine::{BoxFuture, TaskRuntime};
use pcode_extension::HookContext;
use pcode_harness_public::AgentState;

pub trait CompactionModelPort: Send + Sync {
    fn complete<'a>(
        &'a self,
        request: &'a ModelRequest,
    ) -> BoxFuture<'a, Result<ModelResponse, ModelProviderError>>;
}

pub trait CompactionExtensionPort: Send + Sync {
    fn resolve_agent(&self, agent: &AgentState) -> ResolvedAgent;

    fn hook_context<'a>(&self, runtime: &'a TaskRuntime) -> Box<dyn HookContext + 'a>;
}
