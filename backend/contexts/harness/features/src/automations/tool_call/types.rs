use crate::automations::model_types::{ResolvedAgent, ToolContextOptions};
use pcode_durable_engine::TaskRuntime;
use pcode_extension::ToolExecutionContext;
use pcode_harness_public::AgentState;

pub trait ToolExtensionPort: Send + Sync {
    fn resolve_agent(&self, agent: &AgentState) -> ResolvedAgent;

    fn tool_context<'a>(
        &self,
        runtime: &'a TaskRuntime,
        options: ToolContextOptions,
    ) -> Box<dyn ToolExecutionContext + 'a>;
}
