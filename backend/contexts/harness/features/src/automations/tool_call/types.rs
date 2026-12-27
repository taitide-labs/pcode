use crate::shared::model_types::{ResolvedAgent, ToolContextOptions};
use pcode_durable_engine::{
    BoxFuture, ConversationId, NextTaskState, SessionError, TaskId, TaskRuntime,
};
use pcode_extension::{ExtensionCommitBatch, ToolWrapContext};
use pcode_harness_public::AgentState;

pub trait ToolExtensionPort: Send + Sync {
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

    fn tool_context<'a>(
        &self,
        runtime: &'a TaskRuntime,
        options: ToolContextOptions,
    ) -> Box<dyn ToolWrapContext + 'a>;

    fn commit_sleep_with_batch<'a>(
        &'a self,
        _runtime: &'a TaskRuntime,
        _batch: ExtensionCommitBatch,
        _next_state: NextTaskState,
        _conversation_id: ConversationId,
        _task_id: TaskId,
    ) -> BoxFuture<'a, Result<(), SessionError>> {
        Box::pin(async {
            Err(SessionError::InvalidTaskState {
                detail: "BeforeToolDecision::Sleep batch is not supported by this extension port"
                    .to_owned(),
            })
        })
    }
}
