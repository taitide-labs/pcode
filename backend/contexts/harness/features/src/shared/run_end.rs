use pcode_contracts_core::{ConversationId, TaskId};
use pcode_extension::{ExtensionHooks, RunEnd, RunEndContext};
use std::sync::Arc;

use crate::shared::model_types::Reporter;

pub trait RunEndPort: Send + Sync {
    fn dispatch(
        &self,
        conversation_id: ConversationId,
        hooks: Vec<Arc<dyn ExtensionHooks>>,
        end: RunEnd,
    );

    fn stage_for_publish(
        &self,
        task_id: TaskId,
        conversation_id: ConversationId,
        hooks: Vec<Arc<dyn ExtensionHooks>>,
        end: RunEnd,
    );

    fn spawn_staged(&self, task_id: TaskId);

    fn discard_staged(&self, task_id: TaskId);
}

pub async fn run_on_run_end_hooks(
    hooks: &[Arc<dyn ExtensionHooks>],
    end: &RunEnd,
    ctx: &dyn RunEndContext,
    reporter: &Reporter,
) {
    for hook in hooks {
        if let Err(err) = hook.on_run_end(end, ctx).await {
            reporter.emit_extension_error(
                Some(ctx.conversation_id()),
                None,
                None,
                format!("on_run_end hook failed: {err}"),
            );
        }
    }
}
