use pcode_delta::JsonValue;
use pcode_durable_engine::{
    ConversationId, SessionError, TaskCreateOptions, TaskId, TaskOutcome, TaskOwnership,
    TaskRegistry, WriteTx,
};
use pcode_extension::{HookContext, HookTaskRequest, RunSummary};
use pcode_harness_domain::{RESERVED_SYS_PREFIX, UserContentBlock};

use crate::shared::model_types::{Reporter, ResolvedAgent};

pub(super) fn create_hook_child_tasks(
    w: &mut WriteTx<'_>,
    conversation_id: ConversationId,
    parent_task_id: TaskId,
    requests: &[HookTaskRequest],
    task_registry: &TaskRegistry,
    reporter: &Reporter,
) -> Result<Vec<TaskId>, SessionError> {
    let mut spawned = Vec::new();
    for req in requests {
        if req.kind.starts_with(RESERVED_SYS_PREFIX) {
            reporter.emit_extension_error(
                Some(conversation_id),
                Some(parent_task_id),
                None,
                format!(
                    "hook attempted to start reserved built-in task `{}`",
                    req.kind
                ),
            );
            continue;
        }
        let Some((_gen, handler)) = task_registry.resolve(&req.kind) else {
            reporter.emit_extension_error(
                Some(conversation_id),
                Some(parent_task_id),
                None,
                format!("hook requested uninstalled task kind `{}`", req.kind),
            );
            continue;
        };
        let initial_cp = match handler.initial_checkpoint(&req.input) {
            Ok(cp) => cp,
            Err(err) => {
                reporter.emit_extension_error(
                    Some(conversation_id),
                    Some(parent_task_id),
                    None,
                    format!("hook task `{}` initial_checkpoint failed: {err}", req.kind),
                );
                continue;
            }
        };
        let child_id = w.create_task(
            req.kind.clone(),
            handler.version(),
            req.input.clone(),
            initial_cp,
            &TaskCreateOptions {
                ownership: TaskOwnership::Task(parent_task_id),
                conversation_id,
                background: false,
                abandon_on_restart: false,
            },
        )?;
        spawned.push(child_id);
    }
    Ok(spawned)
}

pub(super) fn find_yield_continuation(outcomes: &[TaskOutcome]) -> Option<Vec<UserContentBlock>> {
    for outcome in outcomes {
        if let TaskOutcome::Completed { result } = outcome
            && let Some(cont) = result.get("continue")
        {
            if let Some(text) = cont.as_str()
                && !text.is_empty()
            {
                return Some(vec![UserContentBlock::text(text)]);
            }
            if let Ok(blocks) = serde_json::from_value::<Vec<UserContentBlock>>(cont.clone())
                && !blocks.is_empty()
            {
                return Some(blocks);
            }
        }
    }
    None
}

pub(super) fn has_after_tools_terminate(outcomes: &[TaskOutcome]) -> bool {
    outcomes.iter().any(|outcome| {
        matches!(
            outcome,
            TaskOutcome::Completed { result }
                if result.get("terminate").and_then(JsonValue::as_bool) == Some(true)
        )
    })
}

pub(super) async fn collect_after_run_tasks(
    resolved: &ResolvedAgent,
    summary: &RunSummary,
    ctx: &dyn HookContext,
    reporter: &Reporter,
) -> Vec<HookTaskRequest> {
    let mut all = Vec::new();
    for hook in &resolved.hooks {
        match hook.after_run(summary, ctx).await {
            Ok(reqs) => all.extend(reqs),
            Err(err) => reporter.emit_extension_error(
                Some(ctx.conversation_id()),
                Some(ctx.task_id()),
                None,
                format!("after_run hook failed: {err}"),
            ),
        }
    }
    all
}
