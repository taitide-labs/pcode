//! Helper routines for spawning and interpreting `onYield`, `afterTools`, and `afterRun` hook tasks
//! (`suspendable/spec.md §6`).

use pcode_delta::JsonValue;
use pcode_extension::{HookContext, HookTaskRequest};
use pcode_session::{
    ConversationId, EntryId, SessionError, TaskCreateOptions, TaskId, TaskOutcome, TaskOwnership,
    TaskRegistry, WriteTx,
};

use crate::ResolvedAgent;

pub(super) fn extract_task_ids(checkpoint: &JsonValue, field: &str) -> Vec<TaskId> {
    checkpoint
        .get(field)
        .and_then(JsonValue::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_u64().and_then(TaskId::new))
                .collect()
        })
        .unwrap_or_default()
}

pub(super) fn create_hook_child_tasks(
    w: &mut WriteTx<'_>,
    conversation_id: ConversationId,
    parent_task_id: TaskId,
    requests: &[HookTaskRequest],
    task_registry: &TaskRegistry,
) -> Result<Vec<TaskId>, SessionError> {
    let mut spawned = Vec::new();
    for req in requests {
        if req.kind.starts_with("pi.") {
            continue;
        }
        let Some((_gen, handler)) = task_registry.resolve(&req.kind) else {
            continue;
        };
        let Ok(initial_cp) = handler.initial_checkpoint(&req.input) else {
            continue;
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

pub(super) fn find_yield_continuation(outcomes: &[TaskOutcome]) -> Option<String> {
    for outcome in outcomes {
        if let TaskOutcome::Completed { result } = outcome
            && let Some(text) = result.get("continue").and_then(JsonValue::as_str)
            && !text.is_empty()
        {
            return Some(text.to_owned());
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
    answer_entry: EntryId,
    ctx: &dyn HookContext,
) -> Vec<HookTaskRequest> {
    let mut all = Vec::new();
    for hook in &resolved.hooks {
        if let Ok(reqs) = hook.after_run(answer_entry, ctx).await {
            all.extend(reqs);
        }
    }
    all
}
