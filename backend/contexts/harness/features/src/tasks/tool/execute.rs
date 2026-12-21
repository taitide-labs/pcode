//! Tool invocation, replay-safety enforcement, durable park transitions, `afterTool`, and
//! atomic in-transaction `pi.live` tool-slot updates (`spec.md §8.5`, `suspendable/spec.md §4`).

use pcode_delta::{JsonObject, JsonValue};
use pcode_extension::{
    AfterToolInput, ReplayPolicy, ToolControl, ToolExecutionOutput, ToolHandler, ToolPark,
};
use pcode_harness_domain::{
    ENTRY_TOOL_RESULT, LiveState, ModelMessage, ToolCheckpoint, ToolSlotStatus, ToolTaskResult,
    live_doc_spec,
};
use pcode_session::{
    CommitOptions, ConversationId, EntryDraft, EntryId, NextTaskState, SessionError, TaskId,
    TaskOutcome, TaskRecord, TaskRuntime, WakeReason, WriteTx,
};
use serde_json::json;
use std::sync::Arc;

use crate::ResolvedAgent;
use crate::doc_ops::mutate_doc_in_tx;
use crate::tasks::hook_ctx::ScopedTaskContext;

use super::ToolTaskHandler;

pub(super) fn update_slot_status_in_tx(
    w: &mut WriteTx<'_>,
    cid: ConversationId,
    task_id: TaskId,
    status: ToolSlotStatus,
    result_entry_id: Option<EntryId>,
    clear_output: bool,
) -> Result<(), SessionError> {
    mutate_doc_in_tx::<LiveState, _, _>(w, cid, &live_doc_spec(), |live| {
        for slot in &mut live.tools {
            if slot.task_id == Some(task_id) {
                slot.status = status;
                if clear_output {
                    slot.output.clear();
                }
                if result_entry_id.is_some() {
                    slot.result_entry_id = result_entry_id;
                }
            }
        }
        Ok(())
    })
}

async fn commit_tool_park(
    cid: ConversationId,
    tid: TaskId,
    tool_name: String,
    args: JsonObject,
    park: ToolPark,
    runtime: &TaskRuntime,
) -> Result<(), SessionError> {
    runtime
        .commit(CommitOptions::default(), move |w, _cur| match park {
            ToolPark::Sleep {
                checkpoint,
                until,
                signals,
            } => {
                update_slot_status_in_tx(w, cid, tid, ToolSlotStatus::Sleeping, None, true)?;
                let cp = ToolCheckpoint::Parked {
                    tool: tool_name,
                    arguments: args,
                    checkpoint,
                }
                .to_json()?;
                Ok(Some(NextTaskState::Sleeping {
                    checkpoint: cp,
                    until,
                    signals,
                }))
            }
            ToolPark::Wait {
                checkpoint,
                on,
                policy: join_policy,
            } => {
                update_slot_status_in_tx(w, cid, tid, ToolSlotStatus::Waiting, None, true)?;
                let cp = ToolCheckpoint::Parked {
                    tool: tool_name,
                    arguments: args,
                    checkpoint,
                }
                .to_json()?;
                Ok(Some(NextTaskState::Waiting {
                    checkpoint: cp,
                    on,
                    policy: join_policy,
                }))
            }
        })
        .await
}

#[expect(
    clippy::too_many_arguments,
    reason = "tool invocation combines task metadata, resolved agent, tool handler, args, and park state"
)]
pub(super) async fn execute_and_handle_output(
    handler: &ToolTaskHandler,
    task: &TaskRecord,
    resolved: &ResolvedAgent,
    tool: &Arc<dyn ToolHandler>,
    call_id: &str,
    tool_name: &str,
    args: JsonObject,
    wake: Option<&WakeReason>,
    tool_cp: Option<JsonValue>,
    runtime: &TaskRuntime,
) -> Result<(), SessionError> {
    let cid = task.conversation_id;
    let tid = task.id;
    let policy = tool.descriptor().replay_policy;

    if policy == ReplayPolicy::Unsafe && task.restarts > 0 && tool_cp.is_none() {
        return commit_tool_result(
            handler,
            task,
            resolved,
            call_id,
            tool_name,
            "Tool interrupted by host restart (tool_interrupted); not replayed because replay_policy is Unsafe".to_owned(),
            Some(json!({ "interrupted": true })),
            true,
            ToolControl::default(),
            false,
            runtime,
        )
        .await;
    }

    runtime
        .commit(CommitOptions::default(), move |w, _cur| {
            update_slot_status_in_tx(w, cid, tid, ToolSlotStatus::Running, None, false)?;
            Ok(None)
        })
        .await?;

    let ctx = ScopedTaskContext {
        session: Arc::clone(&handler.session),
        settings: handler.settings.clone(),
        runtime,
        call_id: call_id.to_owned(),
        wake: wake.cloned(),
        checkpoint: tool_cp,
    };

    let output = match tool.execute(&args, &ctx).await {
        Ok(out) => out,
        Err(err) => ToolExecutionOutput::Result {
            content: err,
            details: None,
            is_error: true,
            control: ToolControl::default(),
        },
    };

    match output {
        ToolExecutionOutput::Result {
            content,
            details,
            is_error,
            control,
        } => {
            commit_tool_result(
                handler, task, resolved, call_id, tool_name, content, details, is_error, control,
                false, runtime,
            )
            .await
        }
        ToolExecutionOutput::Park(park) => {
            commit_tool_park(cid, tid, tool_name.to_owned(), args, park, runtime).await
        }
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "tool result commit carries call metadata, afterTool payload, control, and abort flag"
)]
pub(super) async fn commit_tool_result(
    handler: &ToolTaskHandler,
    task: &TaskRecord,
    resolved: &ResolvedAgent,
    call_id: &str,
    tool_name: &str,
    mut content: String,
    mut details: Option<JsonValue>,
    mut is_error: bool,
    control: ToolControl,
    aborted: bool,
    runtime: &TaskRuntime,
) -> Result<(), SessionError> {
    if !aborted {
        let hook_ctx = ScopedTaskContext {
            session: Arc::clone(&handler.session),
            settings: handler.settings.clone(),
            runtime,
            call_id: call_id.to_owned(),
            wake: None,
            checkpoint: None,
        };
        for hook in &resolved.hooks {
            let hook_in = AfterToolInput {
                call_id: call_id.to_owned(),
                tool_name: tool_name.to_owned(),
                content: content.clone(),
                details: details.clone(),
                is_error,
            };
            if let Ok(Some(dec)) = hook.after_tool(&hook_in, &hook_ctx).await {
                if let Some(c) = dec.content {
                    content = c;
                }
                if let Some(d) = dec.details {
                    details = Some(d);
                }
                if let Some(e) = dec.is_error {
                    is_error = e;
                }
            }
        }
    }

    let cid = task.conversation_id;
    let tid = task.id;
    let call_id_owned = call_id.to_owned();
    let tool_name_owned = tool_name.to_owned();

    runtime
        .commit(CommitOptions::default(), move |w, _cur| {
            let msg = ModelMessage::ToolResult {
                call_id: call_id_owned,
                tool_name: tool_name_owned,
                content,
                is_error,
            };
            let eid = w.append_entry(
                cid,
                EntryDraft {
                    kind: ENTRY_TOOL_RESULT.to_owned(),
                    model: Some(vec![msg.to_json()]),
                    data: details,
                    head: None,
                    edits: Vec::new(),
                    by_task_id: Some(tid),
                },
            )?;
            update_slot_status_in_tx(w, cid, tid, ToolSlotStatus::Done, Some(eid), false)?;

            let result_val = serde_json::to_value(ToolTaskResult {
                entry_id: eid,
                control,
            })
            .unwrap_or_else(|_| json!({ "entryId": eid.get() }));

            let outcome = if aborted {
                TaskOutcome::Aborted {
                    reason: Some("aborted".to_owned()),
                    result: Some(result_val),
                }
            } else {
                TaskOutcome::Completed { result: result_val }
            };
            Ok(Some(NextTaskState::Terminal { outcome }))
        })
        .await
}
