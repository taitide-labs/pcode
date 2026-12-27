use pcode_delta::{JsonObject, JsonValue};
use pcode_durable_engine::{
    CommitOptions, ConversationId, NextTaskState, Session, SessionError, TaskId, TaskRecord,
    TaskRuntime, WakeReason,
};
use pcode_extension::{
    ParentCallRef, ReplayPolicy, ToolControl, ToolDiagnostic, ToolExecutionOutput, ToolPark,
    ToolWrapContext,
};
use pcode_harness_domain::{
    DOC_AGENT, DOC_LIVE, LiveState, ToolCheckpoint, ToolResultContentBlock, ToolSlotStatus,
};
use pcode_harness_public::AgentState;
use serde_json::json;
use std::sync::Arc;

use crate::shared::doc_ops::read_doc_typed;
use crate::shared::model_types::{ResolvedAgent, ResolvedTool, ToolContextOptions};

use super::ToolTaskHandler;
use super::input::{ParsedToolInput, resolve_tool_handler};
use super::output::{ResolvedOutputLimits, resolve_output_blocks};
use super::settle::{
    ToolInvokeOutcome, ToolResultPayload, ToolTaskSettlement, commit_tool_result,
    update_slot_status_in_tx,
};

pub(super) struct CommittedToolIntent {
    pub(super) tool_name: String,
    pub(super) args: JsonObject,
    pub(super) intent_safe: bool,
    pub(super) wake: Option<WakeReason>,
    pub(super) checkpoint: Option<JsonValue>,
}

struct SlotFallback {
    details: Option<JsonValue>,
    diagnostics: Vec<ToolDiagnostic>,
    dropped_bytes: usize,
    dropped_lines: usize,
}

async fn read_slot_fallback(
    session: &Session,
    cid: ConversationId,
    tid: TaskId,
) -> Result<SlotFallback, SessionError> {
    let live: LiveState = read_doc_typed(session, cid, DOC_LIVE).await?;
    let slot = live
        .tools
        .iter()
        .chain(live.nested_tools.iter())
        .find(|s| s.task_id == Some(tid));
    let Some(found) = slot else {
        return Ok(SlotFallback {
            details: None,
            diagnostics: Vec::new(),
            dropped_bytes: 0,
            dropped_lines: 0,
        });
    };
    let diagnostics = found
        .diagnostics
        .iter()
        .filter_map(|v| serde_json::from_value::<ToolDiagnostic>(v.clone()).ok())
        .collect();
    Ok(SlotFallback {
        details: found.details.clone(),
        diagnostics,
        dropped_bytes: found.dropped_bytes,
        dropped_lines: found.dropped_lines,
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
            _ => Err(SessionError::InvalidTaskState {
                detail: "unsupported ToolPark variant".to_owned(),
            }),
        })
        .await
}

fn invalid_park_ticket_output(
    handler: &ToolTaskHandler,
    cid: ConversationId,
    tid: TaskId,
    call_id: &str,
    err: &pcode_extension::ExtensionError,
) -> (ToolExecutionOutput, ToolInvokeOutcome) {
    let msg = err.to_string();
    handler.reporter.emit_extension_error(
        Some(cid),
        Some(tid),
        Some(call_id.to_owned()),
        msg.clone(),
    );
    (
        ToolExecutionOutput::Result {
            output: Some(vec![ToolResultContentBlock::text(msg.clone())]),
            structured_output: None,
            details: None,
            diagnostics: vec![ToolDiagnostic::error(
                msg,
                Some("invalid_park_ticket".to_owned()),
            )],
            usage: None,
            is_error: true,
            control: ToolControl::default(),
        },
        ToolInvokeOutcome::Failed,
    )
}

async fn invoke_tool_handler(
    tool: &Arc<ResolvedTool>,
    args: &JsonObject,
    ctx: &dyn ToolWrapContext,
    runtime: &TaskRuntime,
) -> Result<(ToolExecutionOutput, ToolInvokeOutcome), SessionError> {
    match tool.execute(args, ctx).await {
        Ok(out) => Ok((out, ToolInvokeOutcome::Returned)),
        Err(_) if runtime.is_cancelled() => Err(SessionError::InvocationEnded),
        Err(err) => Ok((
            ToolExecutionOutput::Result {
                output: Some(vec![ToolResultContentBlock::text(err.to_string())]),
                structured_output: None,
                details: None,
                diagnostics: vec![ToolDiagnostic::error(
                    err.to_string(),
                    Some("tool_error".to_owned()),
                )],
                usage: None,
                is_error: true,
                control: ToolControl::default(),
            },
            ToolInvokeOutcome::Failed,
        )),
    }
}

fn interrupted_tool_payload(
    call_id: String,
    tool_name: String,
    arguments: JsonObject,
    parent: Option<ParentCallRef>,
) -> ToolResultPayload {
    let msg = "Tool interrupted by host restart (tool_interrupted); not replayed because replay_policy is Unsafe".to_owned();
    ToolResultPayload {
        call_id,
        tool_name,
        arguments,
        parent,
        output: vec![ToolResultContentBlock::text(msg.clone())],
        structured_output: None,
        details: Some(json!({ "interrupted": true })),
        diagnostics: vec![ToolDiagnostic::error(
            msg,
            Some("tool_interrupted".to_owned()),
        )],
        usage: None,
        control: ToolControl::default(),
        settlement: ToolTaskSettlement::Failed { is_error: true },
        skip_after_tool: false,
        dropped_bytes: 0,
        dropped_lines: 0,
    }
}

struct ExecutedPayloadInput<'a> {
    cid: ConversationId,
    tid: TaskId,
    call_id: String,
    tool_name: String,
    arguments: JsonObject,
    parent: Option<ParentCallRef>,
    ctx: &'a dyn ToolWrapContext,
    output: ToolExecutionOutput,
    invoke_outcome: ToolInvokeOutcome,
}

async fn build_executed_payload(
    session: &Session,
    input: ExecutedPayloadInput<'_>,
) -> Result<ToolResultPayload, SessionError> {
    let ToolExecutionOutput::Result {
        output: explicit_output,
        structured_output,
        details: explicit_details,
        diagnostics: returned_diags,
        usage,
        is_error,
        control,
    } = input.output
    else {
        return Err(SessionError::InvalidTaskState {
            detail: "expected ToolExecutionOutput::Result".to_owned(),
        });
    };
    let fallback = read_slot_fallback(session, input.cid, input.tid).await?;
    let mut diagnostics = fallback.diagnostics;
    let use_retained = explicit_output.is_none();
    let output_blocks = resolve_output_blocks(explicit_output, input.ctx, &mut diagnostics);
    diagnostics.extend(returned_diags);
    Ok(ToolResultPayload {
        call_id: input.call_id,
        tool_name: input.tool_name,
        arguments: input.arguments,
        parent: input.parent,
        output: output_blocks,
        structured_output,
        details: explicit_details.or(fallback.details),
        diagnostics,
        usage,
        control,
        settlement: ToolTaskSettlement::from_execution(input.invoke_outcome, is_error),
        skip_after_tool: false,
        dropped_bytes: if use_retained {
            fallback.dropped_bytes
        } else {
            0
        },
        dropped_lines: if use_retained {
            fallback.dropped_lines
        } else {
            0
        },
    })
}

struct InterruptedToolInput<'a> {
    task: &'a TaskRecord,
    input: &'a ParsedToolInput,
    resolved: &'a ResolvedAgent,
    tool: &'a Arc<ResolvedTool>,
    tool_name: String,
    args: JsonObject,
    wake: Option<WakeReason>,
    tool_cp: Option<JsonValue>,
}

async fn handle_interrupted_tool(
    handler: &ToolTaskHandler,
    ctx: InterruptedToolInput<'_>,
    runtime: &TaskRuntime,
) -> Result<(), SessionError> {
    let cid = ctx.task.conversation_id;
    let tid = ctx.task.id;
    let call_id = ctx.input.call_id().to_owned();
    let parent = ctx.input.parent();
    let descriptor = ctx.tool.descriptor();
    if ctx.wake.is_some() {
        let cancel_ctx = handler.extensions.tool_context(
            runtime,
            ToolContextOptions {
                call_id: call_id.clone(),
                wake: None,
                checkpoint: ctx.tool_cp,
                caller_is_unsafe: descriptor.replay_policy != ReplayPolicy::Safe,
                allow_nested_tools: false,
                parent: parent.clone(),
                output_limits: descriptor.output_limits,
                progress: ctx.input.nested().map(|n| n.progress),
                is_root_conversation: None,
            },
        );
        if let Err(err) = ctx.tool.cancel(&ctx.args, &*cancel_ctx).await {
            handler.reporter.emit_extension_error(
                Some(cid),
                Some(tid),
                None,
                format!(
                    "tool `{}` cancel hook failed on interruption: {err}",
                    ctx.tool_name
                ),
            );
        }
    }
    commit_tool_result(
        handler,
        ctx.task,
        ctx.input,
        ctx.resolved,
        Some(ctx.tool),
        interrupted_tool_payload(call_id, ctx.tool_name, ctx.args, parent),
        runtime,
    )
    .await
}

async fn resolve_agent_for_tool(
    handler: &ToolTaskHandler,
    cid: ConversationId,
) -> Result<ResolvedAgent, SessionError> {
    let agent: AgentState = read_doc_typed(&handler.session, cid, DOC_AGENT).await?;
    let ceiling =
        crate::shared::doc_ops::resolve_agent_ceiling_session(&handler.session, cid).await?;
    Ok(handler
        .extensions
        .resolve_agent_with_ceiling(&agent, ceiling.as_ref()))
}

pub(super) async fn execute_committed_intent(
    handler: &ToolTaskHandler,
    task: &TaskRecord,
    intent: CommittedToolIntent,
    runtime: &TaskRuntime,
) -> Result<(), SessionError> {
    let CommittedToolIntent {
        tool_name,
        args,
        intent_safe,
        wake,
        checkpoint: tool_cp,
    } = intent;
    let cid = task.conversation_id;
    let tid = task.id;
    let input = ParsedToolInput::parse(&task.input)?;
    let call_id = input.call_id().to_owned();
    let parent = input.parent();
    let resolved = resolve_agent_for_tool(handler, cid).await?;

    let Some(tool) = resolve_tool_handler(&resolved, &input, &tool_name) else {
        let payload = ToolResultPayload::error_with_code(
            call_id,
            tool_name.clone(),
            args,
            parent,
            "tool_unavailable",
            format!("Tool `{tool_name}` is no longer available"),
        );
        return commit_tool_result(handler, task, &input, &resolved, None, payload, runtime).await;
    };

    let descriptor = tool.descriptor();
    let current_safe = descriptor.replay_policy == ReplayPolicy::Safe;
    if task.restarts > 0 && !(intent_safe && current_safe) {
        return handle_interrupted_tool(
            handler,
            InterruptedToolInput {
                task,
                input: &input,
                resolved: &resolved,
                tool: &tool,
                tool_name,
                args,
                wake,
                tool_cp,
            },
            runtime,
        )
        .await;
    }

    let limits = ResolvedOutputLimits::from_descriptor(Some(descriptor));
    let is_root = crate::shared::doc_ops::is_root_conversation(&handler.session, cid)
        .await
        .unwrap_or(true);
    let ctx = handler.extensions.tool_context(
        runtime,
        ToolContextOptions {
            call_id: call_id.clone(),
            wake,
            checkpoint: tool_cp,
            caller_is_unsafe: !current_safe,
            allow_nested_tools: true,
            parent: parent.clone(),
            output_limits: Some(limits.to_tool_output_limits()),
            progress: input.nested().map(|n| n.progress),
            is_root_conversation: Some(is_root),
        },
    );

    let mut pin_guard = handler.pin_tool_guard(tid, Arc::clone(&tool));
    let (output, invoke_outcome) = invoke_tool_handler(&tool, &args, &*ctx, runtime).await?;
    let (result_out, invoke_outcome) = match output {
        ToolExecutionOutput::Park(ticket) => match ticket.into_park_for_call(&call_id) {
            Ok(park) => {
                commit_tool_park(cid, tid, tool_name, args, park, runtime).await?;
                pin_guard.retain();
                return Ok(());
            }
            Err(err) => invalid_park_ticket_output(handler, cid, tid, &call_id, &err),
        },
        result_out @ ToolExecutionOutput::Result { .. } => (result_out, invoke_outcome),
    };
    let payload_in = ExecutedPayloadInput {
        cid,
        tid,
        call_id,
        tool_name,
        arguments: args,
        parent,
        ctx: &*ctx,
        output: result_out,
        invoke_outcome,
    };
    let payload = build_executed_payload(&handler.session, payload_in).await?;
    commit_tool_result(
        handler,
        task,
        &input,
        &resolved,
        Some(&tool),
        payload,
        runtime,
    )
    .await
}
