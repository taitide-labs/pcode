use pcode_delta::{JsonObject, JsonValue};
use pcode_durable_engine::{
    CommitOptions, ConversationId, DocumentAddress, DocumentScopeKey, DocumentScopeKind,
    DocumentSpec, EntryDraft, EntryId, NextTaskState, SessionError, TaskId, TaskOutcome,
    TaskOutcomeError, TaskRecord, TaskRuntime, WriteTx,
};
use pcode_extension::{
    AfterToolInput, NestedToolExecutionResult, ParentCallRef, ToolControl, ToolDiagnostic,
    ToolHookCall, ToolSubjectOutcome,
};
use pcode_harness_domain::{
    DOC_NESTED_CALL, ENTRY_TOOL_RESULT, LiveState, ModelMessage, ModelUsage,
    ToolResultContentBlock, ToolResultMessage, ToolSlotStatus, ToolTaskResult, live_doc_spec,
};
use serde_json::json;
use std::sync::Arc;

use crate::shared::doc_ops::{mutate_doc_in_tx, record_tool_usage_in_tx};
use crate::shared::model_types::{ResolvedAgent, ResolvedTool, ToolContextOptions};

use super::ToolTaskHandler;
use super::input::{NestedToolInput, ParsedToolInput};
use super::output::{
    ResolvedOutputLimits, bound_content_blocks, default_structured_output_from_blocks,
};

const MAX_SUBJECT_JSON_CHARS: usize = 1_024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ToolInvokeOutcome {
    Returned,
    Failed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ToolTaskSettlement {
    Completed { is_error: bool },
    Failed { is_error: bool },
    Aborted,
}

impl ToolTaskSettlement {
    pub(super) const fn from_execution(outcome: ToolInvokeOutcome, is_error: bool) -> Self {
        match outcome {
            ToolInvokeOutcome::Failed => Self::Failed { is_error },
            ToolInvokeOutcome::Returned => Self::Completed { is_error },
        }
    }

    pub(super) const fn is_error(self) -> bool {
        match self {
            Self::Completed { is_error } | Self::Failed { is_error } => is_error,
            Self::Aborted => true,
        }
    }

    const fn set_is_error(&mut self, next: bool) {
        match self {
            Self::Completed { is_error } | Self::Failed { is_error } => *is_error = next,
            Self::Aborted => {}
        }
    }
}

pub(super) struct ToolResultPayload {
    pub(super) call_id: String,
    pub(super) tool_name: String,
    pub(super) arguments: JsonObject,
    pub(super) parent: Option<ParentCallRef>,
    pub(super) output: Vec<ToolResultContentBlock>,
    pub(super) structured_output: Option<JsonValue>,
    pub(super) details: Option<JsonValue>,
    pub(super) diagnostics: Vec<ToolDiagnostic>,
    pub(super) usage: Option<ModelUsage>,
    pub(super) control: ToolControl,
    pub(super) settlement: ToolTaskSettlement,
    pub(super) skip_after_tool: bool,
    pub(super) dropped_bytes: usize,
    pub(super) dropped_lines: usize,
}

impl ToolResultPayload {
    pub(super) fn error_with_code(
        call_id: String,
        tool_name: String,
        arguments: JsonObject,
        parent: Option<ParentCallRef>,
        code: &str,
        message: String,
    ) -> Self {
        Self {
            call_id,
            tool_name,
            arguments,
            parent,
            output: vec![ToolResultContentBlock::text(message.clone())],
            structured_output: None,
            details: None,
            diagnostics: vec![ToolDiagnostic::error(message, Some(code.to_owned()))],
            usage: None,
            control: ToolControl::default(),
            settlement: ToolTaskSettlement::Completed { is_error: true },
            skip_after_tool: false,
            dropped_bytes: 0,
            dropped_lines: 0,
        }
    }
}

pub fn update_slot_status_in_tx(
    w: &mut WriteTx<'_>,
    cid: ConversationId,
    task_id: TaskId,
    status: ToolSlotStatus,
    result_entry_id: Option<EntryId>,
    clear_output: bool,
) -> Result<(), SessionError> {
    mutate_doc_in_tx::<LiveState, _, _>(w, cid, &live_doc_spec(), |live| {
        for slot in live.tools.iter_mut().chain(live.nested_tools.iter_mut()) {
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

fn validate_structured_output(
    handler: &ToolTaskHandler,
    task: &TaskRecord,
    tool: &ResolvedTool,
    is_nested: bool,
    payload: &mut ToolResultPayload,
) {
    let descriptor = tool.descriptor();
    let err_msg = match (
        tool.structured_output_validator(),
        payload.structured_output.as_ref(),
    ) {
        (None, Some(_)) => Some(format!(
            "tool `{}` returned structured_output without declaring structured_output_schema",
            descriptor.name
        )),
        (Some(_), None) if !payload.settlement.is_error() => Some(format!(
            "tool `{}` declared structured_output_schema but returned no structured_output",
            descriptor.name
        )),
        (Some(_), Some(val)) => tool.validate_structured_output(val).err().map(|err| {
            format!(
                "tool `{}` structured_output failed schema validation: {err}",
                descriptor.name
            )
        }),
        (None | Some(_), None) => None,
    };

    if let Some(msg) = err_msg {
        payload.structured_output = None;
        if is_nested {
            payload.settlement.set_is_error(true);
            payload.diagnostics.push(ToolDiagnostic::error(
                msg,
                Some("invalid_structured_output".to_owned()),
            ));
        } else {
            handler.reporter.emit_extension_error(
                Some(task.conversation_id),
                Some(task.id),
                None,
                msg,
            );
        }
    }
}

async fn run_after_tool_hooks(
    handler: &ToolTaskHandler,
    resolved: &ResolvedAgent,
    payload: &mut ToolResultPayload,
    runtime: &TaskRuntime,
) {
    if payload.skip_after_tool {
        return;
    }
    let is_root =
        crate::shared::doc_ops::is_root_conversation(&handler.session, runtime.conversation_id())
            .await
            .unwrap_or(true);
    let hook_ctx = handler.extensions.tool_context(
        runtime,
        ToolContextOptions {
            call_id: payload.call_id.clone(),
            parent: payload.parent.clone(),
            is_root_conversation: Some(is_root),
            ..ToolContextOptions::default()
        },
    );
    let call = ToolHookCall {
        id: payload.call_id.clone(),
        name: payload.tool_name.clone(),
        arguments: payload.arguments.clone(),
        parent: payload.parent.clone(),
    };
    for hook in &resolved.hooks {
        let hook_in = AfterToolInput {
            output: payload.output.clone(),
            structured_output: payload.structured_output.clone(),
            details: payload.details.clone(),
            diagnostics: payload.diagnostics.clone(),
            usage: payload.usage,
            is_error: payload.settlement.is_error(),
            control: payload.control.clone(),
        };
        match hook.after_tool(&call, &hook_in, &*hook_ctx).await {
            Ok(Some(dec)) => {
                if let Some(out) = dec.output {
                    payload.output = out;
                }
                if let Some(so) = dec.structured_output {
                    payload.structured_output = Some(so);
                }
                if let Some(d) = dec.details {
                    payload.details = Some(d);
                }
                if let Some(diags) = dec.diagnostics {
                    payload.diagnostics = diags;
                }
                if let Some(is_err) = dec.is_error {
                    payload.settlement.set_is_error(is_err);
                }
                if let Some(ctrl) = dec.control {
                    payload.control = ctrl;
                }
            }
            Ok(None) => {}
            Err(err) => handler.reporter.emit_extension_error(
                Some(runtime.conversation_id()),
                Some(runtime.task_id()),
                None,
                format!("after_tool hook failed: {err}"),
            ),
        }
    }
}

fn compute_nested_subject(
    handler: &ToolTaskHandler,
    task: &TaskRecord,
    tool: Option<&Arc<ResolvedTool>>,
    payload: &mut ToolResultPayload,
) -> Option<JsonObject> {
    let tool = tool?;
    let outcome = (!payload.settlement.is_error()
        && matches!(payload.settlement, ToolTaskSettlement::Completed { .. }))
    .then(|| ToolSubjectOutcome {
        structured_output: payload.structured_output.clone(),
        details: payload.details.clone(),
    });
    let candidate = tool.subject(&payload.arguments, outcome.as_ref())?;
    let serialized_len = serde_json::to_string(&candidate).map_or(usize::MAX, |s| s.len());
    if serialized_len <= MAX_SUBJECT_JSON_CHARS {
        return Some(candidate);
    }
    let msg = format!(
        "tool `{}` subject exceeded {} characters ({serialized_len}); dropped",
        payload.tool_name, MAX_SUBJECT_JSON_CHARS
    );
    payload.diagnostics.push(ToolDiagnostic::warn(
        msg.clone(),
        Some("subject_dropped".to_owned()),
    ));
    handler
        .reporter
        .emit_extension_error(Some(task.conversation_id), Some(task.id), None, msg);
    None
}

async fn commit_nested_result(
    handler: &ToolTaskHandler,
    task: &TaskRecord,
    nested: &NestedToolInput,
    tool: Option<&Arc<ResolvedTool>>,
    mut payload: ToolResultPayload,
    runtime: &TaskRuntime,
) -> Result<(), SessionError> {
    let cid = task.conversation_id;
    let tid = task.id;
    let duration_ms = task.started_at.map(|s| runtime.now_ms().saturating_sub(s));
    let has_schema = tool.is_some_and(|t| t.structured_output_validator().is_some());
    if !has_schema && payload.structured_output.is_none() && !payload.settlement.is_error() {
        payload.structured_output = Some(default_structured_output_from_blocks(&payload.output));
    }
    let subject = compute_nested_subject(handler, task, tool, &mut payload);
    let usage = payload.usage;
    let tool_name = payload.tool_name.clone();
    let is_error = payload.settlement.is_error();
    let err_summary = payload
        .output
        .iter()
        .filter_map(ToolResultContentBlock::as_text)
        .collect::<Vec<_>>()
        .join("\n");
    let nested_res = NestedToolExecutionResult {
        task_id: tid,
        structured: has_schema,
        structured_output: payload.structured_output,
        is_error,
        error_text: is_error.then(|| err_summary.clone()),
        details: payload.details,
        diagnostics: payload.diagnostics,
        usage,
        subject,
        duration_ms,
    };
    let result_val = serde_json::to_value(&nested_res).unwrap_or_else(|_| json!({}));
    let parent_tid = nested.parent.task_id;
    let nested_key = nested.nested_key.clone();
    let settlement = payload.settlement;

    runtime
        .commit(CommitOptions::default(), move |w, _cur| {
            update_slot_status_in_tx(w, cid, tid, ToolSlotStatus::Done, None, false)?;
            if let Some(tool_usage) = usage {
                record_tool_usage_in_tx(w, cid, &tool_name, tool_usage)?;
            }
            if !nested_key.is_empty() {
                let addr = DocumentAddress::try_new(
                    DOC_NESTED_CALL,
                    DocumentScopeKey::Task(parent_tid),
                    Some(nested_key.into()),
                )?;
                if let Some(doc_id) = w.find_doc_id(&addr)? {
                    let spec = DocumentSpec {
                        kind: DOC_NESTED_CALL.to_owned(),
                        version: 1,
                        scope_kind: DocumentScopeKind::Task,
                        initial: JsonObject::new(),
                        checkpoint_when: Arc::new(|_, _, info| info.deltas_since_base >= 8),
                    };
                    let val_clone = result_val.clone();
                    w.change_doc(doc_id, &spec, move |c| {
                        if let Some(obj) = c.state_mut().as_object_mut() {
                            obj.insert("result".to_owned(), val_clone);
                        }
                        Ok(())
                    })?;
                }
            }
            let outcome = match settlement {
                ToolTaskSettlement::Aborted => TaskOutcome::Aborted {
                    reason: Some("aborted".to_owned()),
                    result: Some(result_val),
                },
                ToolTaskSettlement::Failed { .. } => TaskOutcome::Failed {
                    error: TaskOutcomeError {
                        message: err_summary,
                        detail: None,
                    },
                    result: Some(result_val),
                },
                ToolTaskSettlement::Completed { .. } => {
                    TaskOutcome::Completed { result: result_val }
                }
            };
            Ok(Some(NextTaskState::Terminal { outcome }))
        })
        .await
}

pub(super) async fn commit_tool_result(
    handler: &ToolTaskHandler,
    task: &TaskRecord,
    input: &ParsedToolInput,
    resolved: &ResolvedAgent,
    tool: Option<&Arc<ResolvedTool>>,
    mut payload: ToolResultPayload,
    runtime: &TaskRuntime,
) -> Result<(), SessionError> {
    let limits = ResolvedOutputLimits::from_descriptor(tool.map(|t| t.descriptor()));

    run_after_tool_hooks(handler, resolved, &mut payload, runtime).await;

    let (bounded_blocks, dropped_bytes, dropped_lines) =
        bound_content_blocks(payload.output, limits);
    payload.output = bounded_blocks;
    payload.dropped_bytes = payload.dropped_bytes.saturating_add(dropped_bytes);
    payload.dropped_lines = payload.dropped_lines.saturating_add(dropped_lines);
    if dropped_bytes > 0 || dropped_lines > 0 {
        payload.diagnostics.push(ToolDiagnostic::warn(
            format!("output truncated: {dropped_lines} lines, {dropped_bytes} bytes dropped"),
            Some("output_truncated".to_owned()),
        ));
    }

    if let Some(resolved_tool) = tool {
        validate_structured_output(
            handler,
            task,
            resolved_tool,
            input.nested().is_some(),
            &mut payload,
        );
    }

    let result = if let Some(nested) = input.nested() {
        commit_nested_result(handler, task, nested, tool, payload, runtime).await
    } else {
        commit_model_tool_result(task, payload, runtime).await
    };
    handler.unpin_tool(task.id);
    result
}

async fn commit_model_tool_result(
    task: &TaskRecord,
    payload: ToolResultPayload,
    runtime: &TaskRuntime,
) -> Result<(), SessionError> {
    let cid = task.conversation_id;
    let tid = task.id;
    let duration_ms = task.started_at.map(|s| runtime.now_ms().saturating_sub(s));
    let diag_values: Vec<JsonValue> = payload
        .diagnostics
        .iter()
        .filter_map(|d| serde_json::to_value(d).ok())
        .collect();
    let error_text = payload
        .output
        .iter()
        .filter_map(ToolResultContentBlock::as_text)
        .collect::<Vec<_>>()
        .join("\n");

    runtime
        .commit(CommitOptions::default(), move |w, _cur| {
            let tool_name = payload.tool_name.clone();
            let usage = payload.usage;
            let msg = ModelMessage::ToolResult(ToolResultMessage {
                tool_call_id: payload.call_id,
                tool_name: tool_name.clone(),
                content: payload.output,
                details: payload.details.clone(),
                usage,
                is_error: payload.settlement.is_error(),
                duration_ms,
            });
            let entry_data =
                build_tool_result_entry_data(payload.details.clone(), &diag_values, duration_ms);
            let eid = w.append_entry(
                cid,
                EntryDraft {
                    kind: ENTRY_TOOL_RESULT.to_owned(),
                    model: Some(vec![msg]),
                    data: entry_data,
                    head: None,
                    edits: Vec::new(),
                    by_task_id: Some(tid),
                },
            )?;
            if let Some(tool_usage) = usage {
                record_tool_usage_in_tx(w, cid, &tool_name, tool_usage)?;
            }
            mutate_doc_in_tx::<LiveState, _, _>(w, cid, &live_doc_spec(), |live| {
                for slot in &mut live.tools {
                    if slot.task_id == Some(tid) {
                        slot.status = ToolSlotStatus::Done;
                        slot.result_entry_id = Some(eid);
                        slot.details.clone_from(&payload.details);
                        slot.dropped_bytes = payload.dropped_bytes;
                        slot.dropped_lines = payload.dropped_lines;
                        slot.duration_ms = duration_ms;
                        slot.diagnostics.clone_from(&diag_values);
                    }
                }
                Ok(())
            })?;

            let result_val = serde_json::to_value(ToolTaskResult {
                entry_id: eid,
                control: payload.control,
            })
            .unwrap_or_else(|_| json!({ "entryId": eid.get() }));

            let outcome = match payload.settlement {
                ToolTaskSettlement::Aborted => TaskOutcome::Aborted {
                    reason: Some("aborted".to_owned()),
                    result: Some(result_val),
                },
                ToolTaskSettlement::Failed { .. } => TaskOutcome::Failed {
                    error: TaskOutcomeError {
                        message: error_text,
                        detail: None,
                    },
                    result: Some(result_val),
                },
                ToolTaskSettlement::Completed { .. } => {
                    TaskOutcome::Completed { result: result_val }
                }
            };
            Ok(Some(NextTaskState::Terminal { outcome }))
        })
        .await
}

fn build_tool_result_entry_data(
    details: Option<JsonValue>,
    diagnostics: &[JsonValue],
    duration_ms: Option<u64>,
) -> Option<JsonValue> {
    if details.is_none() && diagnostics.is_empty() && duration_ms.is_none() {
        return None;
    }
    let mut obj = JsonObject::new();
    if let Some(d) = details {
        obj.insert("details".to_owned(), d);
    }
    if !diagnostics.is_empty() {
        obj.insert(
            "diagnostics".to_owned(),
            JsonValue::Array(diagnostics.to_vec()),
        );
    }
    if let Some(ms) = duration_ms {
        obj.insert("durationMs".to_owned(), json!(ms));
    }
    Some(JsonValue::Object(obj))
}
