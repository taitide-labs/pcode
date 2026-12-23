use pcode_delta::{JsonObject, JsonValue};
use pcode_durable_engine::{
    CommitOptions, ConversationId, DocumentAddress, DocumentScopeKey, EntryDraft, EntryId,
    NextTaskState, SessionError, TaskId, TaskOutcome, TaskOutcomeError, TaskRecord, WakeReason,
    WriteTx,
};
use pcode_extension::{
    AfterToolInput, NestedToolExecutionResult, ReplayPolicy, ToolControl, ToolExecutionContext,
    ToolExecutionOutput, ToolPark,
};
use pcode_harness_domain::{
    DOC_AGENT, DOC_NESTED_CALL, ENTRY_TOOL_RESULT, LiveState, ModelMessage, ToolCheckpoint,
    ToolSlotStatus, ToolTaskInput, ToolTaskResult, live_doc_spec,
};
use pcode_harness_public::AgentState;

use pcode_durable_engine::TaskRuntime;
use serde_json::json;
use std::sync::Arc;

use crate::shared::doc_ops::{mutate_doc_in_tx, read_doc_typed};
use crate::{ResolvedAgent, ToolContextOptions};

use super::ToolTaskHandler;

const MAX_OUTPUT_BYTES: usize = 50 * 1_024;
const MAX_OUTPUT_LINES: usize = 2_000;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub(super) enum ToolArgumentError {
    #[error("invalid_arguments: missing required field `{field}`")]
    MissingRequired { field: String },
    #[error("invalid_arguments: field `{field}` expected type `{expected}`")]
    TypeMismatch { field: String, expected: String },
}

pub(super) fn validate_arguments_against_schema(
    args: &JsonObject,
    schema: &JsonValue,
) -> Result<(), ToolArgumentError> {
    if let Some(required) = schema.get("required").and_then(JsonValue::as_array) {
        for req_key in required {
            if let Some(name) = req_key.as_str()
                && !args.contains_key(name)
            {
                return Err(ToolArgumentError::MissingRequired {
                    field: name.to_owned(),
                });
            }
        }
    }
    if let Some(props) = schema.get("properties").and_then(JsonValue::as_object) {
        for (key, prop_schema) in props {
            let Some(val) = args.get(key) else {
                continue;
            };
            if let Some(expected) = prop_schema.get("type").and_then(JsonValue::as_str) {
                let ok = match expected {
                    "string" => val.is_string(),
                    "number" => val.is_number(),
                    "integer" => val.is_i64() || val.is_u64(),
                    "boolean" => val.is_boolean(),
                    "array" => val.is_array(),
                    "object" => val.is_object(),
                    "null" => val.is_null(),
                    _ => true,
                };
                if !ok {
                    return Err(ToolArgumentError::TypeMismatch {
                        field: key.clone(),
                        expected: expected.to_owned(),
                    });
                }
            }
        }
    }
    Ok(())
}

fn truncate_output(content: String) -> (String, usize, usize, Vec<JsonValue>) {
    let original_bytes = content.len();
    let mut diagnostics = Vec::new();
    let lines: Vec<&str> = content.lines().collect();
    let (mut kept, dropped_lines) = if lines.len() > MAX_OUTPUT_LINES {
        let dropped = lines.len().saturating_sub(MAX_OUTPUT_LINES);
        let head = lines
            .get(..MAX_OUTPUT_LINES)
            .map_or_default(|slice| slice.join("\n"));
        (head, dropped)
    } else {
        (content, 0)
    };

    if kept.len() > MAX_OUTPUT_BYTES {
        let mut cut = MAX_OUTPUT_BYTES;
        while cut > 0 && !kept.is_char_boundary(cut) {
            cut = cut.saturating_sub(1);
        }
        kept.truncate(cut);
    }
    let dropped_bytes = original_bytes.saturating_sub(kept.len());

    if dropped_bytes > 0 || dropped_lines > 0 {
        diagnostics.push(json!({
            "severity": "warn",
            "code": "output_truncated",
            "droppedBytes": dropped_bytes,
            "droppedLines": dropped_lines,
        }));
    }
    (kept, dropped_bytes, dropped_lines, diagnostics)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ToolInvokeOutcome {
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
    const fn from_execution(outcome: ToolInvokeOutcome, is_error: bool) -> Self {
        match outcome {
            ToolInvokeOutcome::Failed => Self::Failed { is_error },
            ToolInvokeOutcome::Returned => Self::Completed { is_error },
        }
    }

    const fn is_error(self) -> bool {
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

    const fn runs_after_tool_hooks(self) -> bool {
        !matches!(self, Self::Aborted)
    }
}

pub(super) struct ToolResultPayload {
    pub(super) call_id: String,
    pub(super) tool_name: String,
    pub(super) content: String,
    pub(super) details: Option<JsonValue>,
    pub(super) control: ToolControl,
    pub(super) settlement: ToolTaskSettlement,
    pub(super) diagnostics: Vec<JsonValue>,
    pub(super) dropped_bytes: usize,
    pub(super) dropped_lines: usize,
}

impl ToolResultPayload {
    pub(super) fn error(call_id: String, tool_name: String, content: String) -> Self {
        Self {
            call_id,
            tool_name,
            content,
            details: None,
            control: ToolControl::default(),
            settlement: ToolTaskSettlement::Completed { is_error: true },
            diagnostics: Vec::new(),
            dropped_bytes: 0,
            dropped_lines: 0,
        }
    }
}

pub(super) fn update_slot_status_in_tx(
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

fn parse_tool_call_meta(task: &TaskRecord) -> Result<(bool, String), SessionError> {
    let nested = task
        .input
        .get("nested")
        .and_then(JsonValue::as_bool)
        .unwrap_or(false);
    let call_id = if nested {
        task.input
            .get("callId")
            .and_then(JsonValue::as_str)
            .unwrap_or("nested")
            .to_owned()
    } else {
        ToolTaskInput::from_json(&task.input)?.call_id
    };
    Ok((nested, call_id))
}

async fn invoke_tool_handler(
    tool: &Arc<dyn pcode_extension::ToolHandler>,
    args: &JsonObject,
    ctx: &dyn ToolExecutionContext,
) -> (ToolExecutionOutput, ToolInvokeOutcome) {
    match tool.execute(args, ctx).await {
        Ok(out) => (out, ToolInvokeOutcome::Returned),
        Err(err) => (
            ToolExecutionOutput::Result {
                content: err.to_string(),
                details: None,
                is_error: true,
                control: ToolControl::default(),
            },
            ToolInvokeOutcome::Failed,
        ),
    }
}

fn interrupted_tool_payload(call_id: String, tool_name: String) -> ToolResultPayload {
    ToolResultPayload {
        call_id,
        tool_name,
        content: "Tool interrupted by host restart (tool_interrupted); not replayed because replay_policy is Unsafe".to_owned(),
        details: Some(json!({ "interrupted": true })),
        control: ToolControl::default(),
        settlement: ToolTaskSettlement::Failed { is_error: true },
        diagnostics: vec![json!({ "severity": "error", "code": "tool_interrupted" })],
        dropped_bytes: 0,
        dropped_lines: 0,
    }
}

pub(super) struct CommittedToolIntent {
    pub(super) tool_name: String,
    pub(super) args: JsonObject,
    pub(super) intent_safe: bool,
    pub(super) wake: Option<WakeReason>,
    pub(super) checkpoint: Option<JsonValue>,
}

struct NestedToolSettlement {
    content: String,
    details: Option<JsonValue>,
    is_error: bool,
    task_failed: bool,
    diagnostics: Vec<JsonValue>,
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
    let (nested, call_id) = parse_tool_call_meta(task)?;
    let agent: AgentState = read_doc_typed(&handler.session, cid, DOC_AGENT).await?;
    let resolved = handler.extensions.resolve_agent(&agent);
    let tool_opt = if nested {
        resolved.callable.get(&tool_name).cloned()
    } else {
        resolved.tools.get(&tool_name).cloned()
    };
    let Some(tool) = tool_opt else {
        return commit_tool_result(
            handler,
            task,
            &resolved,
            ToolResultPayload::error(
                call_id,
                tool_name.clone(),
                format!("Tool `{tool_name}` is no longer available"),
            ),
            runtime,
        )
        .await;
    };

    let current_safe = tool.descriptor().replay_policy == ReplayPolicy::Safe;
    if task.restarts > 0 && !(intent_safe && current_safe) {
        return commit_tool_result(
            handler,
            task,
            &resolved,
            interrupted_tool_payload(call_id, tool_name),
            runtime,
        )
        .await;
    }

    let ctx = handler.extensions.tool_context(
        runtime,
        ToolContextOptions {
            call_id: call_id.clone(),
            wake,
            checkpoint: tool_cp,
            caller_is_unsafe: !current_safe,
            allow_nested_tools: true,
        },
    );

    let (output, invoke_outcome) = invoke_tool_handler(&tool, &args, &*ctx).await;

    match output {
        ToolExecutionOutput::Result {
            content,
            details,
            is_error,
            control,
        } => {
            let (truncated, dropped_bytes, dropped_lines, diagnostics) = truncate_output(content);
            if nested {
                return commit_nested_tool_result(
                    task,
                    &tool,
                    &args,
                    NestedToolSettlement {
                        content: truncated,
                        details,
                        is_error,
                        task_failed: matches!(invoke_outcome, ToolInvokeOutcome::Failed),
                        diagnostics,
                    },
                    runtime,
                )
                .await;
            }
            let payload = ToolResultPayload {
                call_id,
                tool_name,
                content: truncated,
                details,
                control,
                settlement: ToolTaskSettlement::from_execution(invoke_outcome, is_error),
                diagnostics,
                dropped_bytes,
                dropped_lines,
            };
            commit_tool_result(handler, task, &resolved, payload, runtime).await
        }
        ToolExecutionOutput::Park(park) => {
            commit_tool_park(cid, tid, tool_name, args, park, runtime).await
        }
    }
}

async fn commit_nested_tool_result(
    task: &TaskRecord,
    tool: &Arc<dyn pcode_extension::ToolHandler>,
    args: &JsonObject,
    settlement: NestedToolSettlement,
    runtime: &TaskRuntime,
) -> Result<(), SessionError> {
    let NestedToolSettlement {
        content,
        details,
        is_error,
        task_failed,
        mut diagnostics,
    } = settlement;
    let cid = task.conversation_id;
    let tid = task.id;
    let duration_ms = task.started_at.map(|s| runtime.now_ms().saturating_sub(s));
    let subject = tool.subject(args, Some(&content)).and_then(|val| {
        if serde_json::to_string(&val).is_ok_and(|s| s.len() <= 1_024) {
            Some(val)
        } else {
            diagnostics.push(json!({ "severity": "warn", "code": "subject_dropped" }));
            None
        }
    });
    let nested_res = NestedToolExecutionResult {
        task_id: tid,
        content: content.clone(),
        is_error,
        details,
        subject,
        duration_ms,
        diagnostics,
    };
    let result_val = serde_json::to_value(&nested_res).unwrap_or_else(|_| json!({}));
    let parent_tid = task
        .input
        .get("parentTaskId")
        .and_then(JsonValue::as_u64)
        .and_then(TaskId::new);
    let nested_key = task
        .input
        .get("nestedKey")
        .and_then(JsonValue::as_str)
        .map(str::to_owned);

    runtime
        .commit(CommitOptions::default(), move |w, _cur| {
            update_slot_status_in_tx(w, cid, tid, ToolSlotStatus::Done, None, false)?;
            if let (Some(ptid), Some(key)) = (parent_tid, nested_key) {
                let addr = DocumentAddress {
                    kind: DOC_NESTED_CALL.to_owned(),
                    scope: DocumentScopeKey::Task(ptid),
                    key: Some(key),
                };
                if let Some(doc_id) = w.find_doc_id(&addr)? {
                    let spec = pcode_durable_engine::DocumentSpec {
                        kind: DOC_NESTED_CALL.to_owned(),
                        version: 1,
                        scope_kind: pcode_durable_engine::DocumentScopeKind::Task,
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
            let outcome = if task_failed {
                TaskOutcome::Failed {
                    error: TaskOutcomeError {
                        message: content,
                        detail: None,
                    },
                    result: Some(result_val),
                }
            } else {
                TaskOutcome::Completed { result: result_val }
            };
            Ok(Some(NextTaskState::Terminal { outcome }))
        })
        .await
}

pub(super) async fn commit_tool_result(
    handler: &ToolTaskHandler,
    task: &TaskRecord,
    resolved: &ResolvedAgent,
    mut payload: ToolResultPayload,
    runtime: &TaskRuntime,
) -> Result<(), SessionError> {
    if payload.settlement.runs_after_tool_hooks() {
        let hook_ctx = handler.extensions.tool_context(
            runtime,
            ToolContextOptions {
                call_id: payload.call_id.clone(),
                ..ToolContextOptions::default()
            },
        );
        for hook in &resolved.hooks {
            let hook_in = AfterToolInput {
                call_id: payload.call_id.clone(),
                tool_name: payload.tool_name.clone(),
                content: payload.content.clone(),
                details: payload.details.clone(),
                is_error: payload.settlement.is_error(),
            };
            if let Ok(Some(dec)) = hook.after_tool(&hook_in, &*hook_ctx).await {
                if let Some(c) = dec.content {
                    payload.content = c;
                }
                if let Some(d) = dec.details {
                    payload.details = Some(d);
                }
                if let Some(e) = dec.is_error {
                    payload.settlement.set_is_error(e);
                }
            }
        }
    }

    let cid = task.conversation_id;
    let tid = task.id;
    let duration_ms = task.started_at.map(|s| runtime.now_ms().saturating_sub(s));

    runtime
        .commit(CommitOptions::default(), move |w, _cur| {
            let msg = ModelMessage::ToolResult {
                call_id: payload.call_id,
                tool_name: payload.tool_name,
                content: payload.content.clone(),
                is_error: payload.settlement.is_error(),
            };
            let entry_data =
                build_tool_result_entry_data(payload.details, &payload.diagnostics, duration_ms);
            let eid = w.append_entry(
                cid,
                EntryDraft {
                    kind: ENTRY_TOOL_RESULT.to_owned(),
                    model: Some(vec![msg.to_json()]),
                    data: entry_data,
                    head: None,
                    edits: Vec::new(),
                    by_task_id: Some(tid),
                },
            )?;
            mutate_doc_in_tx::<LiveState, _, _>(w, cid, &live_doc_spec(), |live| {
                for slot in &mut live.tools {
                    if slot.task_id == Some(tid) {
                        slot.status = ToolSlotStatus::Done;
                        slot.result_entry_id = Some(eid);
                        slot.dropped_bytes = payload.dropped_bytes;
                        slot.dropped_lines = payload.dropped_lines;
                        slot.duration_ms = duration_ms;
                        slot.diagnostics.clone_from(&payload.diagnostics);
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
                        message: payload.content,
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
