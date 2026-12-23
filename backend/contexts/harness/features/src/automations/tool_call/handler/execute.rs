use pcode_delta::{JsonObject, JsonValue};
use pcode_durable_engine::{
    CommitOptions, ConversationId, DocumentAddress, DocumentScopeKey, DocumentScopeKind,
    DocumentSpec, EntryDraft, EntryId, NextTaskState, SessionError, TaskId, TaskOutcome,
    TaskOutcomeError, TaskRecord, TaskRuntime, WakeReason, WriteTx,
};
use pcode_extension::{
    AfterToolInput, NestedToolExecutionResult, OutputRetain, ParentCallRef, ReplayPolicy,
    ToolControl, ToolDescriptor, ToolDiagnostic, ToolExecutionContext, ToolExecutionOutput,
    ToolHandler, ToolHookCall, ToolOutputLimits, ToolPark, ToolSubjectOutcome,
};
use pcode_harness_domain::{
    DOC_AGENT, DOC_LIVE, DOC_NESTED_CALL, ENTRY_TOOL_RESULT, LiveState, ModelMessage, ModelUsage,
    ToolCheckpoint, ToolResultContentBlock, ToolResultMessage, ToolSlotStatus, ToolTaskResult,
    live_doc_spec,
};
use pcode_harness_public::AgentState;
use serde_json::json;
use std::sync::Arc;

use crate::shared::doc_ops::{
    encode_model_message, mutate_doc_in_tx, read_doc_typed, record_tool_usage_in_tx,
};
use crate::shared::model_types::{ResolvedAgent, ToolContextOptions};

use super::{NestedToolInput, ParsedToolInput, ToolTaskHandler};

const DEFAULT_MAX_OUTPUT_BYTES: usize = 50 * 1_024;
const DEFAULT_MAX_OUTPUT_LINES: usize = 2_000;
const MAX_SCHEMA_DEPTH: usize = 64;
const MAX_SUBJECT_JSON_CHARS: usize = 1_024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResolvedOutputLimits {
    pub max_bytes: usize,
    pub max_lines: usize,
    pub retain: OutputRetain,
}

impl Default for ResolvedOutputLimits {
    fn default() -> Self {
        Self {
            max_bytes: DEFAULT_MAX_OUTPUT_BYTES,
            max_lines: DEFAULT_MAX_OUTPUT_LINES,
            retain: OutputRetain::Tail,
        }
    }
}

impl ResolvedOutputLimits {
    #[must_use]
    pub fn from_descriptor(desc: Option<&ToolDescriptor>) -> Self {
        let Some(limits) = desc.and_then(|d| d.output_limits) else {
            return Self::default();
        };
        Self {
            max_bytes: limits.max_bytes.unwrap_or(DEFAULT_MAX_OUTPUT_BYTES),
            max_lines: limits.max_lines.unwrap_or(DEFAULT_MAX_OUTPUT_LINES),
            retain: limits.retain,
        }
    }

    #[must_use]
    pub const fn to_tool_output_limits(self) -> ToolOutputLimits {
        ToolOutputLimits {
            max_bytes: Some(self.max_bytes),
            max_lines: Some(self.max_lines),
            retain: self.retain,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TruncatedOutput {
    pub text: String,
    pub dropped_bytes: usize,
    pub dropped_lines: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ToolArgumentError {
    #[error("invalid_arguments: missing required field `{field}`")]
    MissingRequired { field: String },
    #[error("invalid_arguments: field `{field}` expected type `{expected}`")]
    TypeMismatch { field: String, expected: String },
    #[error("invalid_arguments: field `{field}` violates constraint: {detail}")]
    ConstraintViolation { field: String, detail: String },
}

fn value_matches_single_type(val: &JsonValue, expected: &str) -> bool {
    match expected {
        "string" => val.is_string(),
        "number" => val.is_number(),
        "integer" => val.is_i64() || val.is_u64(),
        "boolean" => val.is_boolean(),
        "array" => val.is_array(),
        "object" => val.is_object(),
        "null" => val.is_null(),
        _ => true,
    }
}

fn check_schema_type(
    field: &str,
    value: &JsonValue,
    schema: &JsonValue,
) -> Result<(), ToolArgumentError> {
    let Some(type_val) = schema.get("type") else {
        return Ok(());
    };
    if let Some(expected) = type_val.as_str() {
        if !value_matches_single_type(value, expected) {
            return Err(ToolArgumentError::TypeMismatch {
                field: field.to_owned(),
                expected: expected.to_owned(),
            });
        }
    } else if let Some(union_types) = type_val.as_array() {
        let mut expected_names = Vec::new();
        let mut matched = false;
        for entry in union_types {
            if let Some(name) = entry.as_str() {
                expected_names.push(name);
                if value_matches_single_type(value, name) {
                    matched = true;
                }
            }
        }
        if !expected_names.is_empty() && !matched {
            return Err(ToolArgumentError::TypeMismatch {
                field: field.to_owned(),
                expected: expected_names.join(" | "),
            });
        }
    }
    Ok(())
}

fn check_primitive_constraints(
    field: &str,
    value: &JsonValue,
    schema: &JsonValue,
) -> Result<(), ToolArgumentError> {
    if let Some(allowed) = schema.get("enum").and_then(JsonValue::as_array)
        && !allowed.iter().any(|item| item == value)
    {
        return Err(ToolArgumentError::ConstraintViolation {
            field: field.to_owned(),
            detail: "value not in enum".to_owned(),
        });
    }
    if let Some(expected_const) = schema.get("const")
        && value != expected_const
    {
        return Err(ToolArgumentError::ConstraintViolation {
            field: field.to_owned(),
            detail: "value does not match const".to_owned(),
        });
    }
    if let Some(s) = value.as_str() {
        let char_len = s.chars().count();
        if let Some(min_len) = schema
            .get("minLength")
            .and_then(JsonValue::as_u64)
            .and_then(|n| usize::try_from(n).ok())
            && char_len < min_len
        {
            return Err(ToolArgumentError::ConstraintViolation {
                field: field.to_owned(),
                detail: format!("string shorter than minLength {min_len}"),
            });
        }
        if let Some(max_len) = schema
            .get("maxLength")
            .and_then(JsonValue::as_u64)
            .and_then(|n| usize::try_from(n).ok())
            && char_len > max_len
        {
            return Err(ToolArgumentError::ConstraintViolation {
                field: field.to_owned(),
                detail: format!("string longer than maxLength {max_len}"),
            });
        }
    }
    if let Some(num) = value.as_f64() {
        if let Some(min) = schema.get("minimum").and_then(JsonValue::as_f64)
            && num < min
        {
            return Err(ToolArgumentError::ConstraintViolation {
                field: field.to_owned(),
                detail: format!("number below minimum {min}"),
            });
        }
        if let Some(max) = schema.get("maximum").and_then(JsonValue::as_f64)
            && num > max
        {
            return Err(ToolArgumentError::ConstraintViolation {
                field: field.to_owned(),
                detail: format!("number above maximum {max}"),
            });
        }
    }
    Ok(())
}

fn validate_value_inner(
    field: &str,
    value: &JsonValue,
    schema: &JsonValue,
    depth: usize,
) -> Result<(), ToolArgumentError> {
    if depth >= MAX_SCHEMA_DEPTH {
        return Ok(());
    }
    if let Some(flag) = schema.as_bool() {
        return if flag {
            Ok(())
        } else {
            Err(ToolArgumentError::ConstraintViolation {
                field: field.to_owned(),
                detail: "schema forbids any value".to_owned(),
            })
        };
    }
    if !schema.is_object() {
        return Ok(());
    }
    check_schema_type(field, value, schema)?;
    check_primitive_constraints(field, value, schema)?;

    if let Some(obj) = value.as_object() {
        validate_object_inner(field, obj, schema, depth)?;
    } else if let Some(arr) = value.as_array() {
        validate_array_inner(field, arr, schema, depth)?;
    }
    Ok(())
}

fn validate_object_inner(
    prefix: &str,
    obj: &JsonObject,
    schema: &JsonValue,
    depth: usize,
) -> Result<(), ToolArgumentError> {
    if let Some(required) = schema.get("required").and_then(JsonValue::as_array) {
        for req_key in required {
            if let Some(name) = req_key.as_str()
                && !obj.contains_key(name)
            {
                return Err(ToolArgumentError::MissingRequired {
                    field: name.to_owned(),
                });
            }
        }
    }
    let props = schema.get("properties").and_then(JsonValue::as_object);
    if schema.get("additionalProperties") == Some(&JsonValue::Bool(false)) {
        for key in obj.keys() {
            let declared = props.is_some_and(|p| p.contains_key(key));
            if !declared {
                let path = if prefix.is_empty() {
                    key.clone()
                } else {
                    format!("{prefix}.{key}")
                };
                return Err(ToolArgumentError::ConstraintViolation {
                    field: path,
                    detail: "additional property not allowed".to_owned(),
                });
            }
        }
    }
    if let Some(props_map) = props {
        for (key, prop_schema) in props_map {
            let Some(val) = obj.get(key) else {
                continue;
            };
            let child_field = if prefix.is_empty() {
                key.clone()
            } else {
                format!("{prefix}.{key}")
            };
            validate_value_inner(&child_field, val, prop_schema, depth.saturating_add(1))?;
        }
    }
    Ok(())
}

fn validate_array_inner(
    field: &str,
    arr: &[JsonValue],
    schema: &JsonValue,
    depth: usize,
) -> Result<(), ToolArgumentError> {
    if let Some(min_items) = schema
        .get("minItems")
        .and_then(JsonValue::as_u64)
        .and_then(|n| usize::try_from(n).ok())
        && arr.len() < min_items
    {
        return Err(ToolArgumentError::ConstraintViolation {
            field: field.to_owned(),
            detail: format!("array has fewer than minItems {min_items}"),
        });
    }
    if let Some(max_items) = schema
        .get("maxItems")
        .and_then(JsonValue::as_u64)
        .and_then(|n| usize::try_from(n).ok())
        && arr.len() > max_items
    {
        return Err(ToolArgumentError::ConstraintViolation {
            field: field.to_owned(),
            detail: format!("array exceeds maxItems {max_items}"),
        });
    }
    if let Some(item_schema) = schema.get("items") {
        for (idx, item) in arr.iter().enumerate() {
            let child_field = format!("{field}[{idx}]");
            validate_value_inner(&child_field, item, item_schema, depth.saturating_add(1))?;
        }
    }
    Ok(())
}

pub fn validate_value_against_schema(
    value: &JsonValue,
    schema: &JsonValue,
) -> Result<(), ToolArgumentError> {
    validate_value_inner("", value, schema, 0)
}

pub fn validate_arguments_against_schema(
    args: &JsonObject,
    schema: &JsonValue,
) -> Result<(), ToolArgumentError> {
    validate_object_inner("", args, schema, 0)
}

#[must_use]
pub fn truncate_output(content: &str, limits: ResolvedOutputLimits) -> TruncatedOutput {
    let original_bytes = content.len();
    let total_lines = content.lines().count();
    if original_bytes <= limits.max_bytes && total_lines <= limits.max_lines {
        return TruncatedOutput {
            text: content.to_owned(),
            dropped_bytes: 0,
            dropped_lines: 0,
        };
    }

    let mut kept = match limits.retain {
        OutputRetain::Head => {
            if total_lines > limits.max_lines {
                content
                    .lines()
                    .take(limits.max_lines)
                    .collect::<Vec<_>>()
                    .join("\n")
            } else {
                content.to_owned()
            }
        }
        OutputRetain::Tail => {
            if total_lines > limits.max_lines {
                let skip = total_lines.saturating_sub(limits.max_lines);
                content.lines().skip(skip).collect::<Vec<_>>().join("\n")
            } else {
                content.to_owned()
            }
        }
    };

    if kept.len() > limits.max_bytes {
        match limits.retain {
            OutputRetain::Head => {
                let mut cut = limits.max_bytes;
                while cut > 0 && !kept.is_char_boundary(cut) {
                    cut = cut.saturating_sub(1);
                }
                kept.truncate(cut);
            }
            OutputRetain::Tail => {
                let mut start = kept.len().saturating_sub(limits.max_bytes);
                while start < kept.len() && !kept.is_char_boundary(start) {
                    start = start.saturating_add(1);
                }
                let _removed = kept.drain(..start);
            }
        }
    }

    let dropped_bytes = original_bytes.saturating_sub(kept.len());
    let dropped_lines = total_lines.saturating_sub(kept.lines().count());
    TruncatedOutput {
        text: kept,
        dropped_bytes,
        dropped_lines,
    }
}

fn bound_content_blocks(
    blocks: Vec<ToolResultContentBlock>,
    limits: ResolvedOutputLimits,
) -> (Vec<ToolResultContentBlock>, usize, usize) {
    let mut joined = String::new();
    let mut first_text_idx = None;
    let mut last_text_idx = None;
    for (idx, block) in blocks.iter().enumerate() {
        if let Some(text) = block.as_text() {
            if first_text_idx.is_none() {
                first_text_idx = Some(idx);
            }
            last_text_idx = Some(idx);
            joined.push_str(text);
        }
    }
    let Some(keep_idx) = (match limits.retain {
        OutputRetain::Head => first_text_idx,
        OutputRetain::Tail => last_text_idx,
    }) else {
        return (blocks, 0, 0);
    };

    let trunc = truncate_output(&joined, limits);
    if trunc.dropped_bytes == 0 && trunc.dropped_lines == 0 {
        return (blocks, 0, 0);
    }

    let mut out = Vec::with_capacity(blocks.len());
    for (idx, block) in blocks.into_iter().enumerate() {
        if block.as_text().is_some() {
            if idx == keep_idx {
                out.push(ToolResultContentBlock::text(trunc.text.clone()));
            }
        } else {
            out.push(block);
        }
    }
    (out, trunc.dropped_bytes, trunc.dropped_lines)
}

fn default_structured_output_from_blocks(blocks: &[ToolResultContentBlock]) -> JsonValue {
    match blocks {
        [] => JsonValue::String(String::new()),
        [single] => match single.as_text() {
            Some(text) => JsonValue::String(text.to_owned()),
            None => serde_json::to_value(single).unwrap_or(JsonValue::Null),
        },
        many => serde_json::to_value(many).unwrap_or(JsonValue::Null),
    }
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
            _ => Err(SessionError::InvalidTaskState {
                detail: "unsupported ToolPark variant".to_owned(),
            }),
        })
        .await
}

async fn invoke_tool_handler(
    tool: &Arc<dyn ToolHandler>,
    args: &JsonObject,
    ctx: &dyn ToolExecutionContext,
) -> (ToolExecutionOutput, ToolInvokeOutcome) {
    match tool.execute(args, ctx).await {
        Ok(out) => (out, ToolInvokeOutcome::Returned),
        Err(err) => (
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
        ),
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
    session: &pcode_durable_engine::Session,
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

fn validate_structured_output(
    handler: &ToolTaskHandler,
    task: &TaskRecord,
    descriptor: &ToolDescriptor,
    is_nested: bool,
    payload: &mut ToolResultPayload,
) {
    let err_msg = match (
        descriptor.structured_output_schema.as_ref(),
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
        (Some(schema), Some(val)) => validate_value_against_schema(val, schema).err().map(|err| {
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
    let agent: AgentState = read_doc_typed(&handler.session, cid, DOC_AGENT).await?;
    let resolved = handler.extensions.resolve_agent(&agent);

    let Some(tool) = ToolTaskHandler::resolve_tool_handler(&resolved, &input, &tool_name) else {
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
            task,
            &input,
            &resolved,
            &tool,
            &descriptor,
            tool_name,
            args,
            wake,
            tool_cp,
            runtime,
        )
        .await;
    }

    let limits = ResolvedOutputLimits::from_descriptor(Some(&descriptor));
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
        },
    );

    let (output, invoke_outcome) = invoke_tool_handler(&tool, &args, &*ctx).await;
    match output {
        ToolExecutionOutput::Park(park) => {
            commit_tool_park(cid, tid, tool_name, args, park, runtime).await
        }
        result_out @ ToolExecutionOutput::Result { .. } => {
            let payload = build_executed_payload(
                &handler.session,
                cid,
                tid,
                call_id,
                tool_name,
                args,
                parent,
                &*ctx,
                result_out,
                invoke_outcome,
            )
            .await?;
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
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "internal helper assembling 3-channel tool result payload"
)]
async fn build_executed_payload(
    session: &pcode_durable_engine::Session,
    cid: ConversationId,
    tid: TaskId,
    call_id: String,
    tool_name: String,
    arguments: JsonObject,
    parent: Option<ParentCallRef>,
    ctx: &dyn ToolExecutionContext,
    output: ToolExecutionOutput,
    invoke_outcome: ToolInvokeOutcome,
) -> Result<ToolResultPayload, SessionError> {
    let ToolExecutionOutput::Result {
        output: explicit_output,
        structured_output,
        details: explicit_details,
        diagnostics: returned_diags,
        usage,
        is_error,
        control,
    } = output
    else {
        return Err(SessionError::InvalidTaskState {
            detail: "expected ToolExecutionOutput::Result".to_owned(),
        });
    };
    let fallback = read_slot_fallback(session, cid, tid).await?;
    let mut diagnostics = fallback.diagnostics;
    let use_retained = explicit_output.is_none();
    let output_blocks = resolve_output_blocks(explicit_output, ctx, &mut diagnostics);
    diagnostics.extend(returned_diags);
    Ok(ToolResultPayload {
        call_id,
        tool_name,
        arguments,
        parent,
        output: output_blocks,
        structured_output,
        details: explicit_details.or(fallback.details),
        diagnostics,
        usage,
        control,
        settlement: ToolTaskSettlement::from_execution(invoke_outcome, is_error),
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

fn resolve_output_blocks(
    explicit_output: Option<Vec<ToolResultContentBlock>>,
    ctx: &dyn ToolExecutionContext,
    diagnostics: &mut Vec<ToolDiagnostic>,
) -> Vec<ToolResultContentBlock> {
    if let Some(blocks) = explicit_output {
        return blocks;
    }
    let retained = ctx.retained_output();
    if retained.truncated {
        diagnostics.push(ToolDiagnostic::warn(
            "retained output was truncated",
            Some("output_truncated".to_owned()),
        ));
    }
    if retained.text.is_empty() {
        Vec::new()
    } else {
        vec![ToolResultContentBlock::text(retained.text)]
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "internal interruption recovery helper"
)]
async fn handle_interrupted_tool(
    handler: &ToolTaskHandler,
    task: &TaskRecord,
    input: &ParsedToolInput,
    resolved: &ResolvedAgent,
    tool: &Arc<dyn ToolHandler>,
    descriptor: &ToolDescriptor,
    tool_name: String,
    args: JsonObject,
    wake: Option<WakeReason>,
    tool_cp: Option<JsonValue>,
    runtime: &TaskRuntime,
) -> Result<(), SessionError> {
    let cid = task.conversation_id;
    let tid = task.id;
    let call_id = input.call_id().to_owned();
    let parent = input.parent();
    if wake.is_some() {
        let cancel_ctx = handler.extensions.tool_context(
            runtime,
            ToolContextOptions {
                call_id: call_id.clone(),
                wake: None,
                checkpoint: tool_cp,
                caller_is_unsafe: descriptor.replay_policy != ReplayPolicy::Safe,
                allow_nested_tools: false,
                parent: parent.clone(),
                output_limits: descriptor.output_limits,
                progress: input.nested().map(|n| n.progress),
            },
        );
        if let Err(err) = tool.cancel(&args, &*cancel_ctx).await {
            handler.reporter.emit_extension_error(
                Some(cid),
                Some(tid),
                None,
                format!("tool `{tool_name}` cancel hook failed on interruption: {err}"),
            );
        }
    }
    commit_tool_result(
        handler,
        task,
        input,
        resolved,
        Some(tool),
        interrupted_tool_payload(call_id, tool_name, args, parent),
        runtime,
    )
    .await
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
    let hook_ctx = handler.extensions.tool_context(
        runtime,
        ToolContextOptions {
            call_id: payload.call_id.clone(),
            parent: payload.parent.clone(),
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
    tool: Option<&Arc<dyn ToolHandler>>,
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
    tool: Option<&Arc<dyn ToolHandler>>,
    mut payload: ToolResultPayload,
    runtime: &TaskRuntime,
) -> Result<(), SessionError> {
    let cid = task.conversation_id;
    let tid = task.id;
    let duration_ms = task.started_at.map(|s| runtime.now_ms().saturating_sub(s));
    let has_schema = tool.is_some_and(|t| t.descriptor().structured_output_schema.is_some());
    if !has_schema && payload.structured_output.is_none() && !payload.settlement.is_error() {
        payload.structured_output = Some(default_structured_output_from_blocks(&payload.output));
    }
    let subject = compute_nested_subject(handler, task, tool, &mut payload);
    let usage = payload.usage;
    let tool_name = payload.tool_name.clone();
    let nested_res = NestedToolExecutionResult {
        task_id: tid,
        structured: has_schema,
        structured_output: payload.structured_output,
        is_error: payload.settlement.is_error(),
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
    let err_summary = payload
        .output
        .iter()
        .filter_map(ToolResultContentBlock::as_text)
        .collect::<Vec<_>>()
        .join("\n");

    runtime
        .commit(CommitOptions::default(), move |w, _cur| {
            update_slot_status_in_tx(w, cid, tid, ToolSlotStatus::Done, None, false)?;
            if let Some(tool_usage) = usage {
                record_tool_usage_in_tx(w, cid, &tool_name, tool_usage)?;
            }
            if !nested_key.is_empty() {
                let addr = DocumentAddress {
                    kind: DOC_NESTED_CALL.to_owned(),
                    scope: DocumentScopeKey::Task(parent_tid),
                    key: Some(nested_key),
                };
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
    tool: Option<&Arc<dyn ToolHandler>>,
    mut payload: ToolResultPayload,
    runtime: &TaskRuntime,
) -> Result<(), SessionError> {
    let descriptor = tool.map(|t| t.descriptor());
    let limits = ResolvedOutputLimits::from_descriptor(descriptor.as_ref());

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

    if let Some(ref desc) = descriptor {
        validate_structured_output(handler, task, desc, input.nested().is_some(), &mut payload);
    }

    if let Some(nested) = input.nested() {
        return commit_nested_result(handler, task, nested, tool, payload, runtime).await;
    }

    commit_model_tool_result(task, payload, runtime).await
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
            let encoded = encode_model_message(&msg)?;
            let entry_data =
                build_tool_result_entry_data(payload.details.clone(), &diag_values, duration_ms);
            let eid = w.append_entry(
                cid,
                EntryDraft {
                    kind: ENTRY_TOOL_RESULT.to_owned(),
                    model: Some(vec![encoded]),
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
