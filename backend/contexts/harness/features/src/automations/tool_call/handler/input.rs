use pcode_delta::{JsonObject, JsonValue};
use pcode_durable_engine::{Session, SessionError, TaskId, TaskRuntime};
use pcode_extension::ParentCallRef;
use pcode_harness_domain::{ModelMessage, ToolTaskInput};
use serde_json::json;
use std::sync::Arc;

use crate::shared::doc_ops::json_object_from_value;
use crate::shared::model_types::{ResolvedAgent, ResolvedTool};

const PENDING_NAMESPACE_WAIT_MS: u64 = 60_000;
const PENDING_NAMESPACE_MEMO: &str = "sys.tool.pendingUntil";

#[derive(Debug, Clone)]
pub(super) struct NestedToolInput {
    pub(super) call_id: String,
    pub(super) tool_name: String,
    pub(super) arguments: JsonObject,
    pub(super) parent: ParentCallRef,
    pub(super) nested_key: String,
    pub(super) namespace: Option<String>,
    pub(super) progress: bool,
    pub(super) arguments_error: Option<String>,
}

#[derive(Debug, Clone)]
pub(super) enum ParsedToolInput {
    Model(ToolTaskInput),
    Nested(NestedToolInput),
}

impl ParsedToolInput {
    pub(super) fn parse(raw: &JsonValue) -> Result<Self, SessionError> {
        let is_nested = raw
            .get("nested")
            .and_then(JsonValue::as_bool)
            .unwrap_or(false);
        if !is_nested {
            return Ok(Self::Model(ToolTaskInput::from_json(raw)?));
        }
        let call_id = raw
            .get("callId")
            .and_then(JsonValue::as_str)
            .unwrap_or("nested")
            .to_owned();
        let tool_name = raw
            .get("tool")
            .and_then(JsonValue::as_str)
            .ok_or_else(|| SessionError::InvalidTaskState {
                detail: "nested sys.tool input missing `tool`".to_owned(),
            })?
            .to_owned();
        let arguments = raw
            .get("arguments")
            .cloned()
            .and_then(json_object_from_value)
            .unwrap_or_default();
        let parent_task_id = raw
            .get("parentTaskId")
            .and_then(JsonValue::as_u64)
            .and_then(TaskId::new)
            .ok_or_else(|| SessionError::InvalidTaskState {
                detail: "nested sys.tool input missing `parentTaskId`".to_owned(),
            })?;
        let nested_key = raw
            .get("nestedKey")
            .and_then(JsonValue::as_str)
            .unwrap_or("")
            .to_owned();
        let parent_call_id = raw
            .get("parentCallId")
            .and_then(JsonValue::as_str)
            .map_or_else(
                || {
                    call_id
                        .split_once('/')
                        .map_or_else(|| call_id.clone(), |(prefix, _)| prefix.to_owned())
                },
                str::to_owned,
            );
        let namespace = raw
            .get("namespace")
            .and_then(JsonValue::as_str)
            .map(str::to_owned);
        let progress = raw
            .get("progress")
            .and_then(JsonValue::as_bool)
            .unwrap_or(true);
        let arguments_error = raw
            .get("argumentsError")
            .and_then(JsonValue::as_str)
            .map(str::to_owned);

        Ok(Self::Nested(NestedToolInput {
            call_id,
            tool_name,
            arguments,
            parent: ParentCallRef {
                task_id: parent_task_id,
                call_id: parent_call_id,
            },
            nested_key,
            namespace,
            progress,
            arguments_error,
        }))
    }

    pub(super) fn call_id(&self) -> &str {
        match self {
            Self::Model(m) => &m.call_id,
            Self::Nested(n) => &n.call_id,
        }
    }

    pub(super) fn parent(&self) -> Option<ParentCallRef> {
        match self {
            Self::Model(_) => None,
            Self::Nested(n) => Some(n.parent.clone()),
        }
    }

    pub(super) const fn nested(&self) -> Option<&NestedToolInput> {
        match self {
            Self::Model(_) => None,
            Self::Nested(n) => Some(n),
        }
    }
}

pub(super) struct ExtractedCall {
    pub(super) call_id: String,
    pub(super) tool_name: String,
    pub(super) arguments: JsonObject,
    pub(super) arguments_error: Option<String>,
    pub(super) parent: Option<ParentCallRef>,
}

pub(super) enum ToolResolveResult {
    Found(Arc<ResolvedTool>),
    WaitNamespace { until: u64, namespace: String },
    Unavailable(String),
}

fn find_namespaced_tool(
    resolved: &ResolvedAgent,
    namespace: &str,
    tool_name: &str,
) -> Option<Arc<ResolvedTool>> {
    if let Some(exact) = resolved.callable.get(tool_name) {
        return Some(Arc::clone(exact));
    }
    let qualified = format!("{namespace}__{tool_name}");
    if let Some(found) = resolved.callable.get(&qualified) {
        return Some(Arc::clone(found));
    }
    let prefix = format!("{namespace}__");
    resolved
        .callable
        .iter()
        .find(|(name, _)| {
            name.starts_with(&prefix)
                && name
                    .strip_prefix(&prefix)
                    .is_some_and(|suffix| suffix == tool_name)
        })
        .map(|(_, handler)| Arc::clone(handler))
}

pub(super) fn resolve_tool_handler(
    resolved: &ResolvedAgent,
    input: &ParsedToolInput,
    tool_name: &str,
) -> Option<Arc<ResolvedTool>> {
    match input {
        ParsedToolInput::Model(m) if !m.offered => None,
        ParsedToolInput::Model(_) => resolved.tools.get(tool_name).map(Arc::clone),
        ParsedToolInput::Nested(n) => match n.namespace.as_deref() {
            Some(ns) => find_namespaced_tool(resolved, ns, tool_name),
            None => resolved.callable.get(tool_name).map(Arc::clone),
        },
    }
}

fn pending_namespace_for_call<'a>(
    resolved: &'a ResolvedAgent,
    input: &'a ParsedToolInput,
    tool_name: &'a str,
) -> Option<(&'a str, u64)> {
    let candidate_ns = match input {
        ParsedToolInput::Nested(nested) => nested.namespace.as_deref(),
        ParsedToolInput::Model(_) => tool_name
            .split_once("__")
            .map(|(prefix, _)| prefix)
            .or_else(|| {
                resolved
                    .deferred
                    .get(tool_name)
                    .and_then(|d| d.namespace.as_deref())
            }),
    };
    let ns = candidate_ns?;
    let info = resolved.namespaces.get(ns)?;
    info.pending.then(|| {
        (
            ns,
            info.wait_timeout_ms.unwrap_or(PENDING_NAMESPACE_WAIT_MS),
        )
    })
}

pub(super) async fn resolve_tool_for_call(
    resolved: &ResolvedAgent,
    input: &ParsedToolInput,
    tool_name: &str,
    runtime: &TaskRuntime,
) -> Result<ToolResolveResult, SessionError> {
    if let ParsedToolInput::Model(m) = input
        && !m.offered
    {
        return Ok(ToolResolveResult::Unavailable(format!(
            "Tool `{tool_name}` was not offered in this turn (tool_unavailable)"
        )));
    }
    if let Some(handler) = resolve_tool_handler(resolved, input, tool_name) {
        return Ok(ToolResolveResult::Found(handler));
    }
    if let Some((ns, timeout_ms)) = pending_namespace_for_call(resolved, input, tool_name) {
        let candidate = runtime.now_ms().saturating_add(timeout_ms);
        let stored = runtime
            .memo_put(PENDING_NAMESPACE_MEMO, json!(candidate))
            .await?;
        let until = stored.as_u64().unwrap_or(candidate);
        if runtime.now_ms() < until {
            return Ok(ToolResolveResult::WaitNamespace {
                until,
                namespace: ns.to_owned(),
            });
        }
        return Ok(ToolResolveResult::Unavailable(format!(
            "Tool `{tool_name}` is not available: namespace `{ns}` is still connecting after {}s",
            timeout_ms / 1_000
        )));
    }
    Ok(ToolResolveResult::Unavailable(format!(
        "Tool `{tool_name}` is not available"
    )))
}

pub(super) async fn extract_call(
    session: &Session,
    input: &ParsedToolInput,
) -> Result<ExtractedCall, SessionError> {
    match input {
        ParsedToolInput::Nested(nested) => Ok(ExtractedCall {
            call_id: nested.call_id.clone(),
            tool_name: nested.tool_name.clone(),
            arguments: nested.arguments.clone(),
            arguments_error: nested.arguments_error.clone(),
            parent: Some(nested.parent.clone()),
        }),
        ParsedToolInput::Model(model_input) => {
            let Some(entry) = session.get_entry(model_input.assistant).await? else {
                return Err(SessionError::InvalidTaskState {
                    detail: format!("assistant entry {} not found", model_input.assistant.get()),
                });
            };
            if let Some(messages) = entry.model {
                for message in &messages {
                    if let ModelMessage::Assistant(assistant) = message {
                        for call in assistant.tool_calls() {
                            if call.id == model_input.call_id {
                                return Ok(ExtractedCall {
                                    call_id: call.id.clone(),
                                    tool_name: call.name.clone(),
                                    arguments: call.arguments.clone(),
                                    arguments_error: call.arguments_error.clone(),
                                    parent: None,
                                });
                            }
                        }
                    }
                }
            }
            Err(SessionError::InvalidTaskState {
                detail: format!(
                    "tool call `{}` not found in assistant entry",
                    model_input.call_id
                ),
            })
        }
    }
}
