mod execute;
mod gate;

use pcode_delta::{JsonObject, JsonValue};
use pcode_durable_engine::{
    BoxFuture, CommitOptions, NextTaskState, Session, SessionError, TaskHandler, TaskId,
    TaskRecord, TaskRuntime, WakeReason,
};
use pcode_extension::{
    ParentCallRef, ReplayPolicy, ToolControl, ToolDiagnostic, ToolHandler, ToolHookCall,
};
use pcode_harness_domain::{
    DOC_AGENT, ModelMessage, TASK_TOOL, ToolCheckpoint, ToolResultContentBlock, ToolSlotStatus,
    ToolTaskInput,
};
use pcode_harness_public::{AgentState, HarnessSettings};
use serde_json::json;
use std::sync::Arc;

use crate::shared::doc_ops::{json_object_from_value, read_doc_typed};
use crate::shared::model_types::{Reporter, ResolvedAgent, ToolContextOptions};

use super::types::ToolExtensionPort;

use self::execute::{
    CommittedToolIntent, ToolResultPayload, ToolTaskSettlement, commit_tool_result,
    execute_committed_intent, update_slot_status_in_tx,
};
pub use self::execute::{
    ResolvedOutputLimits, ToolArgumentError, TruncatedOutput, truncate_output,
    validate_arguments_against_schema, validate_value_against_schema,
};
use self::gate::{GateEvaluation, evaluate_before_tool_gates};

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

pub struct ToolTaskHandler {
    pub(super) session: Session,
    pub(super) extensions: Arc<dyn ToolExtensionPort>,
    pub(super) settings: HarnessSettings,
    pub(super) reporter: Reporter,
}

impl std::fmt::Debug for ToolTaskHandler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ToolTaskHandler")
            .field("settings", &self.settings)
            .field("reporter", &self.reporter)
            .finish_non_exhaustive()
    }
}

fn find_namespaced_tool(
    resolved: &ResolvedAgent,
    namespace: &str,
    tool_name: &str,
) -> Option<Arc<dyn ToolHandler>> {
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

enum ToolResolveResult {
    Found(Arc<dyn ToolHandler>),
    WaitNamespace { until: u64 },
    Unavailable(String),
}

impl ToolTaskHandler {
    #[must_use]
    pub fn new(
        session: Session,
        extensions: Arc<dyn ToolExtensionPort>,
        settings: HarnessSettings,
        reporter: Reporter,
    ) -> Self {
        Self {
            session,
            extensions,
            settings,
            reporter,
        }
    }

    pub(super) fn is_cut_off(&self, task: &TaskRecord) -> bool {
        self.settings
            .restart_limit
            .is_some_and(|limit| task.restarts >= limit)
    }

    pub(super) async fn extract_call(
        &self,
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
                let Some(entry) = self.session.get_entry(model_input.assistant).await? else {
                    return Err(SessionError::InvalidTaskState {
                        detail: format!(
                            "assistant entry {} not found",
                            model_input.assistant.get()
                        ),
                    });
                };
                if let Some(messages) = entry.model {
                    for raw in &messages {
                        if let Ok(ModelMessage::Assistant(assistant)) = ModelMessage::from_json(raw)
                        {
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

    pub(super) fn resolve_tool_handler(
        resolved: &ResolvedAgent,
        input: &ParsedToolInput,
        tool_name: &str,
    ) -> Option<Arc<dyn ToolHandler>> {
        match input {
            ParsedToolInput::Model(m) if !m.offered => None,
            ParsedToolInput::Model(_) => resolved.tools.get(tool_name).map(Arc::clone),
            ParsedToolInput::Nested(n) => match n.namespace.as_deref() {
                Some(ns) => find_namespaced_tool(resolved, ns, tool_name),
                None => resolved.callable.get(tool_name).map(Arc::clone),
            },
        }
    }

    async fn resolve_tool_for_call(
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
        if let Some(handler) = Self::resolve_tool_handler(resolved, input, tool_name) {
            return Ok(ToolResolveResult::Found(handler));
        }
        if let ParsedToolInput::Nested(nested) = input
            && let Some(ref ns) = nested.namespace
            && resolved.namespaces.get(ns).is_some_and(|info| info.pending)
        {
            let candidate = runtime.now_ms().saturating_add(PENDING_NAMESPACE_WAIT_MS);
            let stored = runtime
                .memo_put(PENDING_NAMESPACE_MEMO, json!(candidate))
                .await?;
            let until = stored.as_u64().unwrap_or(candidate);
            if runtime.now_ms() < until {
                return Ok(ToolResolveResult::WaitNamespace { until });
            }
            return Ok(ToolResolveResult::Unavailable(format!(
                "Tool `{tool_name}` is not available: namespace `{ns}` is still connecting after 60s"
            )));
        }
        Ok(ToolResolveResult::Unavailable(format!(
            "Tool `{tool_name}` is not available"
        )))
    }

    async fn settle_restart_limit(
        &self,
        task: &TaskRecord,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let input = ParsedToolInput::parse(&task.input)?;
        let (call_id, tool_name, args) = match self.extract_call(&input).await {
            Ok(extracted) => (extracted.call_id, extracted.tool_name, extracted.arguments),
            Err(_) => (
                input.call_id().to_owned(),
                "unknown".to_owned(),
                JsonObject::new(),
            ),
        };
        let agent: AgentState =
            read_doc_typed(&self.session, task.conversation_id, DOC_AGENT).await?;
        let resolved = self.extensions.resolve_agent(&agent);
        let msg = format!(
            "Tool `{tool_name}` was interrupted {} times (restart_limit); not run again",
            task.restarts
        );
        let payload = ToolResultPayload {
            call_id,
            tool_name,
            arguments: args,
            parent: input.parent(),
            output: vec![ToolResultContentBlock::text(msg.clone())],
            structured_output: None,
            details: None,
            diagnostics: vec![ToolDiagnostic::error(msg, Some("restart_limit".to_owned()))],
            usage: None,
            control: ToolControl::default(),
            settlement: ToolTaskSettlement::Failed { is_error: true },
            skip_after_tool: true,
            dropped_bytes: 0,
            dropped_lines: 0,
        };
        commit_tool_result(self, task, &input, &resolved, None, payload, runtime).await
    }

    async fn run_call_phase(
        &self,
        task: &TaskRecord,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let cid = task.conversation_id;
        let tid = task.id;
        let input = ParsedToolInput::parse(&task.input)?;
        let extracted = self.extract_call(&input).await?;
        let agent: AgentState = read_doc_typed(&self.session, cid, DOC_AGENT).await?;
        let resolved = self.extensions.resolve_agent(&agent);

        if let Some(arg_err) = extracted.arguments_error {
            let msg = format!("invalid_arguments: {arg_err}");
            let payload = ToolResultPayload::error_with_code(
                extracted.call_id,
                extracted.tool_name,
                extracted.arguments,
                extracted.parent,
                "invalid_arguments",
                msg,
            );
            return commit_tool_result(self, task, &input, &resolved, None, payload, runtime).await;
        }

        let tool =
            match Self::resolve_tool_for_call(&resolved, &input, &extracted.tool_name, runtime)
                .await?
            {
                ToolResolveResult::Found(handler) => handler,
                ToolResolveResult::WaitNamespace { until } => {
                    return Self::park_call_sleeping(cid, tid, Some(until), Vec::new(), runtime)
                        .await;
                }
                ToolResolveResult::Unavailable(msg) => {
                    let payload = ToolResultPayload::error_with_code(
                        extracted.call_id,
                        extracted.tool_name,
                        extracted.arguments,
                        extracted.parent,
                        "tool_unavailable",
                        msg,
                    );
                    return commit_tool_result(
                        self, task, &input, &resolved, None, payload, runtime,
                    )
                    .await;
                }
            };

        let descriptor = tool.descriptor();
        let canonical_name = descriptor.name.clone();
        let prepared_args = tool.prepare_arguments(extracted.arguments);
        if let Err(reason) =
            validate_arguments_against_schema(&prepared_args, &descriptor.parameters_schema)
        {
            let payload = ToolResultPayload::error_with_code(
                extracted.call_id,
                canonical_name,
                prepared_args,
                extracted.parent,
                "invalid_arguments",
                reason.to_string(),
            );
            return commit_tool_result(
                self,
                task,
                &input,
                &resolved,
                Some(&tool),
                payload,
                runtime,
            )
            .await;
        }

        let hook_call = ToolHookCall {
            id: extracted.call_id,
            name: canonical_name,
            arguments: prepared_args,
            parent: extracted.parent,
        };
        self.apply_gate_evaluation(
            task,
            &input,
            &resolved,
            &tool,
            &descriptor,
            hook_call,
            runtime,
        )
        .await
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "internal gate helper keeping call phase modular"
    )]
    async fn apply_gate_evaluation(
        &self,
        task: &TaskRecord,
        input: &ParsedToolInput,
        resolved: &ResolvedAgent,
        tool: &Arc<dyn ToolHandler>,
        descriptor: &pcode_extension::ToolDescriptor,
        hook_call: ToolHookCall,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let cid = task.conversation_id;
        let tid = task.id;
        let call_id = hook_call.id.clone();
        let canonical_name = hook_call.name.clone();
        let parent = hook_call.parent.clone();

        match evaluate_before_tool_gates(self, resolved, hook_call, runtime).await {
            GateEvaluation::Allow(args) => {
                if let Err(reason) =
                    validate_arguments_against_schema(&args, &descriptor.parameters_schema)
                {
                    let payload = ToolResultPayload::error_with_code(
                        call_id,
                        canonical_name,
                        args,
                        parent,
                        "invalid_arguments",
                        reason.to_string(),
                    );
                    return commit_tool_result(
                        self,
                        task,
                        input,
                        resolved,
                        Some(tool),
                        payload,
                        runtime,
                    )
                    .await;
                }
                let intent_safe = descriptor.replay_policy == ReplayPolicy::Safe;
                let cp = ToolCheckpoint::Execute {
                    tool: canonical_name,
                    arguments: args,
                    intent_safe,
                    wake: None,
                    checkpoint: None,
                }
                .to_json()?;
                runtime
                    .commit(CommitOptions::default(), move |w, _cur| {
                        update_slot_status_in_tx(
                            w,
                            cid,
                            tid,
                            ToolSlotStatus::Running,
                            None,
                            false,
                        )?;
                        Ok(Some(NextTaskState::Running { checkpoint: cp }))
                    })
                    .await
            }
            GateEvaluation::Block { reason, arguments } => {
                let payload = ToolResultPayload::error_with_code(
                    call_id,
                    canonical_name,
                    arguments,
                    parent,
                    "blocked",
                    reason,
                );
                commit_tool_result(self, task, input, resolved, Some(tool), payload, runtime).await
            }
            GateEvaluation::Sleep { until, signals } => {
                Self::park_call_sleeping(cid, tid, until, signals, runtime).await
            }
        }
    }

    async fn park_call_sleeping(
        cid: pcode_durable_engine::ConversationId,
        tid: TaskId,
        until: Option<u64>,
        signals: Vec<pcode_durable_engine::SignalKey>,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let cp = ToolCheckpoint::Call.to_json()?;
        runtime
            .commit(CommitOptions::default(), move |w, _cur| {
                update_slot_status_in_tx(w, cid, tid, ToolSlotStatus::Sleeping, None, true)?;
                Ok(Some(NextTaskState::Sleeping {
                    checkpoint: cp,
                    until,
                    signals,
                }))
            })
            .await
    }

    async fn run_parked_phase(
        &self,
        task: &TaskRecord,
        tool_name: String,
        args: JsonObject,
        tool_cp: JsonValue,
        wake: Option<&WakeReason>,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let cid = task.conversation_id;
        let tid = task.id;
        let input = ParsedToolInput::parse(&task.input)?;
        let agent: AgentState = read_doc_typed(&self.session, cid, DOC_AGENT).await?;
        let resolved = self.extensions.resolve_agent(&agent);
        let intent_safe = Self::resolve_tool_handler(&resolved, &input, &tool_name)
            .is_some_and(|t| t.descriptor().replay_policy == ReplayPolicy::Safe);
        let cp = ToolCheckpoint::Execute {
            tool: tool_name,
            arguments: args,
            intent_safe,
            wake: wake.cloned(),
            checkpoint: Some(tool_cp),
        }
        .to_json()?;
        runtime
            .commit(CommitOptions::default(), move |w, _cur| {
                update_slot_status_in_tx(w, cid, tid, ToolSlotStatus::Running, None, false)?;
                Ok(Some(NextTaskState::Running { checkpoint: cp }))
            })
            .await
    }
}

impl TaskHandler for ToolTaskHandler {
    fn kind(&self) -> &str {
        TASK_TOOL
    }

    fn version(&self) -> u32 {
        5
    }

    fn initial_checkpoint(&self, _input: &JsonValue) -> Result<JsonValue, SessionError> {
        ToolCheckpoint::Call.to_json()
    }

    fn run_phase<'a>(
        &'a self,
        task: &'a TaskRecord,
        checkpoint: &'a JsonValue,
        wake: Option<&'a WakeReason>,
        runtime: &'a TaskRuntime,
    ) -> BoxFuture<'a, Result<(), SessionError>> {
        let parsed = ToolCheckpoint::from_json(checkpoint);
        Box::pin(async move {
            let cp = parsed?;
            if self.is_cut_off(task) {
                return self.settle_restart_limit(task, runtime).await;
            }
            match cp {
                ToolCheckpoint::Call => self.run_call_phase(task, runtime).await,
                ToolCheckpoint::Execute {
                    tool,
                    arguments,
                    intent_safe,
                    wake: saved_wake,
                    checkpoint: inner_cp,
                } => {
                    execute_committed_intent(
                        self,
                        task,
                        CommittedToolIntent {
                            tool_name: tool,
                            args: arguments,
                            intent_safe,
                            wake: saved_wake.or_else(|| wake.cloned()),
                            checkpoint: inner_cp,
                        },
                        runtime,
                    )
                    .await
                }
                ToolCheckpoint::Parked {
                    tool,
                    arguments,
                    checkpoint: inner_cp,
                } => {
                    self.run_parked_phase(task, tool, arguments, inner_cp, wake, runtime)
                        .await
                }
            }
        })
    }

    fn run_abort<'a>(
        &'a self,
        task: &'a TaskRecord,
        checkpoint: &'a JsonValue,
        runtime: &'a TaskRuntime,
    ) -> BoxFuture<'a, Result<(), SessionError>> {
        let parsed_cp = ToolCheckpoint::from_json(checkpoint).ok();
        Box::pin(async move {
            let input = ParsedToolInput::parse(&task.input)?;
            let (call_id, tool_name, args) = match self.extract_call(&input).await {
                Ok(extracted) => (extracted.call_id, extracted.tool_name, extracted.arguments),
                Err(_) => (
                    input.call_id().to_owned(),
                    "unknown".to_owned(),
                    JsonObject::new(),
                ),
            };
            let agent: AgentState =
                read_doc_typed(&self.session, task.conversation_id, DOC_AGENT).await?;
            let resolved = self.extensions.resolve_agent(&agent);
            let resolved_tool = Self::resolve_tool_handler(&resolved, &input, &tool_name);

            if let Some(
                ToolCheckpoint::Parked {
                    tool: ref tname,
                    arguments: ref cp_args,
                    checkpoint: ref inner_cp,
                }
                | ToolCheckpoint::Execute {
                    tool: ref tname,
                    arguments: ref cp_args,
                    wake: Some(_),
                    checkpoint: Some(ref inner_cp),
                    ..
                },
            ) = parsed_cp
                && let Some(handler) = Self::resolve_tool_handler(&resolved, &input, tname)
            {
                let ctx = self.extensions.tool_context(
                    runtime,
                    ToolContextOptions {
                        call_id: call_id.clone(),
                        wake: None,
                        checkpoint: Some(inner_cp.clone()),
                        caller_is_unsafe: handler.descriptor().replay_policy
                            == ReplayPolicy::Unsafe,
                        allow_nested_tools: false,
                        parent: input.parent(),
                        output_limits: handler.descriptor().output_limits,
                        progress: input.nested().map(|n| n.progress),
                    },
                );
                if let Err(err) = handler.cancel(cp_args, &*ctx).await {
                    self.reporter.emit_extension_error(
                        Some(task.conversation_id),
                        Some(task.id),
                        None,
                        format!("tool `{tname}` cancel hook failed: {err}"),
                    );
                }
            }

            let skip_after_tool = self.is_cut_off(task);
            let msg = format!("Tool `{tool_name}` was aborted");
            let payload = ToolResultPayload {
                call_id,
                tool_name,
                arguments: args,
                parent: input.parent(),
                output: vec![ToolResultContentBlock::text(msg.clone())],
                structured_output: None,
                details: None,
                diagnostics: vec![ToolDiagnostic::error(msg, Some("aborted".to_owned()))],
                usage: None,
                control: ToolControl::default(),
                settlement: ToolTaskSettlement::Aborted,
                skip_after_tool,
                dropped_bytes: 0,
                dropped_lines: 0,
            };
            commit_tool_result(
                self,
                task,
                &input,
                &resolved,
                resolved_tool.as_ref(),
                payload,
                runtime,
            )
            .await
        })
    }
}
