mod execute;
mod gate;
mod input;
mod output;
mod schema;
mod settle;

use pcode_delta::{JsonObject, JsonValue};
use pcode_durable_engine::{
    BoxFuture, CommitOptions, ConversationId, NextTaskState, Session, SessionError, SignalKey,
    TaskHandler, TaskId, TaskRecord, TaskRuntime, WakeReason,
};
use pcode_extension::{ReplayPolicy, ToolControl, ToolDiagnostic, ToolHookCall};
use pcode_harness_domain::{
    DOC_AGENT, TASK_TOOL, ToolCheckpoint, ToolResultContentBlock, ToolSlotStatus,
};
use pcode_harness_public::{AgentState, HarnessSettings};
use std::sync::Arc;

use crate::shared::doc_ops::read_doc_typed;
use crate::shared::model_types::{Reporter, ResolvedAgent, ResolvedTool, ToolContextOptions};

use super::types::ToolExtensionPort;

use self::execute::{CommittedToolIntent, execute_committed_intent};
use self::gate::{GateEvaluation, evaluate_before_tool_gates};
use self::input::{
    ParsedToolInput, ToolResolveResult, extract_call, resolve_tool_for_call, resolve_tool_handler,
};
pub use self::output::{ResolvedOutputLimits, TruncatedOutput, truncate_output};
pub use self::schema::{
    CompiledJsonSchema, ToolArgumentError, compile_tool_schema, validate_arguments_against_schema,
    validate_arguments_with_compiled, validate_value_against_schema, validate_value_with_compiled,
};
use self::settle::{
    ToolResultPayload, ToolTaskSettlement, commit_tool_result, update_slot_status_in_tx,
};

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

struct GateContext<'a> {
    task: &'a TaskRecord,
    input: &'a ParsedToolInput,
    resolved: &'a ResolvedAgent,
    tool: &'a Arc<ResolvedTool>,
    hook_call: ToolHookCall,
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

    async fn settle_restart_limit(
        &self,
        task: &TaskRecord,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let input = ParsedToolInput::parse(&task.input)?;
        let (call_id, tool_name, args) = match extract_call(&self.session, &input).await {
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
        let extracted = extract_call(&self.session, &input).await?;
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

        let tool = match resolve_tool_for_call(&resolved, &input, &extracted.tool_name, runtime)
            .await?
        {
            ToolResolveResult::Found(handler) => handler,
            ToolResolveResult::WaitNamespace { until } => {
                return Self::park_call_sleeping(cid, tid, Some(until), Vec::new(), runtime).await;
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
                return commit_tool_result(self, task, &input, &resolved, None, payload, runtime)
                    .await;
            }
        };

        let canonical_name = tool.descriptor().name.clone();
        let prepared_args = tool.prepare_arguments(extracted.arguments);
        if let Err(reason) = tool.validate_arguments(&prepared_args) {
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
            GateContext {
                task,
                input: &input,
                resolved: &resolved,
                tool: &tool,
                hook_call,
            },
            runtime,
        )
        .await
    }

    async fn apply_gate_evaluation(
        &self,
        ctx: GateContext<'_>,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let cid = ctx.task.conversation_id;
        let tid = ctx.task.id;
        let call_id = ctx.hook_call.id.clone();
        let canonical_name = ctx.hook_call.name.clone();
        let parent = ctx.hook_call.parent.clone();

        match evaluate_before_tool_gates(self, ctx.resolved, ctx.hook_call, runtime).await {
            GateEvaluation::Allow(args) => {
                if let Err(reason) = ctx.tool.validate_arguments(&args) {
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
                        ctx.task,
                        ctx.input,
                        ctx.resolved,
                        Some(ctx.tool),
                        payload,
                        runtime,
                    )
                    .await;
                }
                let intent_safe = ctx.tool.descriptor().replay_policy == ReplayPolicy::Safe;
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
                commit_tool_result(
                    self,
                    ctx.task,
                    ctx.input,
                    ctx.resolved,
                    Some(ctx.tool),
                    payload,
                    runtime,
                )
                .await
            }
            GateEvaluation::Sleep { until, signals } => {
                Self::park_call_sleeping(cid, tid, until, signals, runtime).await
            }
        }
    }

    async fn park_call_sleeping(
        cid: ConversationId,
        tid: TaskId,
        until: Option<u64>,
        signals: Vec<SignalKey>,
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
        let intent_safe = resolve_tool_handler(&resolved, &input, &tool_name)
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
            let (call_id, tool_name, args) = match extract_call(&self.session, &input).await {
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
            let resolved_tool = resolve_tool_handler(&resolved, &input, &tool_name);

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
                && let Some(handler) = resolve_tool_handler(&resolved, &input, tname)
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
