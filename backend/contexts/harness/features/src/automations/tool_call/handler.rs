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
use pcode_extension::{
    ExtensionCommitBatch, ReplayPolicy, ToolControl, ToolDiagnostic, ToolHookCall,
    namespace_ready_signal_key,
};
use pcode_harness_domain::{
    DOC_AGENT, TASK_TOOL, ToolCheckpoint, ToolResultContentBlock, ToolSlotStatus,
};
use pcode_harness_public::{AgentState, HarnessSettings};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use crate::shared::doc_ops::read_doc_typed;
use crate::shared::model_types::{Reporter, ResolvedAgent, ResolvedTool, ToolContextOptions};

use super::types::ToolExtensionPort;

use self::execute::{CommittedToolIntent, execute_committed_intent};
use self::gate::{GateEvaluation, GateResume, evaluate_before_tool_gates};
use self::input::{
    ParsedToolInput, ToolResolveResult, extract_call, resolve_tool_for_call, resolve_tool_handler,
};
pub use self::output::{ResolvedOutputLimits, TruncatedOutput, truncate_output};
pub use self::schema::{
    CompiledJsonSchema, ToolArgumentError, compile_tool_schema, validate_arguments_against_schema,
    validate_arguments_with_compiled, validate_value_against_schema, validate_value_with_compiled,
};
pub use self::settle::update_slot_status_in_tx;
use self::settle::{ToolResultPayload, ToolTaskSettlement, commit_tool_result};

pub struct ToolTaskHandler {
    pub(super) session: Session,
    pub(super) extensions: Arc<dyn ToolExtensionPort>,
    pub(super) settings: HarnessSettings,
    pub(super) reporter: Reporter,
    in_flight: Arc<Mutex<BTreeMap<TaskId, Arc<ResolvedTool>>>>,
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
    wake: Option<&'a WakeReason>,
    resume: GateResume,
}

struct GateSleepContext<'a> {
    task: &'a TaskRecord,
    input: &'a ParsedToolInput,
    resolved: &'a ResolvedAgent,
    tool: &'a Arc<ResolvedTool>,
    call_id: String,
    canonical_name: String,
    parent: Option<pcode_extension::ParentCallRef>,
}

struct ParkCallParams {
    cid: ConversationId,
    tid: TaskId,
    until: Option<u64>,
    signals: Vec<SignalKey>,
    batch: Option<ExtensionCommitBatch>,
    resume: GateResume,
    arguments: Option<JsonObject>,
}

pub(super) struct ToolPinGuard<'a> {
    handler: &'a ToolTaskHandler,
    task_id: TaskId,
    retained: bool,
}

impl ToolPinGuard<'_> {
    pub(super) const fn retain(&mut self) {
        self.retained = true;
    }
}

impl Drop for ToolPinGuard<'_> {
    fn drop(&mut self) {
        if !self.retained {
            self.handler.unpin_tool(self.task_id);
        }
    }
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
            in_flight: Arc::new(Mutex::new(BTreeMap::new())),
        }
    }

    pub(super) fn pin_tool_guard(
        &self,
        task_id: TaskId,
        tool: Arc<ResolvedTool>,
    ) -> ToolPinGuard<'_> {
        if let Ok(mut map) = self.in_flight.lock() {
            map.insert(task_id, tool);
        }
        ToolPinGuard {
            handler: self,
            task_id,
            retained: false,
        }
    }

    pub(super) fn unpin_tool_guard(&self, task_id: TaskId) -> ToolPinGuard<'_> {
        ToolPinGuard {
            handler: self,
            task_id,
            retained: false,
        }
    }

    pub(super) fn unpin_tool(&self, task_id: TaskId) {
        if let Ok(mut map) = self.in_flight.lock() {
            let _removed = map.remove(&task_id);
        }
    }

    fn pinned_tool(&self, task_id: TaskId) -> Option<Arc<ResolvedTool>> {
        self.in_flight
            .lock()
            .ok()
            .and_then(|map| map.get(&task_id).cloned())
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
        let ceiling = crate::shared::doc_ops::resolve_agent_ceiling_session(
            &self.session,
            task.conversation_id,
        )
        .await?;
        let resolved = self
            .extensions
            .resolve_agent_with_ceiling(&agent, ceiling.as_ref());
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

    async fn resolve_agent_with_ceiling(
        &self,
        cid: ConversationId,
    ) -> Result<ResolvedAgent, SessionError> {
        let agent: AgentState = read_doc_typed(&self.session, cid, DOC_AGENT).await?;
        let ceiling =
            crate::shared::doc_ops::resolve_agent_ceiling_session(&self.session, cid).await?;
        Ok(self
            .extensions
            .resolve_agent_with_ceiling(&agent, ceiling.as_ref()))
    }

    async fn run_call_phase(
        &self,
        task: &TaskRecord,
        wake: Option<&WakeReason>,
        resume: GateResume,
        saved_arguments: Option<JsonObject>,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let cid = task.conversation_id;
        let tid = task.id;
        let input = ParsedToolInput::parse(&task.input)?;
        let extracted = extract_call(&self.session, &input).await?;
        let resolved = self.resolve_agent_with_ceiling(cid).await?;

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
            ToolResolveResult::WaitNamespace { until, namespace } => {
                let signals = namespace_ready_signal_key(&namespace).into_iter().collect();
                return self
                    .park_call_sleeping(
                        ParkCallParams {
                            cid,
                            tid,
                            until: Some(until),
                            signals,
                            batch: None,
                            resume: GateResume::initial(),
                            arguments: None,
                        },
                        runtime,
                    )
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
                return commit_tool_result(self, task, &input, &resolved, None, payload, runtime)
                    .await;
            }
        };

        let canonical_name = tool.descriptor().name.clone();
        let current_args = if let Some(saved) = saved_arguments {
            saved
        } else {
            let prepared = tool.prepare_arguments(extracted.arguments);
            if let Err(reason) = tool.validate_arguments(&prepared) {
                let payload = ToolResultPayload::error_with_code(
                    extracted.call_id,
                    canonical_name,
                    prepared,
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
            prepared
        };

        let hook_call = ToolHookCall {
            id: extracted.call_id,
            name: canonical_name,
            arguments: current_args,
            parent: extracted.parent,
        };
        self.apply_gate_evaluation(
            GateContext {
                task,
                input: &input,
                resolved: &resolved,
                tool: &tool,
                hook_call,
                wake,
                resume,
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

        match evaluate_before_tool_gates(
            self,
            ctx.resolved,
            ctx.tool,
            ctx.hook_call,
            ctx.wake,
            &ctx.resume,
            runtime,
        )
        .await
        {
            GateEvaluation::Allow(args) => {
                let allow_ctx = GateSleepContext {
                    task: ctx.task,
                    input: ctx.input,
                    resolved: ctx.resolved,
                    tool: ctx.tool,
                    call_id,
                    canonical_name,
                    parent,
                };
                self.handle_gate_allow(allow_ctx, args, runtime).await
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
            GateEvaluation::Sleep {
                until,
                signals,
                batch,
                resume,
                arguments,
            } => {
                let sleep_ctx = GateSleepContext {
                    task: ctx.task,
                    input: ctx.input,
                    resolved: ctx.resolved,
                    tool: ctx.tool,
                    call_id,
                    canonical_name,
                    parent,
                };
                let params = ParkCallParams {
                    cid,
                    tid,
                    until,
                    signals,
                    batch,
                    resume,
                    arguments: Some(arguments),
                };
                self.handle_gate_sleep(sleep_ctx, params, runtime).await
            }
        }
    }

    async fn handle_gate_allow(
        &self,
        ctx: GateSleepContext<'_>,
        args: JsonObject,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        if let Err(reason) = ctx.tool.validate_arguments(&args) {
            let payload = ToolResultPayload::error_with_code(
                ctx.call_id,
                ctx.canonical_name,
                args,
                ctx.parent,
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
        let cid = ctx.task.conversation_id;
        let tid = ctx.task.id;
        let intent_safe = ctx.tool.descriptor().replay_policy == ReplayPolicy::Safe;
        let cp = ToolCheckpoint::Execute {
            tool: ctx.canonical_name,
            arguments: args,
            intent_safe,
            wake: None,
            checkpoint: None,
        }
        .to_json()?;
        runtime
            .commit(CommitOptions::default(), move |w, _cur| {
                update_slot_status_in_tx(w, cid, tid, ToolSlotStatus::Running, None, false)?;
                Ok(Some(NextTaskState::Running { checkpoint: cp }))
            })
            .await
    }

    async fn handle_gate_sleep(
        &self,
        ctx: GateSleepContext<'_>,
        params: ParkCallParams,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let cid = params.cid;
        let tid = params.tid;
        let fallback_args = params.arguments.clone().unwrap_or_default();
        if let Err(err) = self.park_call_sleeping(params, runtime).await {
            let reason = format!("before_tool sleep batch failed: {err}");
            self.reporter
                .emit_extension_error(Some(cid), Some(tid), None, reason.clone());
            let payload = ToolResultPayload::error_with_code(
                ctx.call_id,
                ctx.canonical_name,
                fallback_args,
                ctx.parent,
                "blocked",
                reason,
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
        Ok(())
    }

    async fn park_call_sleeping(
        &self,
        params: ParkCallParams,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let cp = ToolCheckpoint::Call {
            resume_hook_idx: params.resume.idx,
            resume_hook_extension: params.resume.extension,
            resume_hook_phase: params.resume.phase,
            resume_registry_gen: params.resume.registry_gen,
            arguments: params.arguments,
        }
        .to_json()?;
        let next_state = NextTaskState::Sleeping {
            checkpoint: cp,
            until: params.until,
            signals: params.signals,
        };
        if let Some(sleep_batch) = params.batch {
            return self
                .extensions
                .commit_sleep_with_batch(runtime, sleep_batch, next_state, params.cid, params.tid)
                .await;
        }
        let cid = params.cid;
        let tid = params.tid;
        runtime
            .commit(CommitOptions::default(), move |w, _cur| {
                update_slot_status_in_tx(w, cid, tid, ToolSlotStatus::Sleeping, None, true)?;
                Ok(Some(next_state))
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
        let ceiling =
            crate::shared::doc_ops::resolve_agent_ceiling_session(&self.session, cid).await?;
        let resolved = self
            .extensions
            .resolve_agent_with_ceiling(&agent, ceiling.as_ref());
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
        ToolCheckpoint::call_initial().to_json()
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
                ToolCheckpoint::Call {
                    resume_hook_idx,
                    resume_hook_extension,
                    resume_hook_phase,
                    resume_registry_gen,
                    arguments,
                } => {
                    self.run_call_phase(
                        task,
                        wake,
                        GateResume {
                            idx: resume_hook_idx,
                            extension: resume_hook_extension,
                            phase: resume_hook_phase,
                            registry_gen: resume_registry_gen,
                        },
                        arguments,
                        runtime,
                    )
                    .await
                }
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
            let _unpin = self.unpin_tool_guard(task.id);
            let resolved = self
                .resolve_agent_with_ceiling(task.conversation_id)
                .await?;
            let resolved_tool = self
                .pinned_tool(task.id)
                .or_else(|| resolve_tool_handler(&resolved, &input, &tool_name));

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
                && let Some(handler) = self
                    .pinned_tool(task.id)
                    .or_else(|| resolve_tool_handler(&resolved, &input, tname))
            {
                let is_root = crate::shared::doc_ops::is_root_conversation(
                    &self.session,
                    task.conversation_id,
                )
                .await
                .unwrap_or(true);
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
                        is_root_conversation: Some(is_root),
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
