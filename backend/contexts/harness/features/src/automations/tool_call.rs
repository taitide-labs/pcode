mod execute;
mod gate;
mod types;

pub use types::ToolExtensionPort;

use pcode_delta::{JsonObject, JsonValue};
use pcode_durable_engine::{
    BoxFuture, CommitOptions, NextTaskState, Session, SessionError, TaskRecord, WakeReason,
};
use pcode_extension::{ReplayPolicy, ToolControl};
use pcode_harness_domain::{
    DOC_AGENT, ModelMessage, TASK_TOOL, ToolCheckpoint, ToolSlotStatus, ToolTaskInput,
};
use pcode_harness_public::{AgentState, HarnessSettings};

use pcode_durable_engine::{TaskHandler, TaskRuntime};
use std::sync::Arc;

use crate::ToolContextOptions;
use crate::doc_ops::read_doc_typed;

use self::execute::{
    CommittedToolIntent, ToolResultPayload, ToolTaskSettlement, commit_tool_result,
    execute_committed_intent, update_slot_status_in_tx, validate_arguments_against_schema,
};
use self::gate::{GateEvaluation, evaluate_before_tool_gates};

pub struct ToolTaskHandler {
    pub(super) session: Session,
    pub(super) extensions: Arc<dyn ToolExtensionPort>,
    pub(super) settings: HarnessSettings,
}

impl std::fmt::Debug for ToolTaskHandler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ToolTaskHandler")
            .field("settings", &self.settings)
            .finish_non_exhaustive()
    }
}

impl ToolTaskHandler {
    #[must_use]
    pub fn new(
        session: Session,
        extensions: Arc<dyn ToolExtensionPort>,
        settings: HarnessSettings,
    ) -> Self {
        Self {
            session,
            extensions,
            settings,
        }
    }

    pub(super) async fn extract_model_call(
        &self,
        input: &ToolTaskInput,
    ) -> Result<(String, JsonObject), SessionError> {
        let Some(entry) = self.session.get_entry(input.assistant).await? else {
            return Err(SessionError::InvalidTaskState {
                detail: format!("assistant entry {} not found", input.assistant.get()),
            });
        };
        if let Some(messages) = entry.model {
            for raw in &messages {
                if let Some(ModelMessage::Assistant { tool_calls, .. }) =
                    ModelMessage::from_json(raw)
                {
                    for call in tool_calls {
                        if call.id == input.call_id {
                            return Ok((call.name, call.arguments));
                        }
                    }
                }
            }
        }
        Err(SessionError::InvalidTaskState {
            detail: format!("tool call `{}` not found in assistant entry", input.call_id),
        })
    }

    async fn resolve_and_validate_call(
        &self,
        task: &TaskRecord,
        input: &ToolTaskInput,
        resolved: &crate::ResolvedAgent,
        tool_name: &str,
        raw_args: &JsonObject,
        runtime: &TaskRuntime,
    ) -> Result<Option<Arc<dyn pcode_extension::ToolHandler>>, SessionError> {
        if !input.offered {
            commit_tool_result(
                self,
                task,
                resolved,
                ToolResultPayload::error(
                    input.call_id.clone(),
                    tool_name.to_owned(),
                    format!("Tool `{tool_name}` was not offered in this turn (tool_unavailable)"),
                ),
                runtime,
            )
            .await?;
            return Ok(None);
        }
        let Some(tool) = resolved.tools.get(tool_name).cloned() else {
            commit_tool_result(
                self,
                task,
                resolved,
                ToolResultPayload::error(
                    input.call_id.clone(),
                    tool_name.to_owned(),
                    format!("Tool `{tool_name}` is not available"),
                ),
                runtime,
            )
            .await?;
            return Ok(None);
        };
        let schema = tool.descriptor().parameters_schema;
        if let Err(reason) = validate_arguments_against_schema(raw_args, &schema) {
            commit_tool_result(
                self,
                task,
                resolved,
                ToolResultPayload::error(
                    input.call_id.clone(),
                    tool_name.to_owned(),
                    reason.to_string(),
                ),
                runtime,
            )
            .await?;
            return Ok(None);
        }
        Ok(Some(tool))
    }

    async fn resolve_abort_identity(
        &self,
        task: &TaskRecord,
        input: Option<&ToolTaskInput>,
    ) -> (String, String) {
        match input {
            Some(inp) => {
                let name = self
                    .extract_model_call(inp)
                    .await
                    .map_or_else(|_| "unknown".to_owned(), |(n, _)| n);
                (inp.call_id.clone(), name)
            }
            None => (
                task.input
                    .get("callId")
                    .and_then(JsonValue::as_str)
                    .unwrap_or("unknown")
                    .to_owned(),
                task.input
                    .get("tool")
                    .and_then(JsonValue::as_str)
                    .unwrap_or("unknown")
                    .to_owned(),
            ),
        }
    }

    async fn run_call_phase(
        &self,
        task: &TaskRecord,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let cid = task.conversation_id;
        let tid = task.id;
        let input = ToolTaskInput::from_json(&task.input)?;
        let (tool_name, raw_args) = self.extract_model_call(&input).await?;
        let agent: AgentState = read_doc_typed(&self.session, cid, DOC_AGENT).await?;
        let resolved = self.extensions.resolve_agent(&agent);

        let Some(tool) = self
            .resolve_and_validate_call(task, &input, &resolved, &tool_name, &raw_args, runtime)
            .await?
        else {
            return Ok(());
        };
        let schema = tool.descriptor().parameters_schema;

        let gate = evaluate_before_tool_gates(self, &resolved, &tool_name, raw_args, runtime).await;
        match gate {
            GateEvaluation::Allow(args) => {
                if let Err(reason) = validate_arguments_against_schema(&args, &schema) {
                    return commit_tool_result(
                        self,
                        task,
                        &resolved,
                        ToolResultPayload::error(input.call_id, tool_name, reason.to_string()),
                        runtime,
                    )
                    .await;
                }
                let intent_safe = tool.descriptor().replay_policy == ReplayPolicy::Safe;
                let cp = ToolCheckpoint::Execute {
                    tool: tool_name,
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
            GateEvaluation::Block(reason) => {
                commit_tool_result(
                    self,
                    task,
                    &resolved,
                    ToolResultPayload::error(input.call_id, tool_name, reason),
                    runtime,
                )
                .await
            }
            GateEvaluation::Sleep { until, signals } => {
                let cp = ToolCheckpoint::Call.to_json()?;
                runtime
                    .commit(CommitOptions::default(), move |w, _cur| {
                        update_slot_status_in_tx(
                            w,
                            cid,
                            tid,
                            ToolSlotStatus::Sleeping,
                            None,
                            true,
                        )?;
                        Ok(Some(NextTaskState::Sleeping {
                            checkpoint: cp,
                            until,
                            signals,
                        }))
                    })
                    .await
            }
        }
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
        let agent: AgentState = read_doc_typed(&self.session, cid, DOC_AGENT).await?;
        let resolved = self.extensions.resolve_agent(&agent);
        let intent_safe = resolved
            .tools
            .get(&tool_name)
            .or_else(|| resolved.callable.get(&tool_name))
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
            match parsed? {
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
            let nested = task
                .input
                .get("nested")
                .and_then(JsonValue::as_bool)
                .unwrap_or(false);
            let input = ToolTaskInput::from_json(&task.input).ok();
            let (call_id, tool_name) = self.resolve_abort_identity(task, input.as_ref()).await;
            let agent: AgentState =
                read_doc_typed(&self.session, task.conversation_id, DOC_AGENT).await?;
            let resolved = self.extensions.resolve_agent(&agent);

            if let Some(
                ToolCheckpoint::Parked {
                    tool: ref tname,
                    arguments: ref args,
                    checkpoint: ref inner_cp,
                }
                | ToolCheckpoint::Execute {
                    tool: ref tname,
                    arguments: ref args,
                    wake: Some(_),
                    checkpoint: Some(ref inner_cp),
                    ..
                },
            ) = parsed_cp
                && let Some(handler) = resolved
                    .tools
                    .get(tname)
                    .or_else(|| resolved.callable.get(tname))
            {
                let ctx = self.extensions.tool_context(
                    runtime,
                    ToolContextOptions {
                        call_id: call_id.clone(),
                        wake: None,
                        checkpoint: Some(inner_cp.clone()),
                        caller_is_unsafe: handler.descriptor().replay_policy
                            == ReplayPolicy::Unsafe,
                        allow_nested_tools: true,
                    },
                );
                let _ignored = handler.cancel(args, &*ctx).await;
            }

            if nested {
                let cid = task.conversation_id;
                let tid = task.id;
                return runtime
                    .commit(CommitOptions::default(), move |w, _cur| {
                        update_slot_status_in_tx(w, cid, tid, ToolSlotStatus::Done, None, false)?;
                        Ok(Some(NextTaskState::Terminal {
                            outcome: pcode_durable_engine::TaskOutcome::Aborted {
                                reason: Some("aborted".to_owned()),
                                result: None,
                            },
                        }))
                    })
                    .await;
            }

            commit_tool_result(
                self,
                task,
                &resolved,
                ToolResultPayload {
                    call_id,
                    tool_name,
                    content: "Tool execution aborted".to_owned(),
                    details: None,
                    control: ToolControl::default(),
                    settlement: ToolTaskSettlement::Aborted,
                    diagnostics: Vec::new(),
                    dropped_bytes: 0,
                    dropped_lines: 0,
                },
                runtime,
            )
            .await
        })
    }
}
