//! Built-in `pi.tool` v5 task handler (`spec.md §8.5`, `suspendable/spec.md §4–§5`).

mod execute;
mod gate;

use pcode_delta::{JsonObject, JsonValue};
use pcode_extension::ToolControl;
use pcode_harness_domain::{
    DOC_AGENT, ModelMessage, TASK_TOOL, ToolCheckpoint, ToolSlotStatus, ToolTaskInput,
};
use pcode_harness_public::{AgentState, HarnessSettings};
use pcode_session::{
    BoxFuture, CommitOptions, NextTaskState, Session, SessionError, TaskHandler, TaskRecord,
    TaskRuntime, WakeReason,
};
use std::sync::Arc;

use crate::ExtensionRegistry;
use crate::doc_ops::read_doc_typed;

use self::execute::{commit_tool_result, execute_and_handle_output, update_slot_status_in_tx};
use self::gate::{GateEvaluation, evaluate_before_tool_gates};

/// Built-in `pi.tool` v5 task handler (`spec.md §8.5`, `suspendable/spec.md §4–§5`).
pub struct ToolTaskHandler {
    pub(super) session: Arc<Session>,
    pub(super) extensions: ExtensionRegistry,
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
    /// Creates a `pi.tool` handler wired to `session`, `extensions`, and `settings`.
    #[must_use]
    pub fn new(
        session: Arc<Session>,
        extensions: ExtensionRegistry,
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

    async fn run_call_phase(
        &self,
        task: &TaskRecord,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let cid = task.conversation_id;
        let input = ToolTaskInput::from_json(&task.input)?;
        let (tool_name, raw_args) = self.extract_model_call(&input).await?;
        let agent: AgentState = read_doc_typed(&self.session, cid, DOC_AGENT).await?;
        let resolved = self.extensions.resolve_agent(&agent);

        if !input.offered {
            return commit_tool_result(
                self,
                task,
                &resolved,
                &input.call_id,
                &tool_name,
                format!("Tool `{tool_name}` was not offered in this turn (tool_unavailable)"),
                None,
                true,
                ToolControl::default(),
                false,
                runtime,
            )
            .await;
        }

        let Some(tool) = resolved.tools.get(&tool_name).cloned() else {
            return commit_tool_result(
                self,
                task,
                &resolved,
                &input.call_id,
                &tool_name,
                format!("Tool `{tool_name}` is not available"),
                None,
                true,
                ToolControl::default(),
                false,
                runtime,
            )
            .await;
        };

        let gate = evaluate_before_tool_gates(self, &resolved, &tool_name, raw_args, runtime).await;
        match gate {
            GateEvaluation::Allow(args) => {
                execute_and_handle_output(
                    self,
                    task,
                    &resolved,
                    &tool,
                    &input.call_id,
                    &tool_name,
                    args,
                    None,
                    None,
                    runtime,
                )
                .await
            }
            GateEvaluation::Block(reason) => {
                commit_tool_result(
                    self,
                    task,
                    &resolved,
                    &input.call_id,
                    &tool_name,
                    reason,
                    None,
                    true,
                    ToolControl::default(),
                    false,
                    runtime,
                )
                .await
            }
            GateEvaluation::Sleep { until, signals } => {
                let tid = task.id;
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
        let input = ToolTaskInput::from_json(&task.input)?;
        let agent: AgentState = read_doc_typed(&self.session, cid, DOC_AGENT).await?;
        let resolved = self.extensions.resolve_agent(&agent);
        let Some(tool) = resolved.tools.get(&tool_name).cloned() else {
            return commit_tool_result(
                self,
                task,
                &resolved,
                &input.call_id,
                &tool_name,
                format!("Tool `{tool_name}` is no longer available after park"),
                None,
                true,
                ToolControl::default(),
                false,
                runtime,
            )
            .await;
        };

        execute_and_handle_output(
            self,
            task,
            &resolved,
            &tool,
            &input.call_id,
            &tool_name,
            args,
            wake,
            Some(tool_cp),
            runtime,
        )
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
        _checkpoint: &'a JsonValue,
        runtime: &'a TaskRuntime,
    ) -> BoxFuture<'a, Result<(), SessionError>> {
        Box::pin(async move {
            let input = ToolTaskInput::from_json(&task.input).ok();
            let (call_id, tool_name) = match input {
                Some(ref inp) => {
                    let name = self
                        .extract_model_call(inp)
                        .await
                        .map_or_else(|_| "unknown".to_owned(), |(n, _)| n);
                    (inp.call_id.clone(), name)
                }
                None => ("unknown".to_owned(), "unknown".to_owned()),
            };
            let agent: AgentState =
                read_doc_typed(&self.session, task.conversation_id, DOC_AGENT).await?;
            let resolved = self.extensions.resolve_agent(&agent);
            commit_tool_result(
                self,
                task,
                &resolved,
                &call_id,
                &tool_name,
                "Tool execution aborted".to_owned(),
                None,
                true,
                ToolControl::default(),
                true,
                runtime,
            )
            .await
        })
    }
}
