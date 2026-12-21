//! Built-in `pi.tool` v5 task handler (`spec.md §8.4`, `harness:INV-03, INV-04`).

use pcode_delta::{JsonObject, JsonValue};
use pcode_extension::{
    AfterToolInput, BeforeToolDecision, ReplayPolicy, ToolControl, ToolExecutionOutput,
    ToolHandler, ToolPark,
};
use pcode_harness_domain::{
    DOC_AGENT, DOC_LIVE, ENTRY_TOOL_RESULT, LiveState, TASK_TOOL, ToolSlotStatus, live_doc_spec,
};
use pcode_harness_public::{AgentState, HarnessSettings};
use pcode_session::{
    BoxFuture, CommitOptions, EntryDraft, EntryId, NextTaskState, Session, SessionError, SignalKey,
    TaskHandler, TaskOutcome, TaskOutcomeError, TaskRecord, TaskRuntime, WakeReason,
};
use serde_json::json;
use std::sync::Arc;

use crate::doc_ops::{read_doc_typed, replace_doc_typed};
use crate::{ExtensionRegistry, ResolvedAgent};

use super::hook_ctx::ScopedTaskContext;

enum GateEvaluation {
    Proceed(JsonObject),
    Block(String),
    Sleep {
        until: Option<u64>,
        signals: Vec<SignalKey>,
    },
}

/// Built-in `pi.tool` v5 task handler (`spec.md §8.4`, `harness:INV-03, INV-04`).
pub struct ToolTaskHandler {
    session: Arc<Session>,
    extensions: ExtensionRegistry,
    settings: HarnessSettings,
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

    async fn extract_model_call(
        &self,
        task: &TaskRecord,
    ) -> Result<(String, String, JsonObject), SessionError> {
        let asst_id = task
            .input
            .get("assistant")
            .and_then(JsonValue::as_u64)
            .and_then(EntryId::new)
            .ok_or_else(|| SessionError::InvalidTaskState {
                detail: "tool task missing assistant entry id".to_owned(),
            })?;
        let call_id = task
            .input
            .get("callId")
            .and_then(JsonValue::as_str)
            .ok_or_else(|| SessionError::InvalidTaskState {
                detail: "tool task missing callId".to_owned(),
            })?
            .to_owned();
        let Some(entry) = self.session.get_entry(asst_id).await? else {
            return Err(SessionError::InvalidTaskState {
                detail: format!("assistant entry {} not found", asst_id.get()),
            });
        };
        if let Some(messages) = entry.model {
            for msg in messages {
                if let Some(calls) = msg.get("toolCalls").and_then(JsonValue::as_array) {
                    for call in calls {
                        if call.get("id").and_then(JsonValue::as_str) == Some(call_id.as_str()) {
                            let name = call
                                .get("name")
                                .and_then(JsonValue::as_str)
                                .unwrap_or("unknown")
                                .to_owned();
                            let args = call
                                .get("arguments")
                                .and_then(JsonValue::as_object)
                                .cloned()
                                .unwrap_or_default();
                            return Ok((call_id, name, args));
                        }
                    }
                }
            }
        }
        Err(SessionError::InvalidTaskState {
            detail: format!("tool call `{call_id}` missing from assistant entry"),
        })
    }

    async fn evaluate_before_tool_gates(
        &self,
        resolved: &ResolvedAgent,
        tool: &Arc<dyn ToolHandler>,
        call_id: &str,
        tool_name: &str,
        mut args: JsonObject,
        runtime: &TaskRuntime,
    ) -> GateEvaluation {
        if let Err(msg) = tool.validate_arguments(&args) {
            return GateEvaluation::Block(format!("Invalid arguments: {msg}"));
        }
        let hook_ctx = ScopedTaskContext {
            session: Arc::clone(&self.session),
            settings: self.settings.clone(),
            runtime,
            call_id: call_id.to_owned(),
            wake: None,
            checkpoint: None,
        };
        for hook in &resolved.hooks {
            match hook.before_tool(tool_name, &args, &hook_ctx).await {
                Ok(BeforeToolDecision::Allow {
                    arguments: Some(patched),
                }) => {
                    args = patched;
                    if let Err(msg) = tool.validate_arguments(&args) {
                        return GateEvaluation::Block(format!("Invalid patched arguments: {msg}"));
                    }
                }
                Ok(BeforeToolDecision::Allow { arguments: None }) => {}
                Ok(BeforeToolDecision::Block { reason }) => return GateEvaluation::Block(reason),
                Ok(BeforeToolDecision::Sleep { until, signals }) => {
                    return GateEvaluation::Sleep { until, signals };
                }
                Err(err) => return GateEvaluation::Block(format!("Tool gate error: {err}")),
            }
        }
        GateEvaluation::Proceed(args)
    }

    async fn run_call_phase(
        &self,
        task: &TaskRecord,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let cid = task.conversation_id;
        let (call_id, tool_name, args) = self.extract_model_call(task).await?;
        let agent: AgentState = read_doc_typed(&self.session, cid, DOC_AGENT).await?;
        let resolved = self.extensions.resolve_agent(&agent);

        let Some(tool) = resolved.tools.get(&tool_name).cloned() else {
            return self
                .commit_tool_result(
                    task,
                    &resolved,
                    &call_id,
                    &tool_name,
                    format!("Tool `{tool_name}` is unavailable"),
                    None,
                    true,
                    ToolControl::default(),
                    false,
                    runtime,
                )
                .await;
        };

        match self
            .evaluate_before_tool_gates(&resolved, &tool, &call_id, &tool_name, args, runtime)
            .await
        {
            GateEvaluation::Proceed(final_args) => {
                self.commit_intent_and_execute(
                    task, &resolved, &tool, &call_id, &tool_name, final_args, None, None, runtime,
                )
                .await
            }
            GateEvaluation::Block(reason) => {
                self.commit_tool_result(
                    task,
                    &resolved,
                    &call_id,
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
                let mut live: LiveState = read_doc_typed(&self.session, cid, DOC_LIVE).await?;
                set_slot_status(&mut live, task.id, ToolSlotStatus::Sleeping, None);
                runtime
                    .commit(CommitOptions::default(), move |w, _cur| {
                        replace_doc_typed(w, cid, &live_doc_spec(), &live)?;
                        Ok(Some(NextTaskState::Sleeping {
                            checkpoint: json!({ "phase": "call" }),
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
        checkpoint: &JsonValue,
        wake: Option<&WakeReason>,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let cid = task.conversation_id;
        let (call_id, fallback_name, fallback_args) = self.extract_model_call(task).await?;
        let tool_name = checkpoint
            .get("tool")
            .and_then(JsonValue::as_str)
            .map_or(fallback_name, str::to_owned);
        let args = checkpoint
            .get("arguments")
            .and_then(JsonValue::as_object)
            .cloned()
            .unwrap_or(fallback_args);
        let tool_cp = checkpoint.get("checkpoint").cloned();

        let agent: AgentState = read_doc_typed(&self.session, cid, DOC_AGENT).await?;
        let resolved = self.extensions.resolve_agent(&agent);
        let Some(tool) = resolved.tools.get(&tool_name).cloned() else {
            return self
                .commit_tool_result(
                    task,
                    &resolved,
                    &call_id,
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

        self.commit_intent_and_execute(
            task,
            &resolved,
            &tool,
            &call_id,
            &tool_name,
            args,
            wake.cloned(),
            tool_cp,
            runtime,
        )
        .await
    }

    async fn run_execute_recovery(
        &self,
        task: &TaskRecord,
        checkpoint: &JsonValue,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let cid = task.conversation_id;
        let (call_id, fallback_name, fallback_args) = self.extract_model_call(task).await?;
        let tool_name = checkpoint
            .get("tool")
            .and_then(JsonValue::as_str)
            .map_or(fallback_name, str::to_owned);
        let args = checkpoint
            .get("arguments")
            .and_then(JsonValue::as_object)
            .cloned()
            .unwrap_or(fallback_args);
        let stored_policy = checkpoint
            .get("replay")
            .and_then(|v| serde_json::from_value::<ReplayPolicy>(v.clone()).ok())
            .unwrap_or(ReplayPolicy::Unsafe);
        let stored_wake = checkpoint
            .get("wake")
            .and_then(|v| serde_json::from_value::<WakeReason>(v.clone()).ok());
        let stored_cp = checkpoint.get("checkpoint").cloned();

        let agent: AgentState = read_doc_typed(&self.session, cid, DOC_AGENT).await?;
        let resolved = self.extensions.resolve_agent(&agent);
        let tool_opt = resolved.tools.get(&tool_name).cloned();

        if let Some(ref tool) = tool_opt
            && stored_policy == ReplayPolicy::Safe
            && tool.descriptor().replay_policy == ReplayPolicy::Safe
        {
            return self
                .execute_and_settle(
                    task,
                    &resolved,
                    tool,
                    &call_id,
                    &tool_name,
                    &args,
                    stored_wake,
                    stored_cp,
                    runtime,
                )
                .await;
        }

        if stored_wake.is_some()
            && let Some(ref tool) = tool_opt
        {
            let ctx = ScopedTaskContext {
                session: Arc::clone(&self.session),
                settings: self.settings.clone(),
                runtime,
                call_id: call_id.clone(),
                wake: stored_wake,
                checkpoint: stored_cp,
            };
            let _ignored = tool.cancel(&args, &ctx).await;
        }

        self.commit_tool_result(
            task,
            &resolved,
            &call_id,
            &tool_name,
            format!("Tool `{tool_name}` was interrupted by a host restart and is not replay-safe"),
            None,
            true,
            ToolControl::default(),
            false,
            runtime,
        )
        .await
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "intent commit and execution share resolved call metadata"
    )]
    async fn commit_intent_and_execute(
        &self,
        task: &TaskRecord,
        resolved: &ResolvedAgent,
        tool: &Arc<dyn ToolHandler>,
        call_id: &str,
        tool_name: &str,
        args: JsonObject,
        wake: Option<WakeReason>,
        tool_cp: Option<JsonValue>,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let cid = task.conversation_id;
        let policy = tool.descriptor().replay_policy;
        let mut live: LiveState = read_doc_typed(&self.session, cid, DOC_LIVE).await?;
        set_slot_status(&mut live, task.id, ToolSlotStatus::Running, None);
        let intent_cp = json!({
            "phase": "execute",
            "tool": tool_name,
            "arguments": args,
            "replay": policy,
            "wake": wake,
            "checkpoint": tool_cp,
        });
        runtime
            .commit(CommitOptions::default(), move |w, _cur| {
                replace_doc_typed(w, cid, &live_doc_spec(), &live)?;
                Ok(Some(NextTaskState::Running {
                    checkpoint: intent_cp,
                }))
            })
            .await?;

        self.execute_and_settle(
            task, resolved, tool, call_id, tool_name, &args, wake, tool_cp, runtime,
        )
        .await
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "tool execution and settlement require call metadata, wake, and runtime"
    )]
    async fn execute_and_settle(
        &self,
        task: &TaskRecord,
        resolved: &ResolvedAgent,
        tool: &Arc<dyn ToolHandler>,
        call_id: &str,
        tool_name: &str,
        args: &JsonObject,
        wake: Option<WakeReason>,
        tool_cp: Option<JsonValue>,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let cid = task.conversation_id;
        let policy = tool.descriptor().replay_policy;
        let ctx = ScopedTaskContext {
            session: Arc::clone(&self.session),
            settings: self.settings.clone(),
            runtime,
            call_id: call_id.to_owned(),
            wake,
            checkpoint: tool_cp,
        };

        match tool.execute(args, &ctx).await {
            Ok(ToolExecutionOutput::Result {
                content,
                details,
                is_error,
                control,
            }) => {
                self.commit_tool_result(
                    task, resolved, call_id, tool_name, content, details, is_error, control, true,
                    runtime,
                )
                .await
            }
            Ok(ToolExecutionOutput::Park(park)) => {
                let mut live: LiveState = read_doc_typed(&self.session, cid, DOC_LIVE).await?;
                let next_state = match park {
                    ToolPark::Sleeping {
                        until,
                        signals,
                        checkpoint,
                    } => {
                        set_slot_status(&mut live, task.id, ToolSlotStatus::Sleeping, None);
                        NextTaskState::Sleeping {
                            checkpoint: json!({
                                "phase": "parked",
                                "tool": tool_name,
                                "arguments": args,
                                "replay": policy,
                                "checkpoint": checkpoint,
                            }),
                            until,
                            signals,
                        }
                    }
                    ToolPark::Waiting {
                        on,
                        policy: join_policy,
                        checkpoint,
                    } => {
                        set_slot_status(&mut live, task.id, ToolSlotStatus::Waiting, None);
                        NextTaskState::Waiting {
                            checkpoint: json!({
                                "phase": "parked",
                                "tool": tool_name,
                                "arguments": args,
                                "replay": policy,
                                "checkpoint": checkpoint,
                            }),
                            on,
                            policy: join_policy,
                        }
                    }
                };
                runtime
                    .commit(CommitOptions::default(), move |w, _cur| {
                        replace_doc_typed(w, cid, &live_doc_spec(), &live)?;
                        Ok(Some(next_state))
                    })
                    .await
            }
            Err(err_msg) => {
                self.commit_tool_result(
                    task,
                    resolved,
                    call_id,
                    tool_name,
                    format!("Tool error: {err_msg}"),
                    None,
                    true,
                    ToolControl::default(),
                    false,
                    runtime,
                )
                .await
            }
        }
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "result commit runs afterTool hooks and writes entry, slot, and task outcome atomically"
    )]
    async fn commit_tool_result(
        &self,
        task: &TaskRecord,
        resolved: &ResolvedAgent,
        call_id: &str,
        tool_name: &str,
        mut content: String,
        details: Option<JsonValue>,
        mut is_error: bool,
        control: ToolControl,
        complete_task: bool,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let cid = task.conversation_id;
        let tid = task.id;
        let hook_ctx = ScopedTaskContext {
            session: Arc::clone(&self.session),
            settings: self.settings.clone(),
            runtime,
            call_id: call_id.to_owned(),
            wake: None,
            checkpoint: None,
        };
        for hook in &resolved.hooks {
            let input = AfterToolInput {
                tool_name: tool_name.to_owned(),
                call_id: call_id.to_owned(),
                content: content.clone(),
                is_error,
                details: details.clone(),
            };
            if let Ok(dec) = hook.after_tool(&input, &hook_ctx).await {
                if let Some(new_content) = dec.content {
                    content = new_content;
                }
                if let Some(new_err) = dec.is_error {
                    is_error = new_err;
                }
            }
        }

        let mut live: LiveState = read_doc_typed(&self.session, cid, DOC_LIVE).await?;
        let call_id_owned = call_id.to_owned();
        let tool_name_owned = tool_name.to_owned();
        let now_ms = runtime.now_ms();
        let duration_ms = task.started_at.map_or(0, |s| now_ms.saturating_sub(s));

        runtime
            .commit(CommitOptions::default(), move |w, _cur| {
                let entry_id = w.append_entry(
                    cid,
                    EntryDraft {
                        kind: ENTRY_TOOL_RESULT.to_owned(),
                        model: Some(vec![json!({
                            "role": "toolResult",
                            "toolCallId": call_id_owned,
                            "toolName": tool_name_owned,
                            "content": content,
                            "details": details,
                            "isError": is_error,
                            "durationMs": duration_ms,
                            "timestamp": now_ms,
                        })]),
                        data: None,
                        head: None,
                        edits: Vec::new(),
                        by_task_id: Some(tid),
                    },
                )?;
                set_slot_status(&mut live, tid, ToolSlotStatus::Done, Some(entry_id));
                replace_doc_typed(w, cid, &live_doc_spec(), &live)?;

                let outcome = if complete_task {
                    TaskOutcome::Completed {
                        result: json!({
                            "kind": "model",
                            "entryId": entry_id.get(),
                            "control": control,
                        }),
                    }
                } else {
                    TaskOutcome::Failed {
                        error: TaskOutcomeError {
                            message: content,
                            detail: None,
                        },
                        result: Some(json!({ "kind": "model", "entryId": entry_id.get() })),
                    }
                };
                Ok(Some(NextTaskState::Terminal { outcome }))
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
        Ok(json!({ "phase": "call" }))
    }

    fn run_phase<'a>(
        &'a self,
        task: &'a TaskRecord,
        checkpoint: &'a JsonValue,
        wake: Option<&'a WakeReason>,
        runtime: &'a TaskRuntime,
    ) -> BoxFuture<'a, Result<(), SessionError>> {
        let phase = checkpoint
            .get("phase")
            .and_then(JsonValue::as_str)
            .unwrap_or("call")
            .to_owned();
        Box::pin(async move {
            match phase.as_str() {
                "call" => self.run_call_phase(task, runtime).await,
                "parked" => self.run_parked_phase(task, checkpoint, wake, runtime).await,
                "execute" => self.run_execute_recovery(task, checkpoint, runtime).await,
                _ => Err(SessionError::InvalidTaskState {
                    detail: format!("unknown pi.tool phase `{phase}`"),
                }),
            }
        })
    }

    fn run_abort<'a>(
        &'a self,
        task: &'a TaskRecord,
        checkpoint: &'a JsonValue,
        runtime: &'a TaskRuntime,
    ) -> BoxFuture<'a, Result<(), SessionError>> {
        let cid = task.conversation_id;
        let tid = task.id;
        let phase = checkpoint
            .get("phase")
            .and_then(JsonValue::as_str)
            .unwrap_or("call")
            .to_owned();
        let stored_cp = checkpoint.get("checkpoint").cloned();
        let has_wake = checkpoint.get("wake").is_some_and(|v| !v.is_null());

        Box::pin(async move {
            let (call_id, tool_name, args) =
                self.extract_model_call(task).await.unwrap_or_else(|_| {
                    (
                        "unknown".to_owned(),
                        "unknown".to_owned(),
                        JsonObject::new(),
                    )
                });
            let agent: AgentState = read_doc_typed(&self.session, cid, DOC_AGENT).await?;
            let resolved = self.extensions.resolve_agent(&agent);
            if (phase == "parked" || (phase == "execute" && has_wake))
                && let Some(tool) = resolved.tools.get(&tool_name)
            {
                let ctx = ScopedTaskContext {
                    session: Arc::clone(&self.session),
                    settings: self.settings.clone(),
                    runtime,
                    call_id: call_id.clone(),
                    wake: None,
                    checkpoint: stored_cp,
                };
                let _cancelled = tool.cancel(&args, &ctx).await;
            }

            let mut live: LiveState = read_doc_typed(&self.session, cid, DOC_LIVE).await?;
            let now_ms = runtime.now_ms();
            runtime
                .commit(CommitOptions::default(), move |w, _cur| {
                    let entry_id = w.append_entry(
                        cid,
                        EntryDraft {
                            kind: ENTRY_TOOL_RESULT.to_owned(),
                            model: Some(vec![json!({
                                "role": "toolResult",
                                "toolCallId": call_id,
                                "toolName": tool_name,
                                "content": "Tool execution aborted",
                                "isError": true,
                                "timestamp": now_ms,
                            })]),
                            data: None,
                            head: None,
                            edits: Vec::new(),
                            by_task_id: Some(tid),
                        },
                    )?;
                    set_slot_status(&mut live, tid, ToolSlotStatus::Done, Some(entry_id));
                    replace_doc_typed(w, cid, &live_doc_spec(), &live)?;
                    Ok(Some(NextTaskState::Terminal {
                        outcome: TaskOutcome::Aborted {
                            reason: Some("aborted".to_owned()),
                            result: Some(json!({ "kind": "model", "entryId": entry_id.get() })),
                        },
                    }))
                })
                .await
        })
    }
}

fn set_slot_status(
    live: &mut LiveState,
    task_id: pcode_session::TaskId,
    status: ToolSlotStatus,
    result_entry_id: Option<EntryId>,
) {
    for slot in &mut live.tools {
        if slot.task_id == task_id {
            slot.status = status;
            if matches!(status, ToolSlotStatus::Sleeping | ToolSlotStatus::Waiting) {
                slot.output.clear();
            }
            if let Some(eid) = result_entry_id {
                slot.result_entry_id = Some(eid);
            }
        }
    }
}
