//! `Request`, `Retry`, and `Poll` phases of `pcode.generation`: streaming deferred progress to
//! `pcode.live`, `beforeRequest`/`beforeProviderRequest`/`afterResponse` hooks, `pcode.provider.sessionId`
//! pass-through, exponential retry backoff, deferred provider polling, and overflow compaction.

use pcode_delta::JsonValue;
use pcode_extension::ToolDescriptor;
use pcode_harness_domain::{
    AssistantStopReason, DOC_AGENT, DOC_PROVIDER, GenerationCheckpoint, LiveGenerationMessage,
    LiveState, ModelMessage, ProviderState, live_doc_spec,
};
use pcode_harness_public::{AgentState, CompactionReason, RunFailureReason};
use pcode_session::{
    CommitOptions, ConversationId, EntryId, JoinPolicy, NextTaskState, Persistence, Session,
    SessionError, TaskId, TaskOwnership, TaskRecord, TaskRuntime, derive_context,
};
use std::sync::{Arc, Mutex};

use crate::commands::spawn_compaction_in_tx;
use crate::doc_ops::{load_visible_entries, mutate_doc_in_tx, read_doc_typed};
use crate::tasks::hook_ctx::ScopedTaskContext;
use crate::{
    DeferredPollOutcome, ModelProviderError, ModelRequest, ModelResponse, ModelStreamSink,
    ResolvedAgent,
};

use super::GenerationTaskHandler;

fn context_has_pending_prompt(messages: &[JsonValue]) -> bool {
    for raw in messages.iter().rev() {
        let Some(msg) = ModelMessage::from_json(raw) else {
            continue;
        };
        if msg.is_system() {
            continue;
        }
        return msg.is_pending_prompt();
    }
    false
}

fn build_stream_sink(
    session: Arc<Session>,
    cid: ConversationId,
    model: String,
    within_ms: u64,
) -> ModelStreamSink {
    let acc = Arc::new(Mutex::new(String::new()));
    Arc::new(move |chunk: String| {
        let session = Arc::clone(&session);
        let model_name = model.clone();
        let acc_inner = Arc::clone(&acc);
        Box::pin(async move {
            let snapshot = {
                let Ok(mut guard) = acc_inner.lock() else {
                    return;
                };
                guard.push_str(&chunk);
                guard.clone()
            };
            let _ignored = session
                .commit(
                    CommitOptions {
                        persistence: Persistence::Deferred { within_ms },
                    },
                    async move |tx| {
                        tx.write(move |w| {
                            mutate_doc_in_tx::<LiveState, _, _>(w, cid, &live_doc_spec(), |live| {
                                live.generation_message = Some(LiveGenerationMessage {
                                    model: model_name,
                                    content: snapshot,
                                });
                                Ok(())
                            })
                        })
                    },
                )
                .await;
        })
    })
}

async fn build_hooked_request(
    resolved: &ResolvedAgent,
    agent: &AgentState,
    session_id: Option<String>,
    model: String,
    mut messages: Vec<JsonValue>,
    hook_ctx: &ScopedTaskContext<'_>,
) -> ModelRequest {
    for hook in &resolved.hooks {
        if let Ok(rewritten) = hook.before_request(messages.clone(), hook_ctx).await {
            messages = rewritten;
        }
    }
    let tools: Vec<ToolDescriptor> = resolved.tools.values().map(|t| t.descriptor()).collect();
    let mut payload_val = serde_json::json!({
        "model": model,
        "messages": messages,
        "sessionId": session_id,
        "thinkingLevel": agent.thinking_level,
    });
    for hook in &resolved.hooks {
        if let Ok(rewritten) = hook
            .before_provider_request(payload_val.clone(), hook_ctx)
            .await
        {
            payload_val = rewritten;
        }
    }
    let final_messages = payload_val
        .get("messages")
        .and_then(JsonValue::as_array)
        .cloned()
        .unwrap_or(messages);
    let final_model = payload_val
        .get("model")
        .and_then(JsonValue::as_str)
        .map_or(model, str::to_owned);
    ModelRequest {
        model: final_model,
        messages: final_messages,
        tools,
        session_id,
        thinking_level: agent.thinking_level.clone(),
    }
}

fn stop_reason_tag(stop: AssistantStopReason) -> &'static str {
    match stop {
        AssistantStopReason::Stop => "stop",
        AssistantStopReason::ToolUse => "toolUse",
        AssistantStopReason::Length => "length",
        AssistantStopReason::Aborted => "aborted",
        AssistantStopReason::Error => "error",
    }
}

impl GenerationTaskHandler {
    pub(super) async fn run_retry(
        &self,
        attempt: u32,
        compacted: Option<TaskId>,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let cp = GenerationCheckpoint::Prepare {
            attempt,
            compacted,
            overflow: None,
            threshold: false,
        }
        .to_json()?;
        runtime
            .commit(CommitOptions::default(), move |_w, _cur| {
                Ok(Some(NextTaskState::Running { checkpoint: cp }))
            })
            .await
    }

    pub(super) async fn run_poll(
        &self,
        task: &TaskRecord,
        attempt: u32,
        compacted: Option<TaskId>,
        model: String,
        handle: String,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let cid = task.conversation_id;
        let agent: AgentState = read_doc_typed(&self.session, cid, DOC_AGENT).await?;
        let resolved = self.extensions.resolve_agent(&agent);
        let offered_tools: Vec<String> = resolved.tools.keys().cloned().collect();

        match self.provider.fetch_deferred(&handle).await {
            Ok(DeferredPollOutcome::Pending { next_poll_ms }) => {
                let until = runtime.now_ms().saturating_add(next_poll_ms.max(1));
                let cp = GenerationCheckpoint::Poll {
                    attempt,
                    compacted,
                    model,
                    handle,
                    until,
                }
                .to_json()?;
                runtime
                    .commit(CommitOptions::default(), move |_w, _cur| {
                        Ok(Some(NextTaskState::Sleeping {
                            checkpoint: cp,
                            until: Some(until),
                            signals: Vec::new(),
                        }))
                    })
                    .await
            }
            Ok(DeferredPollOutcome::Ready(response)) => {
                self.dispatch_response(task, &resolved, &model, response, offered_tools, runtime)
                    .await
            }
            Err(err) => {
                self.handle_request_error(task, attempt, compacted, err, runtime)
                    .await
            }
        }
    }

    async fn handle_request_error(
        &self,
        task: &TaskRecord,
        attempt: u32,
        compacted: Option<TaskId>,
        err: ModelProviderError,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let cid = task.conversation_id;
        let tid = task.id;
        match err {
            ModelProviderError::ContextOverflow { detail } if compacted.is_none() => {
                runtime
                    .commit(CommitOptions::default(), move |w, _cur| {
                        mutate_doc_in_tx::<LiveState, _, _>(w, cid, &live_doc_spec(), |live| {
                            live.generation_message = None;
                            Ok(())
                        })?;
                        let comp_id = spawn_compaction_in_tx(
                            w,
                            cid,
                            TaskOwnership::Task(tid),
                            CompactionReason::Overflow,
                            None,
                        )?;
                        let cp = GenerationCheckpoint::Prepare {
                            attempt,
                            compacted: Some(comp_id),
                            overflow: Some(detail),
                            threshold: false,
                        }
                        .to_json()?;
                        Ok(Some(NextTaskState::Waiting {
                            checkpoint: cp,
                            on: vec![comp_id],
                            policy: JoinPolicy::AllSettled,
                        }))
                    })
                    .await
            }
            ModelProviderError::Retryable { detail }
                if attempt < self.settings.retry.max_retries =>
            {
                let delay = self.settings.retry.delay_ms(attempt);
                let until = runtime.now_ms().saturating_add(delay);
                let cp = GenerationCheckpoint::Retry {
                    attempt: attempt.saturating_add(1),
                    compacted,
                    until,
                    error: detail,
                }
                .to_json()?;
                runtime
                    .commit(CommitOptions::default(), move |w, _cur| {
                        mutate_doc_in_tx::<LiveState, _, _>(w, cid, &live_doc_spec(), |live| {
                            live.generation_message = None;
                            Ok(())
                        })?;
                        Ok(Some(NextTaskState::Sleeping {
                            checkpoint: cp,
                            until: Some(until),
                            signals: Vec::new(),
                        }))
                    })
                    .await
            }
            other @ (ModelProviderError::Retryable { .. }
            | ModelProviderError::ContextOverflow { .. }
            | ModelProviderError::Fatal { .. }) => {
                self.fail_run(
                    task,
                    runtime,
                    RunFailureReason::ModelError,
                    Some(other.to_string()),
                )
                .await
            }
        }
    }

    async fn dispatch_response(
        &self,
        task: &TaskRecord,
        resolved: &ResolvedAgent,
        model: &str,
        response: ModelResponse,
        offered_tools: Vec<String>,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let hook_ctx = ScopedTaskContext::new(
            Arc::clone(&self.session),
            self.settings.clone(),
            runtime,
            String::new(),
            None,
            None,
        );
        let tag = stop_reason_tag(response.stop_reason);
        for hook in &resolved.hooks {
            let _ignored = hook
                .after_response(tag, &response.content, response.tool_calls.len(), &hook_ctx)
                .await;
        }

        match response.stop_reason {
            AssistantStopReason::ToolUse if !response.tool_calls.is_empty() => {
                self.start_tool_round(task, model, response, offered_tools, runtime)
                    .await
            }
            AssistantStopReason::Stop
            | AssistantStopReason::Length
            | AssistantStopReason::ToolUse
            | AssistantStopReason::Aborted
            | AssistantStopReason::Error => {
                self.settle_text_answer(task, resolved, model, response, runtime)
                    .await
            }
        }
    }

    pub(super) async fn run_request(
        &self,
        task: &TaskRecord,
        attempt: u32,
        compacted: Option<TaskId>,
        model: String,
        cutoff: Option<EntryId>,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let cid = task.conversation_id;
        let agent: AgentState = read_doc_typed(&self.session, cid, DOC_AGENT).await?;
        let provider_state: ProviderState =
            read_doc_typed(&self.session, cid, DOC_PROVIDER).await?;
        let resolved = self.extensions.resolve_agent(&agent);
        let visible = load_visible_entries(&self.session, cid, cutoff).await?;
        let derived = derive_context(&visible);

        if !context_has_pending_prompt(&derived.messages) {
            return self
                .fail_run(task, runtime, RunFailureReason::NothingToAnswer, None)
                .await;
        }

        let hook_ctx = ScopedTaskContext::new(
            Arc::clone(&self.session),
            self.settings.clone(),
            runtime,
            String::new(),
            None,
            None,
        );
        let offered_tools: Vec<String> = resolved.tools.keys().cloned().collect();
        let request = build_hooked_request(
            &resolved,
            &agent,
            provider_state.session_id,
            model,
            derived.messages,
            &hook_ctx,
        )
        .await;
        let final_model = request.model.clone();
        let on_chunk = build_stream_sink(
            Arc::clone(&self.session),
            cid,
            final_model.clone(),
            self.settings.stream_persist_within_ms,
        );

        let response = match self.provider.complete_streaming(&request, on_chunk).await {
            Ok(resp) => resp,
            Err(err) => {
                return self
                    .handle_request_error(task, attempt, compacted, err, runtime)
                    .await;
            }
        };

        if let Some(handle) = response.deferred_handle {
            let until = runtime.now_ms().saturating_add(1_000);
            let cp = GenerationCheckpoint::Poll {
                attempt,
                compacted,
                model: final_model,
                handle,
                until,
            }
            .to_json()?;
            return runtime
                .commit(CommitOptions::default(), move |w, _cur| {
                    mutate_doc_in_tx::<LiveState, _, _>(w, cid, &live_doc_spec(), |live| {
                        live.generation_message = None;
                        Ok(())
                    })?;
                    Ok(Some(NextTaskState::Sleeping {
                        checkpoint: cp,
                        until: Some(until),
                        signals: Vec::new(),
                    }))
                })
                .await;
        }

        self.dispatch_response(
            task,
            &resolved,
            &final_model,
            response,
            offered_tools,
            runtime,
        )
        .await
    }
}
