mod stream;

use pcode_contracts_core::{ConversationId, EntryId, TaskId};
use pcode_durable_engine::{
    CommitOptions, JoinPolicy, NextTaskState, SessionError, TaskOwnership, TaskRecord, TaskRuntime,
};
use pcode_harness_domain::{
    AssistantStopReason, DOC_AGENT, DOC_LIVE, DOC_PROVIDER, GenerationCheckpoint, LiveState,
    ModelMessage, PrepareTrigger, ProviderState, live_doc_spec,
};
use pcode_harness_public::{AgentState, CompactionReason, RunFailureReason};
use serde_json::json;
use std::sync::Arc;

use crate::commands::spawn_compaction_in_tx;
use crate::shared::doc_ops::{conv_doc_addr, mutate_doc_in_tx, read_doc_typed};
use crate::shared::model_types::{
    DeferredHandle, DeferredPollOutcome, ModelCallOptions, ModelProviderError,
    ModelProviderErrorKind, ModelRef, ModelRequest, ModelResponse, ResolvedAgent,
    ToolContextOptions,
};

use super::GenerationTaskHandler;

use self::stream::{
    OwnedGenerationHookContext, build_on_payload_transform, build_stream_sink,
    run_before_request_hooks,
};

fn apply_agent_request_params(request: &mut ModelRequest, agent: &AgentState) {
    request.max_tokens = agent.max_tokens;
    request.temperature = agent
        .temperature
        .map(pcode_extension::SamplingTemperature::get);
    request.thinking_level.clone_from(&agent.thinking_level);
    request.thinking_budgets = agent.thinking_budgets;
    request.cache_retention = agent.cache_retention;
    request.sampling_params.clone_from(&agent.sampling_params);
}

pub(super) fn context_has_pending_prompt(messages: &[ModelMessage]) -> bool {
    for msg in messages.iter().rev() {
        if msg.is_system() {
            continue;
        }
        return msg.is_pending_prompt();
    }
    false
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
            trigger: PrepareTrigger::Fresh,
            compacted,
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
        let ceiling =
            crate::shared::doc_ops::resolve_agent_ceiling_session(&self.session, cid).await?;
        let resolved = self
            .extensions
            .resolve_agent_with_ceiling(&agent, ceiling.as_ref());
        let offered_tools: Vec<String> = resolved.tools.keys().cloned().collect();
        let deferred_handle = self.parse_deferred_handle(&model, &handle);
        let options = ModelCallOptions {
            cancel: runtime.cancel_token(),
            on_payload: None,
        };

        match self
            .provider
            .fetch_deferred(&deferred_handle, &options)
            .await
        {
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
                self.dispatch_response(task, &resolved, &model, *response, offered_tools, runtime)
                    .await
            }
            Ok(_) => {
                self.fail_run(
                    task,
                    runtime,
                    RunFailureReason::ModelError,
                    Some("unsupported deferred poll outcome".to_owned()),
                )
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
        match err.kind() {
            ModelProviderErrorKind::Cancelled if runtime.is_cancelled() => {
                Err(SessionError::InvocationEnded)
            }
            ModelProviderErrorKind::MissingModel => {
                self.fail_run(
                    task,
                    runtime,
                    RunFailureReason::NoModel,
                    Some(err.to_string()),
                )
                .await
            }
            ModelProviderErrorKind::ContextOverflow if compacted.is_none() => {
                let detail = err.detail().map_or_else(|| err.to_string(), str::to_owned);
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
                            trigger: PrepareTrigger::PostOverflowCompaction {
                                task_id: comp_id,
                                overflow_error: detail,
                            },
                            compacted: Some(comp_id),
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
            ModelProviderErrorKind::Retryable if attempt < self.settings.retry.max_retries => {
                let delay = self.settings.retry.delay_ms(attempt);
                let until = runtime.now_ms().saturating_add(delay);
                let cp = GenerationCheckpoint::Retry {
                    attempt: attempt.saturating_add(1),
                    compacted,
                    until,
                    error: err.detail().map_or_else(|| err.to_string(), str::to_owned),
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
            ModelProviderErrorKind::Cancelled
            | ModelProviderErrorKind::ContextOverflow
            | ModelProviderErrorKind::Retryable
            | ModelProviderErrorKind::Fatal => {
                self.fail_run(
                    task,
                    runtime,
                    RunFailureReason::ModelError,
                    Some(err.to_string()),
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
        let cid = task.conversation_id;
        let tid = task.id;
        let hook_ctx = self
            .extensions
            .tool_context(runtime, ToolContextOptions::default());
        for hook in &resolved.hooks {
            if let Err(err) = hook.after_response(&response.message, &*hook_ctx).await {
                self.reporter.emit_extension_error(
                    Some(cid),
                    Some(tid),
                    None,
                    format!("after_response hook failed: {err}"),
                );
            }
        }

        match response.message.stop_reason {
            AssistantStopReason::ToolUse if response.message.has_tool_calls() => {
                self.start_tool_round(task, resolved, model, response, offered_tools, runtime)
                    .await
            }
            AssistantStopReason::Stop
            | AssistantStopReason::Length
            | AssistantStopReason::ToolUse => {
                self.settle_text_answer(task, resolved, model, response, runtime)
                    .await
            }
            AssistantStopReason::Error
            | AssistantStopReason::Aborted
            | AssistantStopReason::Deferred
            | AssistantStopReason::Pending
            | _ => {
                let detail = response.message.error_message.clone().unwrap_or_else(|| {
                    format!(
                        "model response ended with stop reason {}",
                        response.message.stop_reason.as_str()
                    )
                });
                self.fail_run(task, runtime, RunFailureReason::ModelError, Some(detail))
                    .await
            }
        }
    }

    async fn resolve_agent_with_ceiling(
        &self,
        cid: ConversationId,
    ) -> Result<(AgentState, ResolvedAgent), SessionError> {
        let agent: AgentState = read_doc_typed(&self.session, cid, DOC_AGENT).await?;
        let ceiling =
            crate::shared::doc_ops::resolve_agent_ceiling_session(&self.session, cid).await?;
        let resolved = self
            .extensions
            .resolve_agent_with_ceiling(&agent, ceiling.as_ref());
        Ok((agent, resolved))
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
        let tid = task.id;
        let (agent, resolved) = self.resolve_agent_with_ceiling(cid).await?;
        let provider_state: ProviderState =
            read_doc_typed(&self.session, cid, DOC_PROVIDER).await?;
        let derived = self.context_cache.derived_at_shared(cid, cutoff).await?;

        if !context_has_pending_prompt(&derived.messages) {
            return self
                .fail_run(task, runtime, RunFailureReason::NothingToAnswer, None)
                .await;
        }

        let model_ref =
            ModelRef::parse(&model).unwrap_or_else(|| self.settings.default_model.clone());
        let is_root_conversation =
            crate::shared::doc_ops::is_root_conversation(&self.session, cid).await?;
        let hook_ctx = self.extensions.tool_context(
            runtime,
            ToolContextOptions {
                is_root_conversation: Some(is_root_conversation),
                ..ToolContextOptions::default()
            },
        );
        let offered_tools: Vec<String> = resolved.tools.keys().cloned().collect();
        let initial_messages = match Arc::try_unwrap(derived) {
            Ok(owned) => owned.messages,
            Err(shared) => shared.messages.clone(),
        };
        let messages =
            run_before_request_hooks(&resolved, initial_messages, &*hook_ctx, &self.reporter).await;

        let mut request = ModelRequest::new(model_ref.clone(), messages);
        request.tools = resolved
            .tools
            .values()
            .map(|t| t.descriptor().to_model_declaration())
            .collect();
        request.session_id = provider_state.session_id;
        apply_agent_request_params(&mut request, &agent);

        let owned_ctx = Arc::new(OwnedGenerationHookContext {
            session: self.session.clone(),
            extensions: Arc::clone(&self.extensions),
            conversation_id: cid,
            task_id: tid,
            default_model: self.settings.default_model.clone(),
            cancel_token: runtime.cancel_token(),
            is_root_conversation,
        });
        let options = ModelCallOptions {
            cancel: runtime.cancel_token(),
            on_payload: build_on_payload_transform(&resolved, owned_ctx, self.reporter.clone()),
        };

        let final_model_name = request.model.qualified_name();
        let live_addr = conv_doc_addr(cid, DOC_LIVE)?;
        let (on_event, stream_handle) = build_stream_sink(
            self.session.clone(),
            live_addr,
            request.model.clone(),
            agent.thinking_level.clone(),
            self.settings.stream_persist_within_ms,
        );

        let stream_result = self
            .provider
            .complete_streaming(&request, &options, on_event)
            .await;
        stream_handle.flush().await;

        let response = match stream_result {
            Ok(resp) => resp,
            Err(err) => {
                return self
                    .handle_request_error(task, attempt, compacted, err, runtime)
                    .await;
            }
        };

        if let Some(ref deferred) = response.message.deferred
            && response.message.stop_reason == AssistantStopReason::Deferred
        {
            return park_deferred_poll(
                runtime,
                cid,
                attempt,
                compacted,
                final_model_name,
                deferred,
            )
            .await;
        }

        self.dispatch_response(
            task,
            &resolved,
            &final_model_name,
            response,
            offered_tools,
            runtime,
        )
        .await
    }
}

async fn park_deferred_poll(
    runtime: &TaskRuntime,
    cid: ConversationId,
    attempt: u32,
    compacted: Option<TaskId>,
    final_model_name: String,
    deferred: &DeferredHandle,
) -> Result<(), SessionError> {
    let poll_after = deferred.poll_after_ms.unwrap_or(1_000).max(1);
    let until = runtime.now_ms().saturating_add(poll_after);
    let serialized = serde_json::to_string(deferred).unwrap_or_else(|_| {
        json!({
            "provider": deferred.provider,
            "modelId": deferred.model_id,
            "api": deferred.api,
            "id": deferred.id,
        })
        .to_string()
    });
    let cp = GenerationCheckpoint::Poll {
        attempt,
        compacted,
        model: final_model_name,
        handle: serialized,
        until,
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
