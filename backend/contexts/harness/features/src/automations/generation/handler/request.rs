use pcode_contracts_core::{
    BoxFuture, ConversationId, DocumentAddress, EntryId, EntryPageQuery, EntryRecord, Page,
    SignalSpec, SignalState, TaskId,
};
use pcode_delta::{Change, JsonObject, JsonValue, Op, apply};
use pcode_durable_engine::{
    CommitOptions, JoinPolicy, NextTaskState, Persistence, Session, SessionError, TaskEnvelopeData,
    TaskOwnership, TaskRecord, TaskRuntime, TaskStatus,
};
use pcode_extension::{AgentSnapshot, ExtensionError, HookContext};
use pcode_harness_domain::{
    AssistantStopReason, DOC_AGENT, DOC_LIVE, DOC_PROVIDER, GenerationCheckpoint,
    LiveGenerationMessage, LiveState, ModelMessage, PrepareTrigger, ProviderState,
    apply_stream_event_with_ops, live_doc_spec, set_generation_message_with_ops,
};
use pcode_harness_public::{AgentState, CompactionReason, RunFailureReason};
use pcode_model::{ModelRouter, ModelUsage};
use serde_json::json;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use crate::commands::spawn_compaction_in_tx;
use crate::shared::doc_ops::{
    conv_doc_addr, mutate_doc_in_tx, read_doc_typed, scan_visible_entries_page,
};
use crate::shared::model_types::{
    DeferredPollOutcome, ModelCallOptions, ModelInfo, ModelProviderError, ModelRef, ModelRequest,
    ModelResponse, ModelStreamEvent, ModelStreamSink, PayloadTransformFn, Reporter, ResolvedAgent,
    ToolContextOptions,
};

use super::super::types::GenerationExtensionPort;
use super::GenerationTaskHandler;

pub(super) fn context_has_pending_prompt(messages: &[JsonValue]) -> bool {
    for raw in messages.iter().rev() {
        let Ok(msg) = ModelMessage::from_json(raw) else {
            continue;
        };
        if msg.is_system() {
            continue;
        }
        return msg.is_pending_prompt();
    }
    false
}

struct OwnedGenerationHookContext {
    session: Session,
    extensions: Arc<dyn GenerationExtensionPort>,
    conversation_id: ConversationId,
    task_id: TaskId,
    default_model: ModelRef,
}

impl HookContext for OwnedGenerationHookContext {
    fn conversation_id(&self) -> ConversationId {
        self.conversation_id
    }

    fn task_id(&self) -> TaskId {
        self.task_id
    }

    fn now_ms(&self) -> u64 {
        self.session.clock().now_ms()
    }

    fn read_signal<'a>(
        &'a self,
        spec: &'a SignalSpec,
        key: &'a str,
    ) -> BoxFuture<'a, Result<Option<SignalState>, ExtensionError>> {
        Box::pin(async move {
            let Some(record) = self
                .session
                .get_task_published(self.task_id)
                .await
                .map_err(|err| ExtensionError::unavailable(err.to_string()))?
            else {
                return Ok(None);
            };
            let env = TaskEnvelopeData::from_record(&record)
                .map_err(|err| ExtensionError::execution(err.to_string()))?;
            match env
                .get_signal_memo(spec.name(), key)
                .map_err(|err| ExtensionError::execution(err.to_string()))?
            {
                None => Ok(None),
                Some(pcode_durable_engine::SignalMemoEntry::Expired) => {
                    Ok(Some(SignalState::Expired))
                }
                Some(pcode_durable_engine::SignalMemoEntry::Value { version, value, .. }) => {
                    let migrated = spec
                        .migrate_value(value, version)
                        .map_err(|err| ExtensionError::execution(err.to_string()))?;
                    Ok(Some(SignalState::Value { value: migrated }))
                }
            }
        })
    }

    fn memo_put<'a>(
        &'a self,
        name: &'a str,
        candidate: JsonValue,
    ) -> BoxFuture<'a, Result<JsonValue, ExtensionError>> {
        let key = name.to_owned();
        let tid = self.task_id;
        Box::pin(async move {
            self.session
                .commit(CommitOptions::default(), move |tx| {
                    let Some(mut record) = tx.task(tid)? else {
                        return Err(SessionError::TaskNotFound { id: tid });
                    };
                    if matches!(record.status, TaskStatus::Completing | TaskStatus::Terminal)
                        || record.abort_requested
                    {
                        return Err(SessionError::InvocationEnded);
                    }
                    let mut env = TaskEnvelopeData::from_record(&record)?;
                    if let Some(existing) = env.memos.get(&key) {
                        return Ok(tx.read_only(existing.clone()));
                    }
                    env.memos.insert(key, candidate.clone());
                    tx.write(move |w| {
                        env.write_into(&mut record)?;
                        w.upsert_task(record)?;
                        Ok(candidate)
                    })
                })
                .await
                .map_err(|err| ExtensionError::execution(err.to_string()))
        })
    }

    fn snapshot_doc<'a>(
        &'a self,
        address: &'a DocumentAddress,
    ) -> BoxFuture<'a, Result<Option<Arc<JsonObject>>, ExtensionError>> {
        Box::pin(async move {
            self.session
                .snapshot_doc(address)
                .await
                .map_err(|err| ExtensionError::unavailable(err.to_string()))
        })
    }

    fn get_entry(
        &self,
        entry_id: EntryId,
    ) -> BoxFuture<'_, Result<Option<EntryRecord>, ExtensionError>> {
        Box::pin(async move {
            self.session
                .get_entry(entry_id)
                .await
                .map_err(|err| ExtensionError::unavailable(err.to_string()))
        })
    }

    fn list_entries<'a>(
        &'a self,
        query: &'a EntryPageQuery,
    ) -> BoxFuture<'a, Result<Page<EntryRecord>, ExtensionError>> {
        Box::pin(async move {
            scan_visible_entries_page(&self.session, self.conversation_id, query)
                .await
                .map_err(|err| ExtensionError::unavailable(err.to_string()))
        })
    }

    fn agent_snapshot(&self) -> BoxFuture<'_, Result<AgentSnapshot, ExtensionError>> {
        Box::pin(async move {
            let agent: AgentState = read_doc_typed(&self.session, self.conversation_id, DOC_AGENT)
                .await
                .map_err(|err| ExtensionError::unavailable(err.to_string()))?;
            let resolved = self.extensions.resolve_agent(&agent);
            let effective_model = agent
                .model
                .clone()
                .or_else(|| Some(self.default_model.clone()));
            Ok(resolved.to_agent_snapshot(&agent, effective_model))
        })
    }

    fn models(&self) -> Option<ModelRouter> {
        self.extensions.models()
    }
}

fn new_live_generation_message(
    model: &ModelRef,
    thinking_level: Option<&str>,
) -> LiveGenerationMessage {
    LiveGenerationMessage {
        api: String::new(),
        provider: model.provider().to_owned(),
        model: model.model_id().to_owned(),
        blocks: Vec::new(),
        thinking_level: thinking_level.map(str::to_owned),
        usage: ModelUsage::default(),
        pending_tool_args: BTreeMap::default(),
    }
}

fn apply_ops_to_change(change: &mut Change<'_>, ops: &[Op]) -> Result<(), SessionError> {
    if ops.is_empty() {
        return Ok(());
    }
    let all_appends = ops.iter().all(|op| matches!(op, Op::AppendString { .. }));
    if all_appends {
        for op in ops {
            if let Op::AppendString { path, text } = op {
                change.append_text(path, text)?;
            }
        }
        return Ok(());
    }
    let next_val = apply(Some(change.state().clone()), ops)?;
    *change.state_mut() = next_val;
    Ok(())
}

fn apply_stream_event_to_change(
    change: &mut Change<'_>,
    local_live: &Mutex<Option<LiveState>>,
    event: &ModelStreamEvent,
    model: &ModelRef,
    thinking_level: Option<&str>,
) -> Result<(), SessionError> {
    let has_live_msg = change
        .state()
        .get("generationMessage")
        .is_some_and(JsonValue::is_object);

    if let Ok(mut guard) = local_live.lock() {
        if has_live_msg
            && let Some(ref mut cached_live) = *guard
            && let Some(ops) = apply_stream_event_with_ops(cached_live, event)
            && apply_ops_to_change(change, &ops).is_ok()
        {
            return Ok(());
        }

        let mut live = LiveState::default();
        let mut msg = if has_live_msg {
            change
                .state()
                .get("generationMessage")
                .and_then(|val| serde_json::from_value::<LiveGenerationMessage>(val.clone()).ok())
                .unwrap_or_else(|| new_live_generation_message(model, thinking_level))
        } else {
            new_live_generation_message(model, thinking_level)
        };
        msg.apply_stream_event(event);
        if let Some(ops) = set_generation_message_with_ops(&mut live, Some(msg)) {
            apply_ops_to_change(change, &ops)?;
        }
        *guard = Some(live);
        return Ok(());
    }

    let mut live = LiveState::default();
    let mut msg = if has_live_msg {
        change
            .state()
            .get("generationMessage")
            .and_then(|val| serde_json::from_value::<LiveGenerationMessage>(val.clone()).ok())
            .unwrap_or_else(|| new_live_generation_message(model, thinking_level))
    } else {
        new_live_generation_message(model, thinking_level)
    };
    msg.apply_stream_event(event);
    if let Some(ops) = set_generation_message_with_ops(&mut live, Some(msg)) {
        apply_ops_to_change(change, &ops)?;
    }
    Ok(())
}

fn build_stream_sink(
    session: Session,
    cid: ConversationId,
    model: ModelRef,
    thinking_level: Option<String>,
    within_ms: u64,
) -> ModelStreamSink {
    let live_addr = conv_doc_addr(cid, DOC_LIVE);
    let spec = live_doc_spec();
    let local_live: Arc<Mutex<Option<LiveState>>> = Arc::new(Mutex::new(None));
    Arc::new(move |event: ModelStreamEvent| {
        let session = session.clone();
        let model = model.clone();
        let thinking = thinking_level.clone();
        let addr = live_addr.clone();
        let spec = spec.clone();
        let local_live = Arc::clone(&local_live);
        Box::pin(async move {
            let _ignored = session
                .commit(
                    CommitOptions {
                        persistence: Persistence::Deferred { within_ms },
                    },
                    move |tx| {
                        let Some(doc_id) = tx.find_doc(&addr)?.map(|d| d.record.id) else {
                            return Ok(tx.read_only(()));
                        };
                        tx.write(move |w| {
                            w.change_doc(doc_id, &spec, move |change| {
                                apply_stream_event_to_change(
                                    change,
                                    &local_live,
                                    &event,
                                    &model,
                                    thinking.as_deref(),
                                )
                            })
                        })
                    },
                )
                .await;
        })
    })
}

fn build_on_payload_transform(
    resolved: &ResolvedAgent,
    ctx: Arc<OwnedGenerationHookContext>,
    reporter: Reporter,
) -> Option<PayloadTransformFn> {
    if resolved.hooks.is_empty() {
        return None;
    }
    let hooks = resolved.hooks.clone();
    Some(Arc::new(move |info: &ModelInfo, mut payload: JsonValue| {
        let info_owned = info.clone();
        let hooks = hooks.clone();
        let ctx = Arc::clone(&ctx);
        let reporter = reporter.clone();
        Box::pin(async move {
            for hook in &hooks {
                match hook
                    .before_provider_request(&info_owned, payload.clone(), ctx.as_ref())
                    .await
                {
                    Ok(next) => payload = next,
                    Err(err) => reporter.emit_extension_error(
                        Some(ctx.conversation_id()),
                        Some(ctx.task_id()),
                        None,
                        format!("before_provider_request hook failed: {err}"),
                    ),
                }
            }
            Ok(payload)
        })
    }))
}

async fn run_before_request_hooks(
    resolved: &ResolvedAgent,
    mut messages: Vec<ModelMessage>,
    hook_ctx: &dyn HookContext,
    reporter: &Reporter,
) -> Vec<ModelMessage> {
    for hook in &resolved.hooks {
        match hook.before_request(messages.clone(), hook_ctx).await {
            Ok(rewritten) => messages = rewritten,
            Err(err) => reporter.emit_extension_error(
                Some(hook_ctx.conversation_id()),
                Some(hook_ctx.task_id()),
                None,
                format!("before_request hook failed: {err}"),
            ),
        }
    }
    messages
}

fn decode_derived_messages(raw_messages: &[JsonValue]) -> Vec<ModelMessage> {
    raw_messages
        .iter()
        .filter_map(|raw| ModelMessage::from_json(raw).ok())
        .collect()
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
        let resolved = self.extensions.resolve_agent(&agent);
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
        #[expect(
            clippy::wildcard_enum_match_arm,
            reason = "non_exhaustive ModelProviderError variants fall back to ModelError"
        )]
        match err {
            ModelProviderError::Cancelled if runtime.is_cancelled() => {
                Err(SessionError::InvocationEnded)
            }
            ModelProviderError::ProviderNotFound { .. }
            | ModelProviderError::ModelNotFound { .. } => {
                self.fail_run(
                    task,
                    runtime,
                    RunFailureReason::NoModel,
                    Some(err.to_string()),
                )
                .await
            }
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
            other => {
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
        let agent: AgentState = read_doc_typed(&self.session, cid, DOC_AGENT).await?;
        let provider_state: ProviderState =
            read_doc_typed(&self.session, cid, DOC_PROVIDER).await?;
        let resolved = self.extensions.resolve_agent(&agent);
        let derived = self.context_cache.derived_at(cid, cutoff).await?;

        if !context_has_pending_prompt(&derived.messages) {
            return self
                .fail_run(task, runtime, RunFailureReason::NothingToAnswer, None)
                .await;
        }

        let model_ref =
            ModelRef::parse(&model).unwrap_or_else(|| self.settings.default_model.clone());
        let hook_ctx = self
            .extensions
            .tool_context(runtime, ToolContextOptions::default());
        let offered_tools: Vec<String> = resolved.tools.keys().cloned().collect();
        let messages = run_before_request_hooks(
            &resolved,
            decode_derived_messages(&derived.messages),
            &*hook_ctx,
            &self.reporter,
        )
        .await;

        let mut request = ModelRequest::new(model_ref.clone(), messages);
        request.tools = resolved
            .tools
            .values()
            .map(|t| t.descriptor().to_model_declaration())
            .collect();
        request.session_id = provider_state.session_id;
        request.thinking_level.clone_from(&agent.thinking_level);

        let owned_ctx = Arc::new(OwnedGenerationHookContext {
            session: self.session.clone(),
            extensions: Arc::clone(&self.extensions),
            conversation_id: cid,
            task_id: tid,
            default_model: self.settings.default_model.clone(),
        });
        let options = ModelCallOptions {
            cancel: runtime.cancel_token(),
            on_payload: build_on_payload_transform(&resolved, owned_ctx, self.reporter.clone()),
        };

        let final_model_name = request.model.qualified_name();
        let on_event = build_stream_sink(
            self.session.clone(),
            cid,
            request.model.clone(),
            agent.thinking_level.clone(),
            self.settings.stream_persist_within_ms,
        );

        let response = match self
            .provider
            .complete_streaming(&request, &options, on_event)
            .await
        {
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
    deferred: &pcode_model::DeferredHandle,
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
