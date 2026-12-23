use pcode_delta::JsonValue;
use pcode_durable_engine::{
    BoxFuture, CommitOptions, ConversationId, EntryDraft, EntryHead, EntryId, EntryRecord,
    NextTaskState, Session, SessionError, SubmissionStatus, TaskHandler, TaskId, TaskOutcome,
    TaskOutcomeError, TaskRecord, TaskRuntime, WakeReason,
};
use pcode_extension::{BeforeCompactDecision, BeforeCompactInput};
use pcode_harness_domain::{
    AssistantStopReason, CompactionCheckpoint, CompactionFailure, CompactionRetry,
    CompactionTaskInput, DOC_AGENT, DOC_PROVIDER, ENTRY_COMPACTION, LiveState, ModelMessage,
    ModelUsage, ProviderState, TASK_COMPACTION, extract_summary_source_text, is_stale_head_write,
    live_doc_spec, messages_before_cut, select_compaction_range, wrap_compaction_summary,
};
use pcode_harness_public::{
    AgentState, CompactionReason, CompactionResult, HarnessSettings, SubmitDraft,
};
use pcode_model::{CacheRetention, ModelRef};
use serde_json::json;
use std::sync::Arc;

use crate::commands::{commit_admit, prepare_admit};
use crate::shared::context_cache::ContextCache;
use crate::shared::doc_ops::{
    encode_model_message, mutate_doc_in_tx, read_doc_typed, record_model_usage_in_tx,
};
use crate::shared::model_types::{ModelCallOptions, ModelProviderError, ModelRequest, Reporter};

use super::types::{CompactionExtensionPort, CompactionModelPort};

struct SummarizeTransition {
    tail: EntryId,
    first_kept: EntryId,
    attempt: u32,
    model: ModelRef,
    thinking_level: Option<String>,
}

struct CompactionRetryRequest {
    tail: EntryId,
    first_kept: EntryId,
    attempt: u32,
    detail: String,
    model: ModelRef,
    thinking_level: Option<String>,
}

pub struct CompactionTaskHandler {
    session: Session,
    provider: Arc<dyn CompactionModelPort>,
    extensions: Arc<dyn CompactionExtensionPort>,
    settings: HarnessSettings,
    reporter: Reporter,
    context_cache: ContextCache,
}

impl std::fmt::Debug for CompactionTaskHandler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CompactionTaskHandler")
            .field("settings", &self.settings)
            .field("reporter", &self.reporter)
            .finish_non_exhaustive()
    }
}

fn encode_result(res: &CompactionResult) -> JsonValue {
    serde_json::to_value(res).unwrap_or_else(|_| json!({}))
}

fn resolve_locked_model(locked: ModelRef, fallback: &ModelRef) -> ModelRef {
    if locked.provider().trim().is_empty() || locked.model_id().trim().is_empty() {
        fallback.clone()
    } else {
        locked
    }
}

impl CompactionTaskHandler {
    #[must_use]
    pub fn new(
        session: Session,
        provider: Arc<dyn CompactionModelPort>,
        extensions: Arc<dyn CompactionExtensionPort>,
        settings: HarnessSettings,
        reporter: Reporter,
    ) -> Self {
        let context_cache = ContextCache::new(session.clone());
        Self {
            session,
            provider,
            extensions,
            settings,
            reporter,
            context_cache,
        }
    }

    #[must_use]
    pub fn with_context_cache(mut self, context_cache: ContextCache) -> Self {
        self.context_cache = context_cache;
        self
    }

    fn is_cut_off(&self, task: &TaskRecord) -> bool {
        self.settings
            .restart_limit
            .is_some_and(|limit| task.restarts >= limit)
    }

    async fn complete_and_cleanup(
        &self,
        cid: ConversationId,
        tid: TaskId,
        result: CompactionResult,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let payload = encode_result(&result);
        runtime
            .commit(CommitOptions::default(), move |w, _cur| {
                mutate_doc_in_tx::<LiveState, _, _>(w, cid, &live_doc_spec(), |live| {
                    let _removed = live.remove_compaction(tid);
                    if result.entry_id.is_some() {
                        live.compaction_failure = None;
                    }
                    Ok(())
                })?;
                Ok(Some(NextTaskState::Terminal {
                    outcome: TaskOutcome::Completed { result: payload },
                }))
            })
            .await
    }

    async fn fail_and_cleanup(
        &self,
        cid: ConversationId,
        tid: TaskId,
        trigger: CompactionReason,
        message: String,
        usage_model: Option<(String, ModelUsage)>,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        runtime
            .commit(CommitOptions::default(), move |w, _cur| {
                if let Some((ref model_key, usage)) = usage_model {
                    record_model_usage_in_tx(w, cid, model_key, usage)?;
                }
                mutate_doc_in_tx::<LiveState, _, _>(w, cid, &live_doc_spec(), |live| {
                    let _removed = live.remove_compaction(tid);
                    live.compaction_failure = Some(CompactionFailure {
                        task_id: tid,
                        trigger,
                        error: message.clone(),
                    });
                    Ok(())
                })?;
                Ok(Some(NextTaskState::Terminal {
                    outcome: TaskOutcome::Failed {
                        error: TaskOutcomeError {
                            message,
                            detail: None,
                        },
                        result: None,
                    },
                }))
            })
            .await
    }

    async fn place_summary(
        &self,
        task: &TaskRecord,
        first_kept: EntryId,
        summary_text: String,
        usage_model: Option<(String, ModelUsage)>,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let cid = task.conversation_id;
        let tid = task.id;
        let blocking = task.owner_task_id.is_some();
        let encoded = encode_model_message(&ModelMessage::user_text(summary_text))?;

        let summary_draft = EntryDraft {
            kind: ENTRY_COMPACTION.to_owned(),
            model: Some(vec![encoded]),
            data: Some(json!({ "firstKept": first_kept.get() })),
            head: Some(EntryHead::Entry(first_kept)),
            edits: Vec::new(),
            by_task_id: Some(tid),
        };

        if blocking {
            return self
                .place_blocking_summary(cid, tid, first_kept, summary_draft, usage_model, runtime)
                .await;
        }
        self.place_background_summary(cid, tid, summary_draft, usage_model, runtime)
            .await
    }

    async fn place_blocking_summary(
        &self,
        cid: ConversationId,
        tid: TaskId,
        first_kept: EntryId,
        summary_draft: EntryDraft,
        usage_model: Option<(String, ModelUsage)>,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        runtime
            .commit(CommitOptions::default(), move |w, _cur| {
                if let Some((ref model_key, usage)) = usage_model {
                    record_model_usage_in_tx(w, cid, model_key, usage)?;
                }
                let active_start = w.latest_active_head(cid)?;
                let stale = is_stale_head_write(Some(EntryHead::Entry(first_kept)), active_start);
                let res = if stale {
                    CompactionResult {
                        entry_id: None,
                        submission_id: None,
                        skipped: true,
                    }
                } else {
                    let eid = w.append_entry(cid, summary_draft)?;
                    CompactionResult {
                        entry_id: Some(eid),
                        submission_id: None,
                        skipped: false,
                    }
                };
                mutate_doc_in_tx::<LiveState, _, _>(w, cid, &live_doc_spec(), |live| {
                    let _removed = live.remove_compaction(tid);
                    if res.entry_id.is_some() {
                        live.compaction_failure = None;
                    }
                    Ok(())
                })?;
                Ok(Some(NextTaskState::Terminal {
                    outcome: TaskOutcome::Completed {
                        result: encode_result(&res),
                    },
                }))
            })
            .await
    }

    async fn place_background_summary(
        &self,
        cid: ConversationId,
        tid: TaskId,
        summary_draft: EntryDraft,
        usage_model: Option<(String, ModelUsage)>,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let settings = self.settings.clone();
        let now_ms = runtime.now_ms();
        let write_submit = SubmitDraft::Write {
            draft: summary_draft,
            request_id: Some(format!("compaction:{}", tid.get())),
            notify: None,
        };
        runtime
            .commit_with_read(
                CommitOptions::default(),
                move |tx, _cur| {
                    prepare_admit(tx, &settings, cid, write_submit)
                        .map(|p| p.with_now_ms(now_ms))
                        .map_err(|err| SessionError::InvalidTaskState {
                            detail: err.to_string(),
                        })
                },
                move |w, _cur, prepared| {
                    if let Some((ref model_key, usage)) = usage_model {
                        record_model_usage_in_tx(w, cid, model_key, usage)?;
                    }
                    let outcome = commit_admit(w, prepared).map_err(|err| {
                        SessionError::InvalidTaskState {
                            detail: err.to_string(),
                        }
                    })?;
                    mutate_doc_in_tx::<LiveState, _, _>(w, cid, &live_doc_spec(), |live| {
                        let _removed = live.remove_compaction(tid);
                        if outcome.entry_id.is_some() {
                            live.compaction_failure = None;
                        }
                        Ok(())
                    })?;
                    let res = CompactionResult {
                        entry_id: outcome.entry_id,
                        submission_id: Some(outcome.submission_id),
                        skipped: outcome.status == SubmissionStatus::Unanswered,
                    };
                    Ok((
                        (),
                        Some(NextTaskState::Terminal {
                            outcome: TaskOutcome::Completed {
                                result: encode_result(&res),
                            },
                        }),
                    ))
                },
            )
            .await
    }

    async fn run_select(
        &self,
        task: &TaskRecord,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let cid = task.conversation_id;
        let tid = task.id;
        let input = CompactionTaskInput::from_json(&task.input).unwrap_or(CompactionTaskInput {
            reason: CompactionReason::Manual,
            instructions: None,
        });
        let agent: AgentState = read_doc_typed(&self.session, cid, DOC_AGENT).await?;
        let locked_model = agent
            .model
            .clone()
            .unwrap_or_else(|| self.settings.default_model.clone());
        let locked_thinking_level = agent.thinking_level.clone();
        let policy = self.settings.resolve_compaction(&agent, &locked_model);

        let (active_entries, derived) = self.context_cache.active_context(cid).await?;
        let Some(selection) = select_compaction_range(&derived, policy.keep_recent_tokens) else {
            return self
                .complete_and_cleanup(
                    cid,
                    tid,
                    CompactionResult {
                        entry_id: None,
                        submission_id: None,
                        skipped: true,
                    },
                    runtime,
                )
                .await;
        };

        let entries: Vec<EntryRecord> = active_entries
            .iter()
            .filter(|entry| entry.id < selection.first_kept)
            .cloned()
            .collect();
        let messages: Vec<ModelMessage> = selection
            .messages_to_summarize
            .iter()
            .filter_map(|raw| ModelMessage::from_json(raw).ok())
            .collect();

        let resolved = self.extensions.resolve_agent(&agent);
        let hook_ctx = self.extensions.hook_context(runtime);
        let hook_in = BeforeCompactInput {
            conversation_id: cid,
            reason: input.reason.as_str().to_owned(),
            first_kept: selection.first_kept,
            entries,
            messages,
            instructions: input.instructions,
        };
        let mut decision = None;
        for hook in &resolved.hooks {
            match hook.before_compact(&hook_in, &*hook_ctx).await {
                Ok(Some(dec)) => {
                    decision = Some(dec);
                    break;
                }
                Ok(None) => {}
                Err(err) => self.reporter.emit_extension_error(
                    Some(cid),
                    Some(tid),
                    None,
                    format!("before_compact hook failed: {err}"),
                ),
            }
        }

        self.finish_select_decision(
            task,
            decision,
            SummarizeTransition {
                tail: selection.tail,
                first_kept: selection.first_kept,
                attempt: 1,
                model: locked_model,
                thinking_level: locked_thinking_level,
            },
            runtime,
        )
        .await
    }

    async fn finish_select_decision(
        &self,
        task: &TaskRecord,
        decision: Option<BeforeCompactDecision>,
        transition: SummarizeTransition,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let cid = task.conversation_id;
        let tid = task.id;
        match decision {
            Some(BeforeCompactDecision::Decline) => {
                self.complete_and_cleanup(
                    cid,
                    tid,
                    CompactionResult {
                        entry_id: None,
                        submission_id: None,
                        skipped: true,
                    },
                    runtime,
                )
                .await
            }
            Some(BeforeCompactDecision::Summary { summary }) => {
                self.place_summary(task, transition.first_kept, summary, None, runtime)
                    .await
            }
            None | Some(_) => {
                let next_cp = CompactionCheckpoint::Summarize {
                    tail: transition.tail,
                    first_kept: transition.first_kept,
                    attempt: transition.attempt,
                    model: transition.model,
                    thinking_level: transition.thinking_level,
                }
                .to_json()?;
                let next = Some(NextTaskState::Running {
                    checkpoint: next_cp,
                });
                runtime
                    .commit(CommitOptions::default(), move |_w, _cur| Ok(next))
                    .await
            }
        }
    }

    async fn schedule_compaction_retry(
        &self,
        cid: ConversationId,
        tid: TaskId,
        retry: CompactionRetryRequest,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let from_ms = runtime.now_ms();
        let delay = self
            .settings
            .retry
            .delay_ms(retry.attempt.saturating_sub(1));
        let until = from_ms.saturating_add(delay);
        let next_attempt = retry.attempt.saturating_add(1);
        let cp = CompactionCheckpoint::Retry {
            tail: retry.tail,
            first_kept: retry.first_kept,
            attempt: next_attempt,
            until,
            error: retry.detail.clone(),
            model: retry.model,
            thinking_level: retry.thinking_level,
        }
        .to_json()?;
        let detail = retry.detail;
        runtime
            .commit(CommitOptions::default(), move |w, _cur| {
                mutate_doc_in_tx::<LiveState, _, _>(w, cid, &live_doc_spec(), |live| {
                    if let Some(slot) = live.compactions.iter_mut().find(|c| c.task_id == tid) {
                        slot.attempt = next_attempt;
                        slot.retry = Some(CompactionRetry {
                            from: from_ms,
                            at: until,
                            error: detail,
                        });
                    }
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

    async fn build_compaction_request(
        &self,
        cid: ConversationId,
        instructions: Option<String>,
        to_summarize: &[JsonValue],
        locked_model: ModelRef,
        locked_thinking_level: Option<String>,
    ) -> Result<(String, ModelRequest), SessionError> {
        let provider_state: ProviderState =
            read_doc_typed(&self.session, cid, DOC_PROVIDER).await?;
        let model = resolve_locked_model(locked_model, &self.settings.default_model);
        let prompt = instructions.unwrap_or_else(|| {
            "Summarize the earlier conversation concisely while preserving key facts.".to_owned()
        });
        let source_text = extract_summary_source_text(to_summarize);
        let messages = vec![
            ModelMessage::system_text(prompt),
            ModelMessage::user_text(source_text),
        ];

        let model_key = model.qualified_name();
        let mut request = ModelRequest::new(model, messages);
        request.cache_retention = Some(CacheRetention::None);
        request.session_id = provider_state.session_id;
        request.thinking_level = locked_thinking_level;
        Ok((model_key, request))
    }

    async fn run_summarize(
        &self,
        task: &TaskRecord,
        transition: SummarizeTransition,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let cid = task.conversation_id;
        let tid = task.id;
        let input = CompactionTaskInput::from_json(&task.input).unwrap_or(CompactionTaskInput {
            reason: CompactionReason::Manual,
            instructions: None,
        });
        let derived_at_tail = self
            .context_cache
            .derived_at(cid, Some(transition.tail))
            .await?;
        let to_summarize = messages_before_cut(&derived_at_tail, transition.first_kept);
        if to_summarize.is_empty() {
            return self
                .complete_and_cleanup(
                    cid,
                    tid,
                    CompactionResult {
                        entry_id: None,
                        submission_id: None,
                        skipped: true,
                    },
                    runtime,
                )
                .await;
        }

        let effective_model = resolve_locked_model(transition.model, &self.settings.default_model);
        let (model_key, request) = self
            .build_compaction_request(
                cid,
                input.instructions,
                &to_summarize,
                effective_model.clone(),
                transition.thinking_level.clone(),
            )
            .await?;
        let options = ModelCallOptions {
            cancel: runtime.cancel_token(),
            on_payload: None,
        };
        let response = match self.provider.complete(&request, &options).await {
            Ok(resp) => resp,
            Err(ModelProviderError::Cancelled) if runtime.is_cancelled() => {
                return Err(SessionError::InvocationEnded);
            }
            Err(ModelProviderError::Retryable { detail })
                if transition.attempt <= self.settings.retry.max_retries =>
            {
                return self
                    .schedule_compaction_retry(
                        cid,
                        tid,
                        CompactionRetryRequest {
                            tail: transition.tail,
                            first_kept: transition.first_kept,
                            attempt: transition.attempt,
                            detail,
                            model: effective_model,
                            thinking_level: transition.thinking_level,
                        },
                        runtime,
                    )
                    .await;
            }
            Err(err) => {
                return self
                    .fail_and_cleanup(cid, tid, input.reason, err.to_string(), None, runtime)
                    .await;
            }
        };

        self.finalize_summarize_response(
            task,
            input.reason,
            transition.first_kept,
            model_key,
            response,
            runtime,
        )
        .await
    }

    async fn finalize_summarize_response(
        &self,
        task: &TaskRecord,
        reason: CompactionReason,
        first_kept: EntryId,
        model_key: String,
        response: crate::shared::model_types::ModelResponse,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let usage_key =
            if !response.message.provider.is_empty() && !response.message.model.is_empty() {
                format!("{}/{}", response.message.provider, response.message.model)
            } else {
                model_key
            };
        let usage_tuple = (usage_key, response.message.usage);
        let summary_text = response.message.text_content();
        if response.message.stop_reason != AssistantStopReason::Stop
            || response.message.has_tool_calls()
            || summary_text.trim().is_empty()
        {
            return self
                .fail_and_cleanup(
                    task.conversation_id,
                    task.id,
                    reason,
                    format!(
                        "compaction summary rejected: stop_reason={:?}, empty={}",
                        response.message.stop_reason,
                        summary_text.trim().is_empty()
                    ),
                    Some(usage_tuple),
                    runtime,
                )
                .await;
        }

        let wrapped = wrap_compaction_summary(&summary_text);
        self.place_summary(task, first_kept, wrapped, Some(usage_tuple), runtime)
            .await
    }

    async fn run_retry(
        &self,
        task: &TaskRecord,
        transition: SummarizeTransition,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let cid = task.conversation_id;
        let tid = task.id;
        let cp = CompactionCheckpoint::Summarize {
            tail: transition.tail,
            first_kept: transition.first_kept,
            attempt: transition.attempt,
            model: transition.model,
            thinking_level: transition.thinking_level,
        }
        .to_json()?;
        runtime
            .commit(CommitOptions::default(), move |w, _cur| {
                mutate_doc_in_tx::<LiveState, _, _>(w, cid, &live_doc_spec(), |live| {
                    if let Some(slot) = live.compactions.iter_mut().find(|c| c.task_id == tid) {
                        slot.retry = None;
                    }
                    Ok(())
                })?;
                Ok(Some(NextTaskState::Running { checkpoint: cp }))
            })
            .await
    }
}

impl TaskHandler for CompactionTaskHandler {
    fn kind(&self) -> &str {
        TASK_COMPACTION
    }

    fn version(&self) -> u32 {
        1
    }

    fn initial_checkpoint(&self, _input: &JsonValue) -> Result<JsonValue, SessionError> {
        CompactionCheckpoint::Select.to_json()
    }

    fn run_phase<'a>(
        &'a self,
        task: &'a TaskRecord,
        checkpoint: &'a JsonValue,
        _wake: Option<&'a WakeReason>,
        runtime: &'a TaskRuntime,
    ) -> BoxFuture<'a, Result<(), SessionError>> {
        let parsed = CompactionCheckpoint::from_json(checkpoint);
        Box::pin(async move {
            let cp = parsed?;
            if self.is_cut_off(task) {
                let input =
                    CompactionTaskInput::from_json(&task.input).unwrap_or(CompactionTaskInput {
                        reason: CompactionReason::Manual,
                        instructions: None,
                    });
                return self
                    .fail_and_cleanup(
                        task.conversation_id,
                        task.id,
                        input.reason,
                        format!(
                            "compaction interrupted after {} restarts (restart_limit)",
                            task.restarts
                        ),
                        None,
                        runtime,
                    )
                    .await;
            }
            match cp {
                CompactionCheckpoint::Select => self.run_select(task, runtime).await,
                CompactionCheckpoint::Summarize {
                    tail,
                    first_kept,
                    attempt,
                    model,
                    thinking_level,
                } => {
                    self.run_summarize(
                        task,
                        SummarizeTransition {
                            tail,
                            first_kept,
                            attempt,
                            model,
                            thinking_level,
                        },
                        runtime,
                    )
                    .await
                }
                CompactionCheckpoint::Retry {
                    tail,
                    first_kept,
                    attempt,
                    model,
                    thinking_level,
                    ..
                } => {
                    self.run_retry(
                        task,
                        SummarizeTransition {
                            tail,
                            first_kept,
                            attempt,
                            model,
                            thinking_level,
                        },
                        runtime,
                    )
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
        let cid = task.conversation_id;
        let tid = task.id;
        Box::pin(async move {
            runtime
                .commit(CommitOptions::default(), move |w, _cur| {
                    mutate_doc_in_tx::<LiveState, _, _>(w, cid, &live_doc_spec(), |live| {
                        let _removed = live.remove_compaction(tid);
                        Ok(())
                    })?;
                    Ok(Some(NextTaskState::Terminal {
                        outcome: TaskOutcome::Aborted {
                            reason: Some("aborted".to_owned()),
                            result: None,
                        },
                    }))
                })
                .await
        })
    }
}
