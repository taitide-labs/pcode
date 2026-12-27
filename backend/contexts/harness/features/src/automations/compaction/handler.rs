mod placement;

use pcode_delta::JsonValue;
use pcode_durable_engine::{
    BoxFuture, CommitOptions, ConversationId, EntryId, EntryRecord, NextTaskState, Session,
    SessionError, TaskHandler, TaskOutcome, TaskRecord, TaskRuntime, WakeReason,
};
use pcode_extension::{BeforeCompactDecision, BeforeCompactInput};
use pcode_harness_domain::{
    AssistantStopReason, CompactionCheckpoint, CompactionTaskInput, DOC_AGENT, DOC_PROVIDER,
    LiveState, ModelMessage, ProviderState, TASK_COMPACTION, extract_summary_source_text,
    live_doc_spec, messages_before_cut, select_compaction_range, wrap_compaction_summary,
};
use pcode_harness_public::{AgentState, CompactionReason, CompactionResult, HarnessSettings};
use pcode_model::{CacheRetention, ModelRef};
use std::sync::Arc;

use crate::shared::context_cache::ContextCache;
use crate::shared::doc_ops::{mutate_doc_in_tx, read_doc_typed};
use crate::shared::model_types::{
    ModelCallOptions, ModelProviderError, ModelRequest, ModelResponse, Reporter,
};

use super::types::{CompactionExtensionPort, CompactionModelPort};

use self::placement::resolve_locked_model;

pub(super) struct SummarizeTransition {
    pub(super) tail: EntryId,
    pub(super) first_kept: EntryId,
    pub(super) attempt: u32,
    pub(super) model: ModelRef,
    pub(super) thinking_level: Option<String>,
}

pub(super) struct CompactionRetryRequest {
    pub(super) tail: EntryId,
    pub(super) first_kept: EntryId,
    pub(super) attempt: u32,
    pub(super) detail: String,
    pub(super) model: ModelRef,
    pub(super) thinking_level: Option<String>,
}

pub struct CompactionTaskHandler {
    pub(super) session: Session,
    pub(super) provider: Arc<dyn CompactionModelPort>,
    pub(super) extensions: Arc<dyn CompactionExtensionPort>,
    pub(super) settings: HarnessSettings,
    pub(super) reporter: Reporter,
    pub(super) context_cache: ContextCache,
}

impl std::fmt::Debug for CompactionTaskHandler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CompactionTaskHandler")
            .field("settings", &self.settings)
            .field("reporter", &self.reporter)
            .finish_non_exhaustive()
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

        let derived = self.context_cache.active_context_shared(cid).await?;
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

        let ceiling =
            crate::shared::doc_ops::resolve_agent_ceiling_session(&self.session, cid).await?;
        let resolved = self
            .extensions
            .resolve_agent_with_ceiling(&agent, ceiling.as_ref());
        let mut decision = None;
        if !resolved.hooks.is_empty() {
            let active_entries = self.context_cache.active_entries(cid).await?;
            let entries: Vec<EntryRecord> = active_entries
                .into_iter()
                .filter(|entry| entry.id < selection.first_kept)
                .collect();
            let hook_ctx = self.extensions.hook_context(runtime);
            let hook_in = BeforeCompactInput {
                conversation_id: cid,
                reason: input.reason.as_str().to_owned(),
                first_kept: selection.first_kept,
                entries,
                messages: selection.messages_to_summarize,
                instructions: input.instructions,
            };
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

    async fn build_compaction_request(
        &self,
        cid: ConversationId,
        instructions: Option<String>,
        to_summarize: &[ModelMessage],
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
            .derived_at_shared(cid, Some(transition.tail))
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
        response: ModelResponse,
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
