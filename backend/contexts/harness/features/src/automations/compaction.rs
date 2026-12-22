use pcode_delta::JsonValue;
use pcode_durable_engine::{
    BoxFuture, CommitOptions, ConversationId, EntryDraft, EntryHead, EntryId, NextTaskState,
    Session, SessionError, TaskId, TaskOutcome, TaskOutcomeError, TaskRecord, WakeReason,
};
use pcode_extension::{BeforeCompactDecision, BeforeCompactInput};
use pcode_harness_domain::derive_context;
use pcode_harness_domain::{
    AssistantStopReason, CompactionCheckpoint, CompactionFailure, CompactionRetry,
    CompactionTaskInput, DOC_AGENT, DOC_PROVIDER, ENTRY_COMPACTION, LiveState, ModelMessage,
    ProviderState, TASK_COMPACTION, is_stale_head_write, live_doc_spec, messages_before_cut,
    select_compaction_range,
};
use pcode_harness_public::{AgentState, CompactionReason, CompactionResult, HarnessSettings};

use pcode_durable_engine::{TaskHandler, TaskRuntime};
use serde_json::json;
use std::collections::BTreeMap;
use std::sync::Arc;

use crate::commands::{AdmitContext, admit_write_in_tx};
use crate::doc_ops::{
    load_visible_entries, mutate_doc_in_tx, read_candidate_live_and_inbox, read_doc_typed,
    record_model_usage_in_tx, write_doc_diff,
};
use crate::{ExtensionRegistry, ModelProvider, ModelProviderError, ModelRequest};

use super::hook_ctx::ScopedTaskContext;

struct CompactionRetryRequest {
    tail: EntryId,
    first_kept: EntryId,
    attempt: u32,
    detail: String,
}

pub struct CompactionTaskHandler {
    session: Session,
    provider: Arc<dyn ModelProvider>,
    extensions: ExtensionRegistry,
    settings: HarnessSettings,
}

impl std::fmt::Debug for CompactionTaskHandler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CompactionTaskHandler")
            .field("settings", &self.settings)
            .finish_non_exhaustive()
    }
}

fn encode_result(res: &CompactionResult) -> JsonValue {
    serde_json::to_value(res).unwrap_or_else(|_| json!({}))
}

impl CompactionTaskHandler {
    #[must_use]
    pub fn new(
        session: Session,
        provider: Arc<dyn ModelProvider>,
        extensions: ExtensionRegistry,
        settings: HarnessSettings,
    ) -> Self {
        Self {
            session,
            provider,
            extensions,
            settings,
        }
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
        usage_model: Option<(String, u64, u64)>,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        runtime
            .commit(CommitOptions::default(), move |w, _cur| {
                if let Some((ref model_key, inp, out)) = usage_model {
                    record_model_usage_in_tx(w, cid, model_key, inp, out)?;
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
        usage_model: Option<(String, u64, u64)>,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let cid = task.conversation_id;
        let tid = task.id;
        let blocking = task.owner_task_id.is_some();
        let settings = self.settings.clone();
        let now_ms = runtime.now_ms();

        let summary_draft = EntryDraft {
            kind: ENTRY_COMPACTION.to_owned(),
            model: Some(vec![
                ModelMessage::User {
                    content: summary_text,
                }
                .to_json(),
            ]),
            data: Some(json!({ "firstKept": first_kept.get() })),
            head: Some(EntryHead::Entry(first_kept)),
            edits: Vec::new(),
            by_task_id: Some(tid),
        };

        runtime
            .commit(CommitOptions::default(), move |w, _cur| {
                if let Some((ref model_key, inp, out)) = usage_model {
                    record_model_usage_in_tx(w, cid, model_key, inp, out)?;
                }
                let mut active_start = w.latest_active_head(cid)?;

                let result = if blocking {
                    let stale =
                        is_stale_head_write(Some(EntryHead::Entry(first_kept)), active_start);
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
                    res
                } else {
                    let (mut live, mut inbox) = read_candidate_live_and_inbox(w, cid)?;
                    let mut ctx = AdmitContext {
                        conversation_id: cid,
                        live: &mut live,
                        inbox: &mut inbox,
                        settings: &settings,
                        active_start: &mut active_start,
                        now_ms,
                    };
                    let outcome = admit_write_in_tx(
                        w,
                        &mut ctx,
                        summary_draft,
                        Some(format!("compaction:{}", tid.get())),
                        None,
                    )?
                    .map_err(|err| SessionError::InvalidTaskState {
                        detail: err.to_string(),
                    })?;
                    let _removed = live.remove_compaction(tid);
                    if outcome.entry_id.is_some() {
                        live.compaction_failure = None;
                    }
                    write_doc_diff(w, cid, &live_doc_spec(), &live)?;
                    CompactionResult {
                        entry_id: outcome.entry_id,
                        submission_id: Some(outcome.submission_id),
                        skipped: outcome.status
                            == pcode_durable_engine::SubmissionStatus::Unanswered,
                    }
                };

                Ok(Some(NextTaskState::Terminal {
                    outcome: TaskOutcome::Completed {
                        result: encode_result(&result),
                    },
                }))
            })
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
        let model = agent
            .model
            .clone()
            .unwrap_or_else(|| self.settings.default_model.clone());
        let policy = self.settings.resolve_compaction(&agent, &model);

        let visible = load_visible_entries(&self.session, cid, None).await?;
        let derived = derive_context(&visible);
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

        let resolved = self.extensions.resolve_agent(&agent);
        let hook_ctx = ScopedTaskContext::new(
            self.session.clone(),
            self.settings.clone(),
            runtime,
            String::new(),
            None,
            None,
        );
        let hook_in = BeforeCompactInput {
            conversation_id: cid,
            reason: input.reason.as_str().to_owned(),
            first_kept: selection.first_kept,
            messages: selection.messages_to_summarize,
            instructions: input.instructions,
        };
        let mut decision = None;
        for hook in &resolved.hooks {
            if let Ok(Some(dec)) = hook.before_compact(&hook_in, &hook_ctx).await {
                decision = Some(dec);
                break;
            }
        }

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
                self.place_summary(task, selection.first_kept, summary, None, runtime)
                    .await
            }
            None => {
                let next_cp = CompactionCheckpoint::Summarize {
                    tail: selection.tail,
                    first_kept: selection.first_kept,
                    attempt: 1,
                }
                .to_json()?;
                runtime
                    .commit(CommitOptions::default(), move |_w, _cur| {
                        Ok(Some(NextTaskState::Running {
                            checkpoint: next_cp,
                        }))
                    })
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
        to_summarize: Vec<JsonValue>,
    ) -> Result<(String, ModelRequest), SessionError> {
        let agent: AgentState = read_doc_typed(&self.session, cid, DOC_AGENT).await?;
        let provider_state: ProviderState =
            read_doc_typed(&self.session, cid, DOC_PROVIDER).await?;
        let model = agent
            .model
            .unwrap_or_else(|| self.settings.default_model.clone());
        let prompt = instructions.unwrap_or_else(|| {
            "Summarize the earlier conversation concisely while preserving key facts.".to_owned()
        });

        let mut messages = Vec::with_capacity(to_summarize.len().saturating_add(1));
        messages.push(
            ModelMessage::System {
                content: prompt,
                sections: BTreeMap::new(),
            }
            .to_json(),
        );
        messages.extend(to_summarize);

        let request = ModelRequest {
            model: model.clone(),
            messages,
            tools: Vec::new(),
            session_id: provider_state.session_id,
            thinking_level: agent.thinking_level,
        };
        Ok((model, request))
    }

    async fn run_summarize(
        &self,
        task: &TaskRecord,
        tail: EntryId,
        first_kept: EntryId,
        attempt: u32,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let cid = task.conversation_id;
        let tid = task.id;
        let input = CompactionTaskInput::from_json(&task.input).unwrap_or(CompactionTaskInput {
            reason: CompactionReason::Manual,
            instructions: None,
        });
        let visible_at_tail = load_visible_entries(&self.session, cid, Some(tail)).await?;
        let derived_at_tail = derive_context(&visible_at_tail);
        let to_summarize = messages_before_cut(&derived_at_tail, first_kept);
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

        let (model, request) = self
            .build_compaction_request(cid, input.instructions, to_summarize)
            .await?;
        let response = match self.provider.complete(&request).await {
            Ok(resp) => resp,
            Err(ModelProviderError::Retryable { detail })
                if attempt <= self.settings.retry.max_retries =>
            {
                return self
                    .schedule_compaction_retry(
                        cid,
                        tid,
                        CompactionRetryRequest {
                            tail,
                            first_kept,
                            attempt,
                            detail,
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

        let usage_tuple = (
            model,
            response.usage.input_tokens,
            response.usage.output_tokens,
        );
        if response.stop_reason != AssistantStopReason::Stop
            || !response.tool_calls.is_empty()
            || response.content.trim().is_empty()
        {
            return self
                .fail_and_cleanup(
                    cid,
                    tid,
                    input.reason,
                    format!(
                        "compaction summary rejected: stop_reason={:?}, empty={}",
                        response.stop_reason,
                        response.content.trim().is_empty()
                    ),
                    Some(usage_tuple),
                    runtime,
                )
                .await;
        }

        self.place_summary(
            task,
            first_kept,
            response.content,
            Some(usage_tuple),
            runtime,
        )
        .await
    }

    async fn run_retry(
        &self,
        task: &TaskRecord,
        tail: EntryId,
        first_kept: EntryId,
        attempt: u32,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let cid = task.conversation_id;
        let tid = task.id;
        let cp = CompactionCheckpoint::Summarize {
            tail,
            first_kept,
            attempt,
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
            match parsed? {
                CompactionCheckpoint::Select => self.run_select(task, runtime).await,
                CompactionCheckpoint::Summarize {
                    tail,
                    first_kept,
                    attempt,
                } => {
                    self.run_summarize(task, tail, first_kept, attempt, runtime)
                        .await
                }
                CompactionCheckpoint::Retry {
                    tail,
                    first_kept,
                    attempt,
                    ..
                } => {
                    self.run_retry(task, tail, first_kept, attempt, runtime)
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
