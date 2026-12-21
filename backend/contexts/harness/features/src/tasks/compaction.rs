//! Built-in `pi.compaction` v1 task handler (`spec.md §8.7`, `harness:INV-05, INV-07`).
//!
//! Uses an O(1) `(tail, firstKept)` checkpoint, honors `beforeCompact` hooks, places blocking
//! summaries directly while routing conversation-owned summaries through Write Submissions, and
//! keeps `pi.live.compactions` accurate across completion, failure, and abort.

use pcode_delta::JsonValue;
use pcode_extension::{BeforeCompactDecision, BeforeCompactInput};
use pcode_harness_domain::{
    CompactionCheckpoint, CompactionFailure, CompactionTaskInput, DOC_AGENT, ENTRY_COMPACTION,
    LiveState, ModelMessage, TASK_COMPACTION, is_stale_head_write, live_doc_spec,
    messages_before_cut, select_compaction_range,
};
use pcode_harness_public::{
    AgentState, CompactionReason, CompactionResult, HarnessSettings, SubmitDraft,
};
use pcode_session::{
    BoxFuture, CommitOptions, ConversationId, EntryDraft, EntryHead, EntryId, NextTaskState,
    Session, SessionError, TaskHandler, TaskId, TaskOutcome, TaskOutcomeError, TaskRecord,
    TaskRuntime, WakeReason, derive_context,
};
use serde_json::json;
use std::collections::BTreeMap;
use std::sync::Arc;

use crate::commands;
use crate::doc_ops::{
    active_range_start_from_visible, load_visible_entries, mutate_doc_in_tx, read_doc_typed,
    record_model_usage_in_tx,
};
use crate::{ExtensionRegistry, ModelProvider, ModelRequest};

use super::hook_ctx::ScopedTaskContext;

/// Built-in `pi.compaction` v1 task handler (`spec.md §8.7`).
pub struct CompactionTaskHandler {
    session: Arc<Session>,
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
    /// Creates a `pi.compaction` handler wired to `session`, `provider`, `extensions`, and `settings`.
    #[must_use]
    pub fn new(
        session: Arc<Session>,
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
                    if result.entry_id.is_some() || result.submission_id.is_some() {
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
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        runtime
            .commit(CommitOptions::default(), move |w, _cur| {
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

        if !blocking {
            let sub_res = commands::submit(
                &self.session,
                &self.settings,
                cid,
                SubmitDraft::Write {
                    draft: summary_draft,
                    request_id: Some(format!("pi.compaction/{}", tid.get())),
                    notify: None,
                },
            )
            .await
            .map_err(|err| SessionError::InvalidTaskState {
                detail: err.to_string(),
            })?;
            let result = CompactionResult {
                entry_id: sub_res.entry_id,
                submission_id: Some(sub_res.submission_id),
                skipped: false,
            };
            let payload = encode_result(&result);
            return runtime
                .commit(CommitOptions::default(), move |w, _cur| {
                    if let Some((ref model_key, inp, out)) = usage_model {
                        record_model_usage_in_tx(w, cid, model_key, inp, out)?;
                    }
                    mutate_doc_in_tx::<LiveState, _, _>(w, cid, &live_doc_spec(), |live| {
                        let _removed = live.remove_compaction(tid);
                        live.compaction_failure = None;
                        Ok(())
                    })?;
                    Ok(Some(NextTaskState::Terminal {
                        outcome: TaskOutcome::Completed { result: payload },
                    }))
                })
                .await;
        }

        let visible_now = load_visible_entries(&self.session, cid, None).await?;
        let active_start = active_range_start_from_visible(&visible_now);
        let stale = is_stale_head_write(Some(EntryHead::Entry(first_kept)), active_start);

        runtime
            .commit(CommitOptions::default(), move |w, _cur| {
                if let Some((ref model_key, inp, out)) = usage_model {
                    record_model_usage_in_tx(w, cid, model_key, inp, out)?;
                }
                let result = if stale {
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
                    if result.entry_id.is_some() {
                        live.compaction_failure = None;
                    }
                    Ok(())
                })?;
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
        let visible = load_visible_entries(&self.session, cid, None).await?;
        let derived = derive_context(&visible);
        let Some(selection) =
            select_compaction_range(&derived, self.settings.compaction.keep_recent_tokens)
        else {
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

        let agent: AgentState = read_doc_typed(&self.session, cid, DOC_AGENT).await?;
        let resolved = self.extensions.resolve_agent(&agent);
        let hook_ctx = ScopedTaskContext {
            session: Arc::clone(&self.session),
            settings: self.settings.clone(),
            runtime,
            call_id: String::new(),
            wake: None,
            checkpoint: None,
        };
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

    async fn run_summarize(
        &self,
        task: &TaskRecord,
        tail: EntryId,
        first_kept: EntryId,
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

        let agent: AgentState = read_doc_typed(&self.session, cid, DOC_AGENT).await?;
        let model = agent
            .model
            .unwrap_or_else(|| self.settings.default_model.clone());
        let instructions = input.instructions.unwrap_or_else(|| {
            "Summarize the earlier conversation concisely while preserving key facts.".to_owned()
        });

        let mut messages = Vec::with_capacity(to_summarize.len().saturating_add(1));
        messages.push(
            ModelMessage::System {
                content: instructions,
                sections: BTreeMap::new(),
            }
            .to_json(),
        );
        messages.extend(to_summarize);

        let request = ModelRequest {
            model: model.clone(),
            messages,
            tools: Vec::new(),
        };
        let response = match self.provider.complete(&request).await {
            Ok(resp) => resp,
            Err(err) => {
                return self
                    .fail_and_cleanup(cid, tid, input.reason, err.to_string(), runtime)
                    .await;
            }
        };

        self.place_summary(
            task,
            first_kept,
            response.content,
            Some((
                model,
                response.usage.input_tokens,
                response.usage.output_tokens,
            )),
            runtime,
        )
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
                    tail, first_kept, ..
                } => self.run_summarize(task, tail, first_kept, runtime).await,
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
