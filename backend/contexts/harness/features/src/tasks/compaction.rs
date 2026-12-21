//! Built-in `pi.compaction` v1 task handler (`spec.md §8.7`, `harness:INV-05, INV-07`).

use pcode_delta::JsonValue;
use pcode_harness_domain::{
    DOC_AGENT, DOC_USAGE, ENTRY_COMPACTION, TASK_COMPACTION, UsageState, is_stale_head_write,
    select_compaction_range,
};
use pcode_harness_public::{AgentState, HarnessSettings};
use pcode_session::{
    BoxFuture, CommitOptions, EntryDraft, EntryHead, EntryId, NextTaskState, Session, SessionError,
    TaskHandler, TaskOutcome, TaskOutcomeError, TaskRecord, TaskRuntime, WakeReason,
    derive_context,
};
use serde_json::json;
use std::sync::Arc;

use crate::doc_ops::{
    active_range_start_from_visible, load_visible_entries, read_doc_typed, record_model_usage,
};
use crate::{ModelProvider, ModelRequest};

/// Built-in `pi.compaction` v1 task handler (`spec.md §8.7`, `harness:INV-05, INV-07`).
pub struct CompactionTaskHandler {
    session: Arc<Session>,
    provider: Arc<dyn ModelProvider>,
    settings: HarnessSettings,
}

impl std::fmt::Debug for CompactionTaskHandler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CompactionTaskHandler")
            .field("settings", &self.settings)
            .finish_non_exhaustive()
    }
}

impl CompactionTaskHandler {
    /// Creates a `pi.compaction` handler wired to `session`, `provider`, and `settings`.
    #[must_use]
    pub fn new(
        session: Arc<Session>,
        provider: Arc<dyn ModelProvider>,
        settings: HarnessSettings,
    ) -> Self {
        Self {
            session,
            provider,
            settings,
        }
    }

    async fn run_select(
        &self,
        task: &TaskRecord,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let cid = task.conversation_id;
        let visible = load_visible_entries(&self.session, cid, None).await?;
        let derived = derive_context(&visible);
        let Some(selection) =
            select_compaction_range(&derived, self.settings.compaction_keep_recent_tokens)
        else {
            return runtime
                .commit(CommitOptions::default(), |_w, _cur| {
                    Ok(Some(NextTaskState::Terminal {
                        outcome: TaskOutcome::Completed { result: json!({}) },
                    }))
                })
                .await;
        };

        runtime
            .commit(CommitOptions::default(), move |_w, _cur| {
                Ok(Some(NextTaskState::Running {
                    checkpoint: json!({
                        "phase": "summarize",
                        "tail": selection.tail.get(),
                        "firstKept": selection.first_kept.get(),
                        "messages": selection.messages_to_summarize,
                    }),
                }))
            })
            .await
    }

    async fn run_summarize(
        &self,
        task: &TaskRecord,
        checkpoint: &JsonValue,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let cid = task.conversation_id;
        let tid = task.id;
        let first_kept = checkpoint
            .get("firstKept")
            .and_then(JsonValue::as_u64)
            .and_then(EntryId::new)
            .ok_or_else(|| SessionError::InvalidTaskState {
                detail: "compaction summarize checkpoint missing firstKept".to_owned(),
            })?;
        let to_summarize = checkpoint
            .get("messages")
            .and_then(JsonValue::as_array)
            .cloned()
            .unwrap_or_default();

        let agent: AgentState = read_doc_typed(&self.session, cid, DOC_AGENT).await?;
        let model = agent
            .model
            .unwrap_or_else(|| self.settings.default_model.clone());
        let instructions = task
            .input
            .get("instructions")
            .and_then(JsonValue::as_str)
            .unwrap_or("Summarize the earlier conversation concisely while preserving key facts.");

        let mut messages = Vec::with_capacity(to_summarize.len().saturating_add(1));
        messages.push(json!({ "role": "system", "content": instructions }));
        messages.extend(to_summarize);

        let request = ModelRequest {
            model: model.clone(),
            messages,
            tools: Vec::new(),
        };
        let response = match self.provider.complete(&request).await {
            Ok(resp) => resp,
            Err(err) => {
                let msg = err.to_string();
                return runtime
                    .commit(CommitOptions::default(), move |_w, _cur| {
                        Ok(Some(NextTaskState::Terminal {
                            outcome: TaskOutcome::Failed {
                                error: TaskOutcomeError {
                                    message: msg,
                                    detail: None,
                                },
                                result: None,
                            },
                        }))
                    })
                    .await;
            }
        };

        let visible_now = load_visible_entries(&self.session, cid, None).await?;
        let active_start = active_range_start_from_visible(&visible_now);
        let stale = is_stale_head_write(Some(EntryHead::Entry(first_kept)), active_start);
        let mut usage: UsageState = read_doc_typed(&self.session, cid, DOC_USAGE).await?;

        runtime
            .commit(CommitOptions::default(), move |w, _cur| {
                record_model_usage(
                    w,
                    cid,
                    &mut usage,
                    &model,
                    response.usage.input_tokens,
                    response.usage.output_tokens,
                )?;
                if stale {
                    return Ok(Some(NextTaskState::Terminal {
                        outcome: TaskOutcome::Completed {
                            result: json!({ "stale": true }),
                        },
                    }));
                }
                let eid = w.append_entry(
                    cid,
                    EntryDraft {
                        kind: ENTRY_COMPACTION.to_owned(),
                        model: Some(vec![json!({
                            "role": "user",
                            "content": response.content,
                        })]),
                        data: Some(json!({ "firstKept": first_kept.get() })),
                        head: Some(EntryHead::Entry(first_kept)),
                        edits: Vec::new(),
                        by_task_id: Some(tid),
                    },
                )?;
                Ok(Some(NextTaskState::Terminal {
                    outcome: TaskOutcome::Completed {
                        result: json!({ "entryId": eid.get() }),
                    },
                }))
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
        Ok(json!({ "phase": "select" }))
    }

    fn run_phase<'a>(
        &'a self,
        task: &'a TaskRecord,
        checkpoint: &'a JsonValue,
        _wake: Option<&'a WakeReason>,
        runtime: &'a TaskRuntime,
    ) -> BoxFuture<'a, Result<(), SessionError>> {
        let phase = checkpoint
            .get("phase")
            .and_then(JsonValue::as_str)
            .unwrap_or("select")
            .to_owned();
        Box::pin(async move {
            match phase.as_str() {
                "select" => self.run_select(task, runtime).await,
                "summarize" => self.run_summarize(task, checkpoint, runtime).await,
                _ => Err(SessionError::InvalidTaskState {
                    detail: format!("unknown pi.compaction phase `{phase}`"),
                }),
            }
        })
    }

    fn run_abort<'a>(
        &'a self,
        _task: &'a TaskRecord,
        _checkpoint: &'a JsonValue,
        runtime: &'a TaskRuntime,
    ) -> BoxFuture<'a, Result<(), SessionError>> {
        Box::pin(async move {
            runtime
                .commit(CommitOptions::default(), |_w, _cur| {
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
