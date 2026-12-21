//! `Request` and `Retry` phases of `pi.generation`: streaming deferred progress to `pi.live`,
//! exponential retry backoff, and automatic overflow blocking compaction (`spec.md §8.3`).

use pcode_delta::JsonValue;
use pcode_extension::ToolDescriptor;
use pcode_harness_domain::{
    AssistantStopReason, DOC_AGENT, GenerationCheckpoint, LiveGenerationMessage, LiveState,
    ModelMessage, live_doc_spec,
};
use pcode_harness_public::{AgentState, CompactionReason, RunFailureReason};
use pcode_session::{
    CommitOptions, ConversationId, EntryId, JoinPolicy, NextTaskState, Persistence, Session,
    SessionError, TaskId, TaskOwnership, TaskRecord, TaskRuntime, derive_context,
};
use std::sync::{Arc, Mutex};

use crate::commands::spawn_compaction_in_tx;
use crate::doc_ops::{load_visible_entries, mutate_doc_in_tx, read_doc_typed};
use crate::{ModelProviderError, ModelRequest, ModelStreamSink};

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
        let resolved = self.extensions.resolve_agent(&agent);
        let visible = load_visible_entries(&self.session, cid, cutoff).await?;
        let derived = derive_context(&visible);

        if !context_has_pending_prompt(&derived.messages) {
            return self
                .fail_run(task, runtime, RunFailureReason::NothingToAnswer, None)
                .await;
        }

        let tool_descriptors: Vec<ToolDescriptor> =
            resolved.tools.values().map(|t| t.descriptor()).collect();
        let offered_tools: Vec<String> = resolved.tools.keys().cloned().collect();
        let request = ModelRequest {
            model: model.clone(),
            messages: derived.messages,
            tools: tool_descriptors,
        };
        let on_chunk = build_stream_sink(
            Arc::clone(&self.session),
            cid,
            model.clone(),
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

        match response.stop_reason {
            AssistantStopReason::ToolUse if !response.tool_calls.is_empty() => {
                self.start_tool_round(task, &model, response, offered_tools, runtime)
                    .await
            }
            AssistantStopReason::Stop
            | AssistantStopReason::Length
            | AssistantStopReason::ToolUse => {
                self.settle_text_answer(task, &resolved, &model, response, runtime)
                    .await
            }
        }
    }
}
