mod hooks;
mod prepare;
mod request;
mod settle;
mod tools;

use pcode_delta::JsonValue;
use pcode_durable_engine::{
    BoxFuture, CommitOptions, EntryDraft, EntryId, NextTaskState, Session, SessionError,
    SubmissionStatus, TaskHandler, TaskOutcome, TaskRecord, TaskRuntime, WakeReason,
};
use pcode_extension::{RunAnswerReason, RunCut, RunEnd, RunSummary};
use pcode_harness_domain::{
    DOC_AGENT, DOC_LIVE, ENTRY_TOOL_RESULT, GenerationCheckpoint, LiveState, ModelMessage,
    PrepareTrigger, RunFailure, RunStage, TASK_GENERATION, ToolCallBlock, ToolResultMessage,
    live_doc_spec,
};
use pcode_harness_public::{AgentState, HarnessSettings, RunFailureReason};
use serde_json::json;
use std::sync::Arc;

use crate::shared::doc_ops::{
    convert_partial_stream_in_tx, encode_model_message, read_candidate_doc_typed, read_doc_typed,
    write_doc_diff,
};
use crate::shared::model_types::{DeferredHandle, ModelCallOptions, ModelRef, Reporter};

use self::settle::{notify_run_end, settle_run_inputs_in_tx};
use super::types::{GenerationExtensionPort, GenerationModelPort};

pub struct GenerationTaskHandler {
    pub(super) session: Session,
    pub(super) provider: Arc<dyn GenerationModelPort>,
    pub(super) extensions: Arc<dyn GenerationExtensionPort>,
    pub(super) settings: HarnessSettings,
    pub(super) reporter: Reporter,
}

impl std::fmt::Debug for GenerationTaskHandler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GenerationTaskHandler")
            .field("settings", &self.settings)
            .field("reporter", &self.reporter)
            .finish_non_exhaustive()
    }
}

impl GenerationTaskHandler {
    #[must_use]
    pub fn new(
        session: Session,
        provider: Arc<dyn GenerationModelPort>,
        extensions: Arc<dyn GenerationExtensionPort>,
        settings: HarnessSettings,
        reporter: Reporter,
    ) -> Self {
        Self {
            session,
            provider,
            extensions,
            settings,
            reporter,
        }
    }

    pub(super) fn is_cut_off(&self, task: &TaskRecord) -> bool {
        self.settings
            .restart_limit
            .is_some_and(|limit| task.restarts >= limit)
    }

    pub(super) fn parse_deferred_handle(&self, model: &str, raw: &str) -> DeferredHandle {
        if let Ok(parsed) = serde_json::from_str::<DeferredHandle>(raw) {
            return parsed;
        }
        let model_ref =
            ModelRef::parse(model).unwrap_or_else(|| self.settings.default_model.clone());
        DeferredHandle {
            provider: model_ref.provider().to_owned(),
            model_id: model_ref.model_id().to_owned(),
            api: String::new(),
            id: raw.to_owned(),
            expires_at: None,
            poll_after_ms: None,
            data: None,
        }
    }

    async fn load_unstarted_calls(
        &self,
        assistant_eid: EntryId,
        pending_ids: &[String],
    ) -> Result<Vec<ToolCallBlock>, SessionError> {
        if pending_ids.is_empty() {
            return Ok(Vec::new());
        }
        let Some(entry) = self.session.get_entry(assistant_eid).await? else {
            return Ok(Vec::new());
        };
        let mut by_id = Vec::new();
        if let Some(messages) = entry.model {
            for raw in &messages {
                if let Ok(ModelMessage::Assistant(assistant)) = ModelMessage::from_json(raw) {
                    for call in assistant.tool_calls() {
                        by_id.push(call.clone());
                    }
                }
            }
        }
        let mut ordered = Vec::with_capacity(pending_ids.len());
        for id in pending_ids {
            if let Some(found) = by_id.iter().find(|call| call.id == *id) {
                ordered.push(found.clone());
            }
        }
        Ok(ordered)
    }

    async fn handle_cut_off(
        &self,
        task: &TaskRecord,
        cp: &GenerationCheckpoint,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        match cp {
            GenerationCheckpoint::Yield { answer, .. }
            | GenerationCheckpoint::Finish { answer }
            | GenerationCheckpoint::Drain { answer, .. } => {
                self.end_answered_cut_off(task, *answer, runtime).await
            }
            GenerationCheckpoint::Poll { model, handle, .. } => {
                let deferred = self.parse_deferred_handle(model, handle);
                if let Err(err) = self
                    .provider
                    .cancel_deferred(&deferred, &ModelCallOptions::default())
                    .await
                {
                    self.reporter.emit_host_error(
                        Some(task.conversation_id),
                        Some(task.id),
                        format!("failed to cancel deferred request on restart limit: {err}"),
                    );
                }
                self.fail_run(
                    task,
                    runtime,
                    RunFailureReason::RestartLimit,
                    Some(format!(
                        "generation interrupted after {} restarts",
                        task.restarts
                    )),
                )
                .await
            }
            GenerationCheckpoint::Prepare { .. }
            | GenerationCheckpoint::Request { .. }
            | GenerationCheckpoint::Retry { .. }
            | GenerationCheckpoint::Tools { .. }
            | GenerationCheckpoint::AfterTools { .. } => {
                self.fail_run(
                    task,
                    runtime,
                    RunFailureReason::RestartLimit,
                    Some(format!(
                        "generation interrupted after {} restarts",
                        task.restarts
                    )),
                )
                .await
            }
        }
    }
}

fn append_unstarted_abort_results(
    w: &mut pcode_durable_engine::WriteTx<'_>,
    cid: pcode_durable_engine::ConversationId,
    tid: pcode_durable_engine::TaskId,
    live: &LiveState,
    unstarted: &[ToolCallBlock],
) -> Result<Option<EntryId>, SessionError> {
    let mut last_eid = None;
    for call in unstarted {
        let unoffered = live
            .tools
            .iter()
            .find(|s| s.call_id == call.id)
            .is_some_and(|s| s.unoffered);
        let (code, text) = if unoffered {
            (
                "tool_unavailable",
                format!("Tool `{}` is not available (tool_unavailable)", call.name),
            )
        } else {
            ("aborted", format!("Tool `{}` was aborted", call.name))
        };
        let msg = ModelMessage::ToolResult(ToolResultMessage::text(
            call.id.clone(),
            call.name.clone(),
            text.clone(),
            true,
        ));
        let encoded = encode_model_message(&msg)?;
        let eid = w.append_entry(
            cid,
            EntryDraft {
                kind: ENTRY_TOOL_RESULT.to_owned(),
                model: Some(vec![encoded]),
                data: Some(json!({
                    "diagnostics": [{ "severity": "error", "code": code, "message": text }]
                })),
                head: None,
                edits: Vec::new(),
                by_task_id: Some(tid),
            },
        )?;
        last_eid = Some(eid);
    }
    Ok(last_eid)
}

const fn checkpoint_answer(cp: Option<&GenerationCheckpoint>) -> Option<EntryId> {
    match cp {
        Some(
            GenerationCheckpoint::Finish { answer }
            | GenerationCheckpoint::Drain { answer, .. }
            | GenerationCheckpoint::Yield { answer, .. },
        ) => Some(*answer),
        Some(
            GenerationCheckpoint::Prepare { .. }
            | GenerationCheckpoint::Request { .. }
            | GenerationCheckpoint::Retry { .. }
            | GenerationCheckpoint::Poll { .. }
            | GenerationCheckpoint::Tools { .. }
            | GenerationCheckpoint::AfterTools { .. },
        )
        | None => None,
    }
}

impl TaskHandler for GenerationTaskHandler {
    fn kind(&self) -> &str {
        TASK_GENERATION
    }

    fn version(&self) -> u32 {
        3
    }

    fn initial_checkpoint(&self, _input: &JsonValue) -> Result<JsonValue, SessionError> {
        GenerationCheckpoint::Prepare {
            attempt: 0,
            trigger: PrepareTrigger::Fresh,
            compacted: None,
        }
        .to_json()
    }

    fn run_phase<'a>(
        &'a self,
        task: &'a TaskRecord,
        checkpoint: &'a JsonValue,
        _wake: Option<&'a WakeReason>,
        runtime: &'a TaskRuntime,
    ) -> BoxFuture<'a, Result<(), SessionError>> {
        let parsed = GenerationCheckpoint::from_json(checkpoint);
        Box::pin(async move {
            let cp = parsed?;
            if self.is_cut_off(task) {
                return self.handle_cut_off(task, &cp, runtime).await;
            }
            match cp {
                GenerationCheckpoint::Prepare {
                    attempt,
                    trigger,
                    compacted,
                } => {
                    self.run_prepare(task, attempt, trigger, compacted, runtime)
                        .await
                }
                GenerationCheckpoint::Request {
                    attempt,
                    compacted,
                    model,
                    cutoff,
                } => {
                    self.run_request(task, attempt, compacted, model, cutoff, runtime)
                        .await
                }
                GenerationCheckpoint::Retry {
                    attempt, compacted, ..
                } => self.run_retry(attempt, compacted, runtime).await,
                GenerationCheckpoint::Poll {
                    attempt,
                    compacted,
                    model,
                    handle,
                    ..
                } => {
                    self.run_poll(task, attempt, compacted, model, handle, runtime)
                        .await
                }
                GenerationCheckpoint::Tools {
                    assistant,
                    tools,
                    pending,
                    offered_tools,
                } => {
                    self.run_tools_phase(task, assistant, tools, pending, offered_tools, runtime)
                        .await
                }
                GenerationCheckpoint::AfterTools {
                    assistant,
                    tools,
                    tasks,
                    hook_terminate,
                } => {
                    self.run_after_tools_phase(
                        task,
                        assistant,
                        tools,
                        tasks,
                        hook_terminate,
                        runtime,
                    )
                    .await
                }
                GenerationCheckpoint::Yield { answer, tasks } => {
                    self.run_yield_phase(task, answer, tasks, runtime).await
                }
                GenerationCheckpoint::Finish { answer } => {
                    self.run_finish_phase(task, answer, runtime).await
                }
                GenerationCheckpoint::Drain { answer, tasks } => {
                    drop(tasks);
                    self.run_drain_phase(task, answer, runtime).await
                }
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
        let parsed_cp = GenerationCheckpoint::from_json(checkpoint).ok();
        Box::pin(async move {
            if let Some(GenerationCheckpoint::Poll {
                ref model,
                ref handle,
                ..
            }) = parsed_cp
            {
                let deferred = self.parse_deferred_handle(model, handle);
                if let Err(err) = self
                    .provider
                    .cancel_deferred(&deferred, &ModelCallOptions::default())
                    .await
                {
                    self.reporter.emit_host_error(
                        Some(cid),
                        Some(tid),
                        format!("failed to cancel deferred request on abort: {err}"),
                    );
                }
            }

            let unstarted = match parsed_cp {
                Some(GenerationCheckpoint::Tools {
                    assistant,
                    ref pending,
                    ..
                }) => self.load_unstarted_calls(assistant, pending).await?,
                _ => Vec::new(),
            };
            let cp_answer = checkpoint_answer(parsed_cp.as_ref());
            let now_ms = runtime.now_ms();

            let run_end = runtime
                .commit_with_read(
                    CommitOptions::default(),
                    async move |_tx, _cur| Ok(()),
                    move |w, _cur, ()| {
                        let run_end =
                            commit_abort_in_tx(w, cid, tid, &unstarted, cp_answer, now_ms)?;
                        Ok((
                            run_end,
                            Some(NextTaskState::Terminal {
                                outcome: TaskOutcome::Aborted {
                                    reason: Some("aborted".to_owned()),
                                    result: None,
                                },
                            }),
                        ))
                    },
                )
                .await?;

            let agent: AgentState = read_doc_typed(&self.session, cid, DOC_AGENT).await?;
            let resolved = self.extensions.resolve_agent(&agent);
            let run_end_ctx = self.extensions.run_end_context(cid);
            notify_run_end(&resolved, &run_end, &*run_end_ctx, &self.reporter).await;
            Ok(())
        })
    }
}

fn commit_abort_in_tx(
    w: &mut pcode_durable_engine::WriteTx<'_>,
    cid: pcode_durable_engine::ConversationId,
    tid: pcode_durable_engine::TaskId,
    unstarted: &[ToolCallBlock],
    cp_answer: Option<EntryId>,
    now_ms: u64,
) -> Result<RunEnd, SessionError> {
    let mut live: LiveState = read_candidate_doc_typed(w, cid, DOC_LIVE)?;
    let partial_eid =
        convert_partial_stream_in_tx(w, cid, tid, &mut live, Some("aborted".to_owned()))?;
    let synth_last = append_unstarted_abort_results(w, cid, tid, &live, unstarted)?;
    let stage = live.run.as_ref().map(|r| r.stage);
    let first_entry = live.run.as_ref().and_then(|r| r.first_entry);
    let answered_id = match stage {
        Some(RunStage::Yielding { answer }) => Some(answer),
        Some(RunStage::AfterRun) => cp_answer,
        Some(RunStage::Active) | None => None,
    };

    let run_end = if let Some(answer) = answered_id {
        settle_run_inputs_in_tx(
            w,
            &mut live,
            SubmissionStatus::Done,
            Some(answer),
            None,
            now_ms,
        )?;
        RunEnd::Answered {
            task_id: tid,
            summary: RunSummary {
                reason: RunAnswerReason::Answer,
                first: first_entry.unwrap_or(answer),
                answer,
                last: synth_last.or(partial_eid).unwrap_or(answer).max(answer),
            },
            cut: Some(RunCut::Aborted),
        }
    } else {
        let failed_inputs = live.run.as_ref().map_or_default(|r| r.inputs.clone());
        settle_run_inputs_in_tx(
            w,
            &mut live,
            SubmissionStatus::Unanswered,
            None,
            Some(RunFailureReason::Aborted.as_str()),
            now_ms,
        )?;
        if stage != Some(RunStage::AfterRun) {
            live.run_failure = Some(RunFailure {
                task_id: tid,
                inputs: failed_inputs,
                reason: RunFailureReason::Aborted,
                detail: None,
                first_entry,
            });
        }
        RunEnd::Unanswered {
            task_id: tid,
            reason: RunFailureReason::Aborted.as_str().to_owned(),
            detail: None,
            first: first_entry,
            last: synth_last.or(partial_eid).or(first_entry),
        }
    };

    live.generation_message = None;
    live.tools.clear();
    live.nested_tools.clear();
    write_doc_diff(w, cid, &live_doc_spec(), &live)?;
    Ok(run_end)
}
