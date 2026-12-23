mod hooks;
mod prepare;
mod request;
mod settle;
mod tools;

use pcode_delta::JsonValue;
use pcode_durable_engine::{
    BoxFuture, CommitOptions, ConversationId, EntryId, NextTaskState, Session, SessionError,
    TaskHandler, TaskId, TaskOutcome, TaskRecord, TaskRuntime, WakeReason,
};
use pcode_extension::{RunAnswerReason, RunCut};
use pcode_harness_domain::{
    DOC_LIVE, GenerationCheckpoint, LiveState, ModelMessage, PrepareTrigger, RunStage,
    TASK_GENERATION, ToolCallBlock,
};
use pcode_harness_public::{HarnessSettings, RunFailureReason};
use std::sync::Arc;

use crate::shared::cleanup::{
    ConcludeRunMode, ConcludeRunParams, ConcludedRun, conclude_active_run_in_tx,
};
use crate::shared::context_cache::ContextCache;
use crate::shared::doc_ops::read_candidate_doc_typed;
use crate::shared::model_types::{DeferredHandle, ModelCallOptions, ModelRef, Reporter};
use crate::shared::run_end::{RunEndPort, run_on_run_end_hooks};

use super::types::{GenerationExtensionPort, GenerationModelPort};

pub struct GenerationTaskHandler {
    pub(super) session: Session,
    pub(super) provider: Arc<dyn GenerationModelPort>,
    pub(super) extensions: Arc<dyn GenerationExtensionPort>,
    pub(super) settings: HarnessSettings,
    pub(super) reporter: Reporter,
    pub(super) context_cache: ContextCache,
    pub(super) run_end: Option<Arc<dyn RunEndPort>>,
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
        let context_cache = ContextCache::new(session.clone());
        Self {
            session,
            provider,
            extensions,
            settings,
            reporter,
            context_cache,
            run_end: None,
        }
    }

    #[must_use]
    pub fn with_context_cache(mut self, context_cache: ContextCache) -> Self {
        self.context_cache = context_cache;
        self
    }

    #[must_use]
    pub fn with_run_end(mut self, run_end: Arc<dyn RunEndPort>) -> Self {
        self.run_end = Some(run_end);
        self
    }

    pub(super) async fn finish_staged_run_end(
        &self,
        task_id: TaskId,
        result: Result<Option<ConcludedRun>, SessionError>,
    ) -> Result<(), SessionError> {
        match result {
            Ok(Some(ConcludedRun {
                conversation_id,
                run_end,
                agent,
                ..
            })) => {
                if let Some(ref dispatcher) = self.run_end {
                    dispatcher.spawn_staged(task_id);
                } else {
                    let resolved = self.extensions.resolve_agent(&agent);
                    if !resolved.hooks.is_empty() {
                        let ctx = self.extensions.run_end_context(conversation_id);
                        run_on_run_end_hooks(&resolved.hooks, &run_end, &*ctx, &self.reporter)
                            .await;
                    }
                }
                Ok(())
            }
            Ok(None) => Ok(()),
            Err(err) => {
                if let Some(ref dispatcher) = self.run_end {
                    dispatcher.discard_staged(task_id);
                }
                Err(err)
            }
        }
    }

    pub(super) fn stage_concluded_hook(
        &self,
    ) -> Option<(Arc<dyn GenerationExtensionPort>, Arc<dyn RunEndPort>)> {
        self.run_end
            .as_ref()
            .map(|port| (Arc::clone(&self.extensions), Arc::clone(port)))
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
        cid: ConversationId,
        assistant_eid: EntryId,
        pending_ids: &[String],
    ) -> Result<Vec<ToolCallBlock>, SessionError> {
        if pending_ids.is_empty() {
            return Ok(Vec::new());
        }
        let Some(entry) = self
            .context_cache
            .get_entry_cached(cid, assistant_eid)
            .await?
        else {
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

fn build_abort_conclude_mode(
    stage: Option<RunStage>,
    cp_answer: Option<EntryId>,
    unstarted: &[ToolCallBlock],
) -> ConcludeRunMode<'_> {
    let answered_id = match stage {
        Some(RunStage::Yielding { answer }) => Some(answer),
        Some(RunStage::AfterRun) => cp_answer,
        Some(RunStage::Active) | None => None,
    };
    match answered_id {
        Some(answer) => ConcludeRunMode::Answered {
            answer,
            summary_reason: RunAnswerReason::Answer,
            last: answer,
            cut: Some(RunCut::Aborted),
            apply_final_boundary: false,
            convert_partial_stream: true,
            partial_error: Some("aborted".to_owned()),
            unstarted_abort_calls: unstarted,
        },
        None => ConcludeRunMode::Failed {
            reason: RunFailureReason::Aborted,
            detail: None,
            last_hint: None,
            set_run_failure: stage != Some(RunStage::AfterRun),
            apply_after_failed_run: false,
            convert_partial_stream: true,
            unstarted_abort_calls: unstarted,
        },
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
                }) => self.load_unstarted_calls(cid, assistant, pending).await?,
                _ => Vec::new(),
            };
            let cp_answer = checkpoint_answer(parsed_cp.as_ref());
            let settings = self.settings.clone();
            let now_ms = runtime.now_ms();
            let stage_hook = self.stage_concluded_hook();

            let result = runtime
                .commit_with_read(
                    CommitOptions::default(),
                    move |tx, _cur| tx.latest_active_head(cid),
                    move |w, _cur, fresh_head| {
                        let mut active_start = fresh_head;
                        let live: LiveState = read_candidate_doc_typed(w, cid, DOC_LIVE)?;
                        let stage = live.run.as_ref().map(|r| r.stage);
                        let mode = build_abort_conclude_mode(stage, cp_answer, &unstarted);
                        let concluded = conclude_active_run_in_tx(
                            w,
                            ConcludeRunParams {
                                conversation_id: cid,
                                task_id: tid,
                                require_matching_task_id: false,
                                settings: &settings,
                                active_start: &mut active_start,
                                now_ms,
                                mode,
                            },
                        )?;
                        if let (Some(c), Some((ext, port))) = (&concluded, &stage_hook) {
                            let hooks = ext.resolve_agent(&c.agent).hooks;
                            port.stage_for_publish(
                                tid,
                                c.conversation_id,
                                hooks,
                                c.run_end.clone(),
                            );
                        }
                        Ok((
                            concluded,
                            Some(NextTaskState::Terminal {
                                outcome: TaskOutcome::Aborted {
                                    reason: Some("aborted".to_owned()),
                                    result: None,
                                },
                            }),
                        ))
                    },
                )
                .await;

            self.finish_staged_run_end(tid, result).await
        })
    }
}
