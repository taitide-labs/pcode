mod hooks;
mod prepare;
mod request;
mod settle;
mod tools;

use pcode_delta::JsonValue;
use pcode_durable_engine::{
    BoxFuture, CommitOptions, NextTaskState, Session, SessionError, SubmissionStatus, TaskOutcome,
    TaskRecord, WakeReason,
};
use pcode_harness_domain::{
    DOC_LIVE, GenerationCheckpoint, LiveState, PrepareTrigger, RunStage, TASK_GENERATION,
    live_doc_spec,
};
use pcode_harness_public::{HarnessSettings, RunFailureReason};

use pcode_durable_engine::{TaskHandler, TaskRuntime};
use std::sync::Arc;

use crate::shared::doc_ops::{
    convert_partial_stream_in_tx, read_candidate_doc_typed, write_doc_diff,
};

use self::settle::settle_run_inputs_in_tx;
use super::types::{GenerationExtensionPort, GenerationModelPort};

pub struct GenerationTaskHandler {
    pub(super) session: Session,
    pub(super) provider: Arc<dyn GenerationModelPort>,
    pub(super) extensions: Arc<dyn GenerationExtensionPort>,
    pub(super) settings: HarnessSettings,
}

impl std::fmt::Debug for GenerationTaskHandler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GenerationTaskHandler")
            .field("settings", &self.settings)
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
    ) -> Self {
        Self {
            session,
            provider,
            extensions,
            settings,
        }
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
            match parsed? {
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
        let deferred_handle = match GenerationCheckpoint::from_json(checkpoint).ok() {
            Some(GenerationCheckpoint::Poll { handle, .. }) => Some(handle),
            _ => None,
        };
        Box::pin(async move {
            if let Some(handle) = deferred_handle {
                let _ignored = self.provider.cancel_deferred(&handle).await;
            }
            let now_ms = runtime.now_ms();
            runtime
                .commit(CommitOptions::default(), move |w, _cur| {
                    let mut live: LiveState = read_candidate_doc_typed(w, cid, DOC_LIVE)?;
                    let _partial_eid = convert_partial_stream_in_tx(w, cid, tid, &mut live)?;
                    let stage = live.run.as_ref().map(|r| r.stage);
                    match stage {
                        Some(RunStage::Yielding { answer }) => {
                            settle_run_inputs_in_tx(
                                w,
                                &mut live,
                                SubmissionStatus::Done,
                                Some(answer),
                                None,
                                now_ms,
                            )?;
                        }
                        Some(RunStage::Active | RunStage::AfterRun) | None => {
                            let failed_inputs =
                                live.run.as_ref().map_or_default(|r| r.inputs.clone());
                            let first_entry = live.run.as_ref().and_then(|r| r.first_entry);
                            settle_run_inputs_in_tx(
                                w,
                                &mut live,
                                SubmissionStatus::Unanswered,
                                None,
                                Some(RunFailureReason::Aborted.as_str()),
                                now_ms,
                            )?;
                            if stage != Some(RunStage::AfterRun) {
                                live.run_failure = Some(pcode_harness_domain::RunFailure {
                                    task_id: tid,
                                    inputs: failed_inputs,
                                    reason: RunFailureReason::Aborted,
                                    detail: None,
                                    first_entry,
                                });
                            }
                        }
                    }
                    live.generation_message = None;
                    live.tools.clear();
                    write_doc_diff(w, cid, &live_doc_spec(), &live)?;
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
