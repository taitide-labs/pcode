mod transitions;

use pcode_durable_engine::{
    CommitOptions, ConversationId, EntryId, JoinPolicy, NextTaskState, SessionError, TaskId,
    TaskOutcome, TaskOutcomeError, TaskRecord, TaskRuntime,
};
use pcode_extension::{
    HarnessReport, HookTaskRequest, ReportKind, RunAnswerReason, RunCut, RunSummary,
    YieldHookDecision,
};
use pcode_harness_domain::{
    AssistantStopReason, DOC_AGENT, DOC_LIVE, GenerationCheckpoint, LiveState, ModelMessage,
    RunStage, live_doc_spec,
};
use pcode_harness_public::{AgentState, RunFailureReason};

use crate::shared::cleanup::{ConcludeRunMode, ConcludeRunParams, conclude_active_run_in_tx};
use crate::shared::doc_ops::{
    merge_active_head, read_candidate_live_and_inbox, read_doc_typed, write_doc_diff,
};
use crate::shared::model_types::{ModelResponse, ResolvedAgent, ToolContextOptions};

use super::GenerationTaskHandler;
use super::hooks::{collect_after_run_tasks, create_hook_child_tasks, find_yield_continuation};

use self::transitions::{
    FinishTransition, TurnLimitYieldCtx, append_answer_and_usage, enter_finish_or_continue_in_tx,
    settle_turn_limit_yield_in_tx, stage_if_concluded,
};
pub(super) use self::transitions::{completed_answer, inbox_allows_continuation};

impl GenerationTaskHandler {
    pub(super) async fn derive_run_summary(
        &self,
        cid: ConversationId,
        answer_eid: EntryId,
    ) -> Result<RunSummary, SessionError> {
        let live: LiveState = read_doc_typed(&self.session, cid, DOC_LIVE).await?;
        let first = live
            .run
            .as_ref()
            .and_then(|r| r.first_entry)
            .unwrap_or(answer_eid);
        let (_head, tail) = self.context_cache.head_and_tail(cid).await?;
        let last = tail.map_or(answer_eid, |eid| eid.max(answer_eid));
        let is_tool_terminate = self
            .context_cache
            .get_entry_cached(cid, answer_eid)
            .await?
            .and_then(|e| e.model)
            .is_some_and(|msgs| {
                msgs.iter().any(|msg| {
                    matches!(
                        msg,
                        ModelMessage::Assistant(asst)
                            if asst.stop_reason == AssistantStopReason::ToolUse
                                && asst.has_tool_calls()
                    )
                })
            });
        let reason = if is_tool_terminate {
            RunAnswerReason::Terminate
        } else {
            RunAnswerReason::Answer
        };
        Ok(RunSummary {
            reason,
            first,
            answer: answer_eid,
            last,
        })
    }

    pub(super) async fn end_answered_cut_off(
        &self,
        task: &TaskRecord,
        answer_eid: EntryId,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let cid = task.conversation_id;
        let tid = task.id;
        let summary = self.derive_run_summary(cid, answer_eid).await?;
        let settings = self.settings.clone();
        let now_ms = runtime.now_ms();
        let summary_reason = summary.reason;
        let summary_last = summary.last;
        let stage_hook = self.stage_concluded_hook();

        let result = runtime
            .commit_with_read(
                CommitOptions::default(),
                move |tx, _cur| tx.latest_active_head(cid),
                move |w, _cur, fresh_head| {
                    let mut active_start = fresh_head;
                    let concluded = conclude_active_run_in_tx(
                        w,
                        ConcludeRunParams {
                            conversation_id: cid,
                            task_id: tid,
                            require_matching_task_id: false,
                            settings: &settings,
                            active_start: &mut active_start,
                            now_ms,
                            mode: ConcludeRunMode::Answered {
                                answer: answer_eid,
                                summary_reason,
                                last: summary_last,
                                cut: Some(RunCut::RestartLimit),
                                apply_final_boundary: false,
                                convert_partial_stream: false,
                                partial_error: None,
                                unstarted_abort_calls: &[],
                            },
                        },
                    )?;
                    stage_if_concluded(tid, concluded.as_ref(), stage_hook.as_ref());
                    Ok((concluded, Some(completed_answer(answer_eid))))
                },
            )
            .await;

        if result.is_ok() {
            self.reporter.emit(HarnessReport {
                kind: ReportKind::TaskInterrupted,
                message: format!(
                    "answered generation task {} reached restart limit ({} restarts); preserving answer",
                    tid.get(),
                    task.restarts
                ),
                conversation_id: Some(cid),
                task_id: Some(tid),
                extension: None,
            });
        }

        self.finish_staged_run_end(tid, result).await
    }

    async fn park_for_yield_tasks(
        &self,
        task: &TaskRecord,
        model: &str,
        response: ModelResponse,
        tasks: Vec<HookTaskRequest>,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let cid = task.conversation_id;
        let tid = task.id;
        let (mut active_start, _) = self.context_cache.head_and_tail(cid).await?;
        let settings = self.settings.clone();
        let model_key = model.to_owned();
        let now_ms = runtime.now_ms();
        let task_reg = self.extensions.task_registry();
        let reporter = self.reporter.clone();

        runtime
            .commit_with_read(
                CommitOptions::default(),
                move |tx, _cur| tx.latest_active_head(cid),
                move |w, _cur, fresh_head| {
                    active_start = merge_active_head(active_start, fresh_head);
                    let answer_eid =
                        append_answer_and_usage(w, cid, tid, &response.message, &model_key)?;
                    let spawned =
                        create_hook_child_tasks(w, cid, tid, &tasks, &task_reg, &reporter)?;
                    if spawned.is_empty() {
                        let next = enter_finish_or_continue_in_tx(
                            w,
                            &mut FinishTransition {
                                cid,
                                tid,
                                answer_eid,
                                yield_continue: None,
                                settings: &settings,
                                active_start: &mut active_start,
                                now_ms,
                            },
                        )?;
                        return Ok(((), next));
                    }
                    let (mut live, _inbox) = read_candidate_live_and_inbox(w, cid)?;
                    live.generation_message = None;
                    if let Some(ref mut run) = live.run {
                        run.stage = RunStage::Yielding { answer: answer_eid };
                    }
                    write_doc_diff(w, cid, &live_doc_spec(), &live)?;
                    let cp = GenerationCheckpoint::Yield {
                        answer: answer_eid,
                        tasks: spawned.clone(),
                    }
                    .to_json()?;
                    Ok((
                        (),
                        Some(NextTaskState::Waiting {
                            checkpoint: cp,
                            on: spawned,
                            policy: JoinPolicy::AllSettled,
                        }),
                    ))
                },
            )
            .await
    }

    pub(super) async fn settle_text_answer(
        &self,
        task: &TaskRecord,
        resolved: &ResolvedAgent,
        model: &str,
        response: ModelResponse,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let cid = task.conversation_id;
        let tid = task.id;
        let hook_ctx = self
            .extensions
            .tool_context(runtime, ToolContextOptions::default());
        let mut yield_decision: Option<YieldHookDecision> = None;
        for hook in &resolved.hooks {
            match hook.on_yield(&response.message, &*hook_ctx).await {
                Ok(Some(dec)) => {
                    yield_decision = Some(dec);
                    break;
                }
                Ok(None) => {}
                Err(err) => self.reporter.emit_extension_error(
                    Some(cid),
                    Some(tid),
                    None,
                    format!("on_yield hook failed: {err}"),
                ),
            }
        }
        if let Some(YieldHookDecision::Tasks { tasks }) = yield_decision {
            return self
                .park_for_yield_tasks(task, model, response, tasks, runtime)
                .await;
        }

        let yield_continue = match yield_decision {
            Some(YieldHookDecision::Continue { content }) => Some(content),
            Some(YieldHookDecision::Tasks { .. } | _) | None => None,
        };
        let has_hooks = !resolved.hooks.is_empty();
        let (mut active_start, _) = self.context_cache.head_and_tail(cid).await?;
        let settings = self.settings.clone();
        let model_key = model.to_owned();
        let now_ms = runtime.now_ms();

        runtime
            .commit_with_read(
                CommitOptions::default(),
                move |tx, _cur| tx.latest_active_head(cid),
                move |w, _cur, fresh_head| {
                    active_start = merge_active_head(active_start, fresh_head);
                    let answer_eid =
                        append_answer_and_usage(w, cid, tid, &response.message, &model_key)?;
                    if !has_hooks && yield_continue.is_none() {
                        let _concluded = conclude_active_run_in_tx(
                            w,
                            ConcludeRunParams {
                                conversation_id: cid,
                                task_id: tid,
                                require_matching_task_id: false,
                                settings: &settings,
                                active_start: &mut active_start,
                                now_ms,
                                mode: ConcludeRunMode::Answered {
                                    answer: answer_eid,
                                    summary_reason: RunAnswerReason::Answer,
                                    last: answer_eid,
                                    cut: None,
                                    apply_final_boundary: true,
                                    convert_partial_stream: false,
                                    partial_error: None,
                                    unstarted_abort_calls: &[],
                                },
                            },
                        )?;
                        return Ok(((), Some(completed_answer(answer_eid))));
                    }
                    let next = enter_finish_or_continue_in_tx(
                        w,
                        &mut FinishTransition {
                            cid,
                            tid,
                            answer_eid,
                            yield_continue,
                            settings: &settings,
                            active_start: &mut active_start,
                            now_ms,
                        },
                    )?;
                    Ok(((), next))
                },
            )
            .await
    }

    pub(super) async fn run_yield_phase(
        &self,
        task: &TaskRecord,
        answer_eid: EntryId,
        task_ids: Vec<TaskId>,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let cid = task.conversation_id;
        let tid = task.id;
        let outcomes = runtime.outcomes(&task_ids).await?;
        let cont_blocks = find_yield_continuation(&outcomes);
        let live_now: LiveState = read_doc_typed(&self.session, cid, DOC_LIVE).await?;
        let is_turn_limit_yield = matches!(
            live_now.run.as_ref().map(|r| r.stage),
            Some(RunStage::Active)
        );
        let turns = live_now.run.as_ref().map_or(0, |r| r.turns);

        if is_turn_limit_yield && cont_blocks.is_none() {
            return self
                .fail_run(
                    task,
                    runtime,
                    RunFailureReason::TurnLimit,
                    Some(format!("{turns} turns")),
                )
                .await;
        }

        let (mut active_start, last_before) = self.context_cache.head_and_tail(cid).await?;
        let settings = self.settings.clone();
        let now_ms = runtime.now_ms();
        let stage_hook = self.stage_concluded_hook();

        let result = runtime
            .commit_with_read(
                CommitOptions::default(),
                move |tx, _cur| tx.latest_active_head(cid),
                move |w, _cur, fresh_head| {
                    active_start = merge_active_head(active_start, fresh_head);
                    if is_turn_limit_yield {
                        let (concluded, next) = settle_turn_limit_yield_in_tx(
                            w,
                            cont_blocks,
                            &mut TurnLimitYieldCtx {
                                cid,
                                tid,
                                answer_eid,
                                turns,
                                last_before,
                                settings: &settings,
                                active_start: &mut active_start,
                                now_ms,
                            },
                        )?;
                        stage_if_concluded(tid, concluded.as_ref(), stage_hook.as_ref());
                        return Ok((concluded, next));
                    }

                    let next = enter_finish_or_continue_in_tx(
                        w,
                        &mut FinishTransition {
                            cid,
                            tid,
                            answer_eid,
                            yield_continue: cont_blocks,
                            settings: &settings,
                            active_start: &mut active_start,
                            now_ms,
                        },
                    )?;
                    Ok((None, next))
                },
            )
            .await;

        self.finish_staged_run_end(tid, result).await
    }

    pub(super) async fn run_finish_phase(
        &self,
        task: &TaskRecord,
        answer_eid: EntryId,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let cid = task.conversation_id;
        let tid = task.id;
        let agent: AgentState = read_doc_typed(&self.session, cid, DOC_AGENT).await?;
        let ceiling =
            crate::shared::doc_ops::resolve_agent_ceiling_session(&self.session, cid).await?;
        let resolved = self
            .extensions
            .resolve_agent_with_ceiling(&agent, ceiling.as_ref());
        let summary = self.derive_run_summary(cid, answer_eid).await?;
        let hook_ctx = self
            .extensions
            .tool_context(runtime, ToolContextOptions::default());
        let after_run_reqs =
            collect_after_run_tasks(&resolved, &summary, &*hook_ctx, &self.reporter).await;

        let (mut active_start, _) = self.context_cache.head_and_tail(cid).await?;
        let settings = self.settings.clone();
        let now_ms = runtime.now_ms();
        let task_reg = self.extensions.task_registry();
        let reporter = self.reporter.clone();
        let summary_reason = summary.reason;
        let summary_last = summary.last;
        let stage_hook = self.stage_concluded_hook();

        let result = runtime
            .commit_with_read(
                CommitOptions::default(),
                move |tx, _cur| tx.latest_active_head(cid),
                move |w, _cur, fresh_head| {
                    active_start = merge_active_head(active_start, fresh_head);
                    if !after_run_reqs.is_empty() {
                        let spawned = create_hook_child_tasks(
                            w,
                            cid,
                            tid,
                            &after_run_reqs,
                            &task_reg,
                            &reporter,
                        )?;
                        if !spawned.is_empty() {
                            let drain_cp = GenerationCheckpoint::Drain {
                                answer: answer_eid,
                                tasks: spawned.clone(),
                            }
                            .to_json()?;
                            return Ok((
                                None,
                                Some(NextTaskState::Waiting {
                                    checkpoint: drain_cp,
                                    on: spawned,
                                    policy: JoinPolicy::AllSettled,
                                }),
                            ));
                        }
                    }
                    let concluded = conclude_active_run_in_tx(
                        w,
                        ConcludeRunParams {
                            conversation_id: cid,
                            task_id: tid,
                            require_matching_task_id: false,
                            settings: &settings,
                            active_start: &mut active_start,
                            now_ms,
                            mode: ConcludeRunMode::Answered {
                                answer: answer_eid,
                                summary_reason,
                                last: summary_last,
                                cut: None,
                                apply_final_boundary: true,
                                convert_partial_stream: false,
                                partial_error: None,
                                unstarted_abort_calls: &[],
                            },
                        },
                    )?;
                    stage_if_concluded(tid, concluded.as_ref(), stage_hook.as_ref());
                    Ok((concluded, Some(completed_answer(answer_eid))))
                },
            )
            .await;

        self.finish_staged_run_end(tid, result).await
    }

    pub(super) async fn run_drain_phase(
        &self,
        task: &TaskRecord,
        answer_eid: EntryId,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let cid = task.conversation_id;
        let tid = task.id;
        let summary = self.derive_run_summary(cid, answer_eid).await?;
        let (mut active_start, _) = self.context_cache.head_and_tail(cid).await?;
        let settings = self.settings.clone();
        let now_ms = runtime.now_ms();
        let summary_reason = summary.reason;
        let summary_last = summary.last;
        let stage_hook = self.stage_concluded_hook();

        let result = runtime
            .commit_with_read(
                CommitOptions::default(),
                move |tx, _cur| tx.latest_active_head(cid),
                move |w, _cur, fresh_head| {
                    active_start = merge_active_head(active_start, fresh_head);
                    let concluded = conclude_active_run_in_tx(
                        w,
                        ConcludeRunParams {
                            conversation_id: cid,
                            task_id: tid,
                            require_matching_task_id: false,
                            settings: &settings,
                            active_start: &mut active_start,
                            now_ms,
                            mode: ConcludeRunMode::Answered {
                                answer: answer_eid,
                                summary_reason,
                                last: summary_last,
                                cut: None,
                                apply_final_boundary: true,
                                convert_partial_stream: false,
                                partial_error: None,
                                unstarted_abort_calls: &[],
                            },
                        },
                    )?;
                    stage_if_concluded(tid, concluded.as_ref(), stage_hook.as_ref());
                    Ok((concluded, Some(completed_answer(answer_eid))))
                },
            )
            .await;

        self.finish_staged_run_end(tid, result).await
    }

    pub(super) async fn fail_run(
        &self,
        task: &TaskRecord,
        runtime: &TaskRuntime,
        reason: RunFailureReason,
        detail: Option<String>,
    ) -> Result<(), SessionError> {
        let cid = task.conversation_id;
        let tid = task.id;
        let (mut active_start, last_before) = self.context_cache.head_and_tail(cid).await?;
        let settings = self.settings.clone();
        let now_ms = runtime.now_ms();
        let stage_hook = self.stage_concluded_hook();

        let result = runtime
            .commit_with_read(
                CommitOptions::default(),
                move |tx, _cur| tx.latest_active_head(cid),
                move |w, _cur, fresh_head| {
                    active_start = merge_active_head(active_start, fresh_head);
                    let err_msg = detail.clone().unwrap_or_else(|| reason.as_str().to_owned());
                    let concluded = conclude_active_run_in_tx(
                        w,
                        ConcludeRunParams {
                            conversation_id: cid,
                            task_id: tid,
                            require_matching_task_id: false,
                            settings: &settings,
                            active_start: &mut active_start,
                            now_ms,
                            mode: ConcludeRunMode::Failed {
                                reason,
                                detail,
                                last_hint: last_before,
                                set_run_failure: true,
                                apply_after_failed_run: true,
                                convert_partial_stream: true,
                                unstarted_abort_calls: &[],
                            },
                        },
                    )?;
                    stage_if_concluded(tid, concluded.as_ref(), stage_hook.as_ref());
                    Ok((
                        concluded,
                        Some(NextTaskState::Terminal {
                            outcome: TaskOutcome::Failed {
                                error: TaskOutcomeError {
                                    message: err_msg,
                                    detail: None,
                                },
                                result: None,
                            },
                        }),
                    ))
                },
            )
            .await;

        self.finish_staged_run_end(tid, result).await
    }
}
