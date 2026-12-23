use pcode_durable_engine::{
    CommitOptions, ConversationId, EntryDraft, EntryId, JoinPolicy, NextTaskState, SessionError,
    SubmissionId, SubmissionStatus, TaskId, TaskOutcome, TaskOutcomeError, TaskRecord, TaskRuntime,
    WriteTx,
};
use pcode_extension::{
    HarnessReport, HookTaskRequest, ReportKind, RunAnswerReason, RunCut, RunEnd, RunEndContext,
    RunSummary, YieldHookDecision,
};
use pcode_harness_domain::{
    AssistantMessage, AssistantStopReason, BoundaryKind, DOC_AGENT, DOC_LIVE, ENTRY_ASSISTANT,
    GenerationCheckpoint, GenerationTaskResult, InboxState, LiveState, ModelMessage, RunFailure,
    RunStage, RunState, UserContentBlock, has_queued_reset, inbox_doc_spec, live_doc_spec,
};
use pcode_harness_public::{
    AfterFailedRunPolicy, AgentState, HarnessSettings, InboxItem, RunFailureReason,
};
use serde_json::json;

use crate::commands::{BoundaryApplied, BoundaryParams, apply_boundary_in_tx};
use crate::shared::doc_ops::{
    active_range_start_from_visible, append_user_input_entry, convert_partial_stream_in_tx,
    encode_model_message, load_candidate_submissions, load_visible_entries, merge_active_head,
    read_candidate_live_and_inbox, read_doc_typed, record_model_usage_in_tx, settle_submission,
    spawn_generation_task, write_doc_diff,
};
use crate::shared::model_types::{ModelResponse, ResolvedAgent, ToolContextOptions};

use super::GenerationTaskHandler;
use super::hooks::{collect_after_run_tasks, create_hook_child_tasks, find_yield_continuation};

pub(super) fn completed_answer(answer_eid: EntryId) -> NextTaskState {
    let result = serde_json::to_value(GenerationTaskResult {
        entry_id: answer_eid,
    })
    .unwrap_or_else(|_| json!({ "entryId": answer_eid.get() }));
    NextTaskState::Terminal {
        outcome: TaskOutcome::Completed { result },
    }
}

pub(super) fn settle_run_inputs_in_tx(
    w: &mut WriteTx<'_>,
    live: &mut LiveState,
    status: SubmissionStatus,
    answer_entry_id: Option<EntryId>,
    reason: Option<&str>,
    now_ms: u64,
) -> Result<(), SessionError> {
    if let Some(run) = live.run.take() {
        let subs = load_candidate_submissions(w, run.inputs.iter().copied())?;
        for sid in run.inputs {
            if let Some(sub) = subs.get(&sid).cloned() {
                settle_submission(w, sub, status, answer_entry_id, reason, now_ms)?;
            }
        }
    }
    Ok(())
}

pub(super) fn start_successor_if_needed(
    w: &mut WriteTx<'_>,
    cid: ConversationId,
    live: &mut LiveState,
    placed_user_ids: Vec<SubmissionId>,
    first_entry_id: Option<EntryId>,
) -> Result<(), SessionError> {
    if !placed_user_ids.is_empty() {
        let next_gen = spawn_generation_task(w, cid)?;
        live.run = Some(RunState::new_active(
            next_gen,
            placed_user_ids,
            first_entry_id,
        ));
    }
    Ok(())
}

pub(super) fn apply_final_boundary(
    w: &mut WriteTx<'_>,
    cid: ConversationId,
    tid: TaskId,
    inbox: &mut InboxState,
    settings: &HarnessSettings,
    active_start: &mut Option<EntryId>,
    now_ms: u64,
) -> Result<BoundaryApplied, SessionError> {
    apply_boundary_in_tx(
        w,
        inbox,
        active_start,
        &BoundaryParams {
            conversation_id: cid,
            boundary: BoundaryKind::Final,
            settings,
            now_ms,
            by_task_id: Some(tid),
        },
    )
}

pub(super) fn inbox_allows_continuation(inbox: &InboxState) -> bool {
    !has_queued_reset(inbox)
        && !inbox
            .items
            .iter()
            .any(|item| matches!(item, InboxItem::Steer { .. } | InboxItem::FollowUp { .. }))
}

fn append_answer_and_usage(
    w: &mut WriteTx<'_>,
    cid: ConversationId,
    tid: TaskId,
    message: &AssistantMessage,
    fallback_model_key: &str,
) -> Result<EntryId, SessionError> {
    let model_key = if !message.provider.is_empty() && !message.model.is_empty() {
        format!("{}/{}", message.provider, message.model)
    } else {
        fallback_model_key.to_owned()
    };
    let encoded = encode_model_message(&ModelMessage::assistant(message.clone()))?;
    let answer_eid = w.append_entry(
        cid,
        EntryDraft {
            kind: ENTRY_ASSISTANT.to_owned(),
            model: Some(vec![encoded]),
            data: None,
            head: None,
            edits: Vec::new(),
            by_task_id: Some(tid),
        },
    )?;
    record_model_usage_in_tx(w, cid, &model_key, message.usage)?;
    Ok(answer_eid)
}

struct FinishTransition<'a> {
    cid: ConversationId,
    tid: TaskId,
    answer_eid: EntryId,
    yield_continue: Option<Vec<UserContentBlock>>,
    settings: &'a HarnessSettings,
    active_start: &'a mut Option<EntryId>,
    now_ms: u64,
}

fn enter_finish_or_continue_in_tx(
    w: &mut WriteTx<'_>,
    tr: &mut FinishTransition<'_>,
) -> Result<Option<NextTaskState>, SessionError> {
    let (mut live, mut inbox) = read_candidate_live_and_inbox(w, tr.cid)?;
    live.generation_message = None;
    if let Some(ref mut run) = live.run {
        run.stage = RunStage::Active;
    }

    if let Some(cont_blocks) = tr.yield_continue.take()
        && inbox_allows_continuation(&inbox)
    {
        let _applied = apply_final_boundary(
            w,
            tr.cid,
            tr.tid,
            &mut inbox,
            tr.settings,
            tr.active_start,
            tr.now_ms,
        )?;
        let _ceid = append_user_input_entry(w, tr.cid, cont_blocks, None, None, Some(tr.tid))?;
        let next_gen = spawn_generation_task(w, tr.cid)?;
        if let Some(ref mut run) = live.run {
            run.task_id = next_gen;
            run.turns = 0;
        }
        write_doc_diff(w, tr.cid, &live_doc_spec(), &live)?;
        return Ok(Some(completed_answer(tr.answer_eid)));
    }

    let first_entry = live.run.as_ref().and_then(|r| r.first_entry);
    settle_run_inputs_in_tx(
        w,
        &mut live,
        SubmissionStatus::Done,
        Some(tr.answer_eid),
        None,
        tr.now_ms,
    )?;
    live.run = Some(RunState {
        task_id: tr.tid,
        inputs: Vec::new(),
        turns: 0,
        first_entry: first_entry.or(Some(tr.answer_eid)),
        stage: RunStage::AfterRun,
    });
    write_doc_diff(w, tr.cid, &live_doc_spec(), &live)?;

    let finish_cp = GenerationCheckpoint::Finish {
        answer: tr.answer_eid,
    }
    .to_json()?;
    Ok(Some(NextTaskState::Running {
        checkpoint: finish_cp,
    }))
}

struct TurnLimitYieldCtx<'a> {
    cid: ConversationId,
    tid: TaskId,
    answer_eid: EntryId,
    turns: u32,
    last_before: Option<EntryId>,
    settings: &'a HarnessSettings,
    active_start: &'a mut Option<EntryId>,
    now_ms: u64,
}

fn settle_turn_limit_yield_in_tx(
    w: &mut WriteTx<'_>,
    cont_blocks: Option<Vec<UserContentBlock>>,
    ctx: &mut TurnLimitYieldCtx<'_>,
) -> Result<(Option<RunEnd>, Option<NextTaskState>), SessionError> {
    let (mut live, mut inbox) = read_candidate_live_and_inbox(w, ctx.cid)?;
    live.tools.clear();
    live.nested_tools.clear();
    if let Some(blocks) = cont_blocks
        && inbox_allows_continuation(&inbox)
    {
        let _ceid = append_user_input_entry(w, ctx.cid, blocks, None, None, Some(ctx.tid))?;
        let next_gen = spawn_generation_task(w, ctx.cid)?;
        if let Some(ref mut run) = live.run {
            run.task_id = next_gen;
            run.turns = 0;
        }
        write_doc_diff(w, ctx.cid, &live_doc_spec(), &live)?;
        return Ok((None, Some(completed_answer(ctx.answer_eid))));
    }
    let failed_inputs = live.run.as_ref().map_or_default(|r| r.inputs.clone());
    let first_entry = live.run.as_ref().and_then(|r| r.first_entry);
    let detail = format!("{} turns", ctx.turns);
    settle_run_inputs_in_tx(
        w,
        &mut live,
        SubmissionStatus::Unanswered,
        None,
        Some(RunFailureReason::TurnLimit.as_str()),
        ctx.now_ms,
    )?;
    live.run_failure = Some(RunFailure {
        task_id: ctx.tid,
        inputs: failed_inputs,
        reason: RunFailureReason::TurnLimit,
        detail: Some(detail.clone()),
        first_entry,
    });
    apply_after_failed_run_policy(
        w,
        ctx.cid,
        &mut live,
        &mut inbox,
        ctx.settings,
        ctx.active_start,
        ctx.now_ms,
    )?;
    write_doc_diff(w, ctx.cid, &live_doc_spec(), &live)?;
    let run_end = RunEnd::Unanswered {
        task_id: ctx.tid,
        reason: RunFailureReason::TurnLimit.as_str().to_owned(),
        detail: Some(detail.clone()),
        first: first_entry,
        last: ctx.last_before,
    };
    Ok((
        Some(run_end),
        Some(NextTaskState::Terminal {
            outcome: TaskOutcome::Failed {
                error: TaskOutcomeError {
                    message: detail,
                    detail: None,
                },
                result: None,
            },
        }),
    ))
}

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
        let visible = load_visible_entries(&self.session, cid, None).await?;
        let last = visible
            .last()
            .map_or(answer_eid, |entry| entry.id.max(answer_eid));
        let is_tool_terminate = self
            .session
            .get_entry(answer_eid)
            .await?
            .and_then(|e| e.model)
            .is_some_and(|msgs| {
                msgs.iter().any(|raw| {
                    matches!(
                        ModelMessage::from_json(raw),
                        Ok(ModelMessage::Assistant(asst))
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
        let now_ms = runtime.now_ms();

        runtime
            .commit(CommitOptions::default(), move |w, _cur| {
                let (mut live, _inbox) = read_candidate_live_and_inbox(w, cid)?;
                settle_run_inputs_in_tx(
                    w,
                    &mut live,
                    SubmissionStatus::Done,
                    Some(answer_eid),
                    None,
                    now_ms,
                )?;
                live.run = None;
                live.generation_message = None;
                live.tools.clear();
                live.nested_tools.clear();
                write_doc_diff(w, cid, &live_doc_spec(), &live)?;
                Ok(Some(completed_answer(answer_eid)))
            })
            .await?;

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

        let agent: AgentState = read_doc_typed(&self.session, cid, DOC_AGENT).await?;
        let resolved = self.extensions.resolve_agent(&agent);
        let run_end_ctx = self.extensions.run_end_context(cid);
        notify_run_end(
            &resolved,
            &RunEnd::Answered {
                task_id: tid,
                summary,
                cut: Some(RunCut::RestartLimit),
            },
            &*run_end_ctx,
            &self.reporter,
        )
        .await;
        Ok(())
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
        let visible = load_visible_entries(&self.session, cid, None).await?;
        let mut active_start = active_range_start_from_visible(&visible);
        let settings = self.settings.clone();
        let model_key = model.to_owned();
        let now_ms = runtime.now_ms();
        let task_reg = self.extensions.task_registry();
        let reporter = self.reporter.clone();

        runtime
            .commit_with_read(
                CommitOptions::default(),
                async move |tx, _cur| tx.latest_active_head(cid).await,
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
        let visible = load_visible_entries(&self.session, cid, None).await?;
        let mut active_start = active_range_start_from_visible(&visible);
        let settings = self.settings.clone();
        let model_key = model.to_owned();
        let now_ms = runtime.now_ms();

        runtime
            .commit_with_read(
                CommitOptions::default(),
                async move |tx, _cur| tx.latest_active_head(cid).await,
                move |w, _cur, fresh_head| {
                    active_start = merge_active_head(active_start, fresh_head);
                    let answer_eid =
                        append_answer_and_usage(w, cid, tid, &response.message, &model_key)?;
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

        let visible = load_visible_entries(&self.session, cid, None).await?;
        let last_before = visible.last().map(|e| e.id);
        let mut active_start = active_range_start_from_visible(&visible);
        let settings = self.settings.clone();
        let now_ms = runtime.now_ms();

        let turn_limit_end = runtime
            .commit_with_read(
                CommitOptions::default(),
                async move |tx, _cur| tx.latest_active_head(cid).await,
                move |w, _cur, fresh_head| {
                    active_start = merge_active_head(active_start, fresh_head);
                    if is_turn_limit_yield {
                        return settle_turn_limit_yield_in_tx(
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
                        );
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
            .await?;

        if let Some(run_end) = turn_limit_end {
            let agent: AgentState = read_doc_typed(&self.session, cid, DOC_AGENT).await?;
            let resolved = self.extensions.resolve_agent(&agent);
            let run_end_ctx = self.extensions.run_end_context(cid);
            notify_run_end(&resolved, &run_end, &*run_end_ctx, &self.reporter).await;
        }
        Ok(())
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
        let resolved = self.extensions.resolve_agent(&agent);
        let summary = self.derive_run_summary(cid, answer_eid).await?;
        let hook_ctx = self
            .extensions
            .tool_context(runtime, ToolContextOptions::default());
        let after_run_reqs =
            collect_after_run_tasks(&resolved, &summary, &*hook_ctx, &self.reporter).await;

        let visible = load_visible_entries(&self.session, cid, None).await?;
        let mut active_start = active_range_start_from_visible(&visible);
        let settings = self.settings.clone();
        let now_ms = runtime.now_ms();
        let task_reg = self.extensions.task_registry();
        let reporter = self.reporter.clone();

        let ended_now = runtime
            .commit_with_read(
                CommitOptions::default(),
                async move |tx, _cur| tx.latest_active_head(cid).await,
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
                                false,
                                Some(NextTaskState::Waiting {
                                    checkpoint: drain_cp,
                                    on: spawned,
                                    policy: JoinPolicy::AllSettled,
                                }),
                            ));
                        }
                    }
                    let (mut live, mut inbox) = read_candidate_live_and_inbox(w, cid)?;
                    live.run = None;
                    let applied = apply_final_boundary(
                        w,
                        cid,
                        tid,
                        &mut inbox,
                        &settings,
                        &mut active_start,
                        now_ms,
                    )?;
                    start_successor_if_needed(
                        w,
                        cid,
                        &mut live,
                        applied.placed_user_ids,
                        applied.first_entry_id,
                    )?;
                    write_doc_diff(w, cid, &live_doc_spec(), &live)?;
                    Ok((true, Some(completed_answer(answer_eid))))
                },
            )
            .await?;

        if ended_now {
            let run_end_ctx = self.extensions.run_end_context(cid);
            notify_run_end(
                &resolved,
                &RunEnd::Answered {
                    task_id: tid,
                    summary,
                    cut: None,
                },
                &*run_end_ctx,
                &self.reporter,
            )
            .await;
        }
        Ok(())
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
        let visible = load_visible_entries(&self.session, cid, None).await?;
        let mut active_start = active_range_start_from_visible(&visible);
        let settings = self.settings.clone();
        let now_ms = runtime.now_ms();

        runtime
            .commit_with_read(
                CommitOptions::default(),
                async move |tx, _cur| tx.latest_active_head(cid).await,
                move |w, _cur, fresh_head| {
                    active_start = merge_active_head(active_start, fresh_head);
                    let (mut live, mut inbox) = read_candidate_live_and_inbox(w, cid)?;
                    live.run = None;
                    let applied = apply_final_boundary(
                        w,
                        cid,
                        tid,
                        &mut inbox,
                        &settings,
                        &mut active_start,
                        now_ms,
                    )?;
                    start_successor_if_needed(
                        w,
                        cid,
                        &mut live,
                        applied.placed_user_ids,
                        applied.first_entry_id,
                    )?;
                    write_doc_diff(w, cid, &live_doc_spec(), &live)?;
                    Ok(((), Some(completed_answer(answer_eid))))
                },
            )
            .await?;

        let agent: AgentState = read_doc_typed(&self.session, cid, DOC_AGENT).await?;
        let resolved = self.extensions.resolve_agent(&agent);
        let run_end_ctx = self.extensions.run_end_context(cid);
        notify_run_end(
            &resolved,
            &RunEnd::Answered {
                task_id: tid,
                summary,
                cut: None,
            },
            &*run_end_ctx,
            &self.reporter,
        )
        .await;
        Ok(())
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
        let visible = load_visible_entries(&self.session, cid, None).await?;
        let last_before = visible.last().map(|e| e.id);
        let mut active_start = active_range_start_from_visible(&visible);
        let settings = self.settings.clone();
        let now_ms = runtime.now_ms();
        let detail_for_end = detail.clone();

        let (first_entry, partial_eid) = runtime
            .commit_with_read(
                CommitOptions::default(),
                async move |tx, _cur| tx.latest_active_head(cid).await,
                move |w, _cur, fresh_head| {
                    active_start = merge_active_head(active_start, fresh_head);
                    let (mut live, mut inbox) = read_candidate_live_and_inbox(w, cid)?;
                    let failed_inputs = live.run.as_ref().map_or_default(|r| r.inputs.clone());
                    let first_entry = live.run.as_ref().and_then(|r| r.first_entry);
                    settle_run_inputs_in_tx(
                        w,
                        &mut live,
                        SubmissionStatus::Unanswered,
                        None,
                        Some(reason.as_str()),
                        now_ms,
                    )?;
                    let partial_eid =
                        convert_partial_stream_in_tx(w, cid, tid, &mut live, detail.clone())?;
                    live.tools.clear();
                    live.nested_tools.clear();
                    live.run_failure = Some(RunFailure {
                        task_id: tid,
                        inputs: failed_inputs,
                        reason,
                        detail: detail.clone(),
                        first_entry,
                    });
                    apply_after_failed_run_policy(
                        w,
                        cid,
                        &mut live,
                        &mut inbox,
                        &settings,
                        &mut active_start,
                        now_ms,
                    )?;
                    write_doc_diff(w, cid, &live_doc_spec(), &live)?;
                    Ok((
                        (first_entry, partial_eid),
                        Some(NextTaskState::Terminal {
                            outcome: TaskOutcome::Failed {
                                error: TaskOutcomeError {
                                    message: detail.unwrap_or_else(|| reason.as_str().to_owned()),
                                    detail: None,
                                },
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
        notify_run_end(
            &resolved,
            &RunEnd::Unanswered {
                task_id: tid,
                reason: reason.as_str().to_owned(),
                detail: detail_for_end,
                first: first_entry,
                last: partial_eid.or(last_before),
            },
            &*run_end_ctx,
            &self.reporter,
        )
        .await;
        Ok(())
    }
}

pub(super) async fn notify_run_end(
    resolved: &ResolvedAgent,
    end: &RunEnd,
    ctx: &dyn RunEndContext,
    reporter: &crate::shared::model_types::Reporter,
) {
    for hook in &resolved.hooks {
        if let Err(err) = hook.on_run_end(end, ctx).await {
            reporter.emit_extension_error(
                Some(ctx.conversation_id()),
                None,
                None,
                format!("on_run_end hook failed: {err}"),
            );
        }
    }
}

pub(super) fn apply_after_failed_run_policy(
    w: &mut WriteTx<'_>,
    cid: ConversationId,
    live: &mut LiveState,
    inbox: &mut InboxState,
    settings: &HarnessSettings,
    active_start: &mut Option<EntryId>,
    now_ms: u64,
) -> Result<(), SessionError> {
    match settings.after_failed_run {
        AfterFailedRunPolicy::Keep => Ok(()),
        AfterFailedRunPolicy::Withdraw => {
            let mut retained = Vec::new();
            let mut withdrawn_ids = Vec::new();
            for item in inbox.items.drain(..) {
                match item {
                    InboxItem::Steer { id, .. } | InboxItem::FollowUp { id, .. } => {
                        withdrawn_ids.push(id);
                    }
                    InboxItem::Write { .. } | _ => retained.push(item),
                }
            }
            inbox.items = retained;
            if !withdrawn_ids.is_empty() {
                let subs = load_candidate_submissions(w, withdrawn_ids.iter().copied())?;
                write_doc_diff(w, cid, &inbox_doc_spec(), inbox)?;
                for sid in withdrawn_ids {
                    if let Some(sub) = subs.get(&sid).cloned() {
                        settle_submission(
                            w,
                            sub,
                            SubmissionStatus::Unanswered,
                            None,
                            Some("run_failed"),
                            now_ms,
                        )?;
                    }
                }
            }
            Ok(())
        }
        AfterFailedRunPolicy::Continue | _ => {
            if inbox.items.is_empty() {
                return Ok(());
            }
            let applied = apply_boundary_in_tx(
                w,
                inbox,
                active_start,
                &BoundaryParams {
                    conversation_id: cid,
                    boundary: BoundaryKind::Final,
                    settings,
                    now_ms,
                    by_task_id: None,
                },
            )?;
            start_successor_if_needed(
                w,
                cid,
                live,
                applied.placed_user_ids,
                applied.first_entry_id,
            )
        }
    }
}
