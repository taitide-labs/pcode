//! `Yield`, `Finish`, `Drain`, and `fail_run` phases of `pcode.generation`.
//!
//! All `pcode.live` and `pcode.inbox` mutations read the latest candidate state inside `WriteTx`,
//! preventing lost updates under concurrent `submit` calls.

use pcode_extension::{HookTaskRequest, RunEndKind, RunEndSummary, YieldHookDecision};
use pcode_harness_domain::{
    BoundaryKind, DOC_AGENT, ENTRY_ASSISTANT, GenerationCheckpoint, GenerationTaskResult,
    InboxState, LiveState, ModelMessage, RunFailure, RunState, inbox_doc_spec, live_doc_spec,
};
use pcode_harness_public::{
    AfterFailedRunPolicy, AgentState, HarnessSettings, InboxItem, RunFailureReason,
};
use pcode_session::{
    CommitOptions, ConversationId, EntryDraft, EntryId, JoinPolicy, NextTaskState, SessionError,
    SubmissionId, SubmissionStatus, TaskId, TaskOutcome, TaskOutcomeError, TaskRecord, TaskRuntime,
    WriteTx,
};
use serde_json::json;
use std::sync::Arc;

use crate::commands::{BoundaryApplied, BoundaryParams, apply_boundary_in_tx};
use crate::doc_ops::{
    active_range_start_from_visible, append_user_input_entry, convert_partial_stream_in_tx,
    load_candidate_submissions, load_visible_entries, read_candidate_live_and_inbox,
    read_doc_typed, record_model_usage_in_tx, settle_submission, spawn_generation_task,
    write_doc_diff,
};
use crate::tasks::hook_ctx::ScopedTaskContext;
use crate::{ModelResponse, ResolvedAgent};

use super::GenerationTaskHandler;
use super::hooks::{collect_after_run_tasks, create_hook_child_tasks, find_yield_continuation};

fn completed_answer(answer_eid: EntryId) -> Option<NextTaskState> {
    let result = serde_json::to_value(GenerationTaskResult {
        entry_id: answer_eid,
    })
    .unwrap_or_else(|_| json!({ "entryId": answer_eid.get() }));
    Some(NextTaskState::Terminal {
        outcome: TaskOutcome::Completed { result },
    })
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
        live.run = Some(RunState {
            task_id: next_gen,
            inputs: placed_user_ids,
            turns: 0,
            first_entry: first_entry_id,
            yield_answer: None,
            after_run: false,
        });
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

fn append_answer_and_usage(
    w: &mut WriteTx<'_>,
    cid: ConversationId,
    tid: TaskId,
    response: &ModelResponse,
    model_key: &str,
) -> Result<EntryId, SessionError> {
    let msg = ModelMessage::Assistant {
        stop_reason: response.stop_reason,
        content: response.content.clone(),
        tool_calls: Vec::new(),
    };
    let answer_eid = w.append_entry(
        cid,
        EntryDraft {
            kind: ENTRY_ASSISTANT.to_owned(),
            model: Some(vec![msg.to_json()]),
            data: None,
            head: None,
            edits: Vec::new(),
            by_task_id: Some(tid),
        },
    )?;
    record_model_usage_in_tx(
        w,
        cid,
        model_key,
        response.usage.input_tokens,
        response.usage.output_tokens,
    )?;
    Ok(answer_eid)
}

struct FinishTransition<'a> {
    cid: ConversationId,
    tid: TaskId,
    answer_eid: EntryId,
    yield_continue: Option<&'a str>,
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
        run.yield_answer = None;
    }

    if let Some(cont_text) = tr.yield_continue {
        let applied = apply_final_boundary(
            w,
            tr.cid,
            tr.tid,
            &mut inbox,
            tr.settings,
            tr.active_start,
            tr.now_ms,
        )?;
        if applied.placed_user_ids.is_empty() && !applied.placed_reset {
            let _ceid = append_user_input_entry(w, tr.cid, cont_text, None, None, Some(tr.tid))?;
            let next_gen = spawn_generation_task(w, tr.cid)?;
            if let Some(ref mut run) = live.run {
                run.task_id = next_gen;
                run.turns = 0;
            }
            write_doc_diff(w, tr.cid, &live_doc_spec(), &live)?;
            return Ok(completed_answer(tr.answer_eid));
        }
        settle_run_inputs_in_tx(
            w,
            &mut live,
            SubmissionStatus::Done,
            Some(tr.answer_eid),
            None,
            tr.now_ms,
        )?;
        start_successor_if_needed(
            w,
            tr.cid,
            &mut live,
            applied.placed_user_ids,
            applied.first_entry_id,
        )?;
        write_doc_diff(w, tr.cid, &live_doc_spec(), &live)?;
        return Ok(completed_answer(tr.answer_eid));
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
        yield_answer: None,
        after_run: true,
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

impl GenerationTaskHandler {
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
        let task_reg = self.extensions.task_registry().clone();

        runtime
            .commit(CommitOptions::default(), move |w, _cur| {
                let answer_eid = append_answer_and_usage(w, cid, tid, &response, &model_key)?;
                let spawned = create_hook_child_tasks(w, cid, tid, &tasks, &task_reg)?;
                if spawned.is_empty() {
                    return enter_finish_or_continue_in_tx(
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
                    );
                }
                let (mut live, _inbox) = read_candidate_live_and_inbox(w, cid)?;
                live.generation_message = None;
                if let Some(ref mut run) = live.run {
                    run.yield_answer = Some(answer_eid);
                }
                write_doc_diff(w, cid, &live_doc_spec(), &live)?;
                let cp = GenerationCheckpoint::Yield {
                    answer: answer_eid,
                    tasks: spawned.clone(),
                }
                .to_json()?;
                Ok(Some(NextTaskState::Waiting {
                    checkpoint: cp,
                    on: spawned,
                    policy: JoinPolicy::AllSettled,
                }))
            })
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
        let hook_ctx = ScopedTaskContext::new(
            Arc::clone(&self.session),
            self.settings.clone(),
            runtime,
            String::new(),
            None,
            None,
        );
        let mut yield_decision: Option<YieldHookDecision> = None;
        for hook in &resolved.hooks {
            if let Ok(Some(dec)) = hook.on_yield(&response.content, &hook_ctx).await {
                yield_decision = Some(dec);
                break;
            }
        }
        if let Some(YieldHookDecision::Tasks { tasks }) = yield_decision {
            return self
                .park_for_yield_tasks(task, model, response, tasks, runtime)
                .await;
        }

        let yield_continue = match yield_decision {
            Some(YieldHookDecision::Continue { content }) => Some(content),
            Some(YieldHookDecision::Tasks { .. }) | None => None,
        };
        let visible = load_visible_entries(&self.session, cid, None).await?;
        let mut active_start = active_range_start_from_visible(&visible);
        let settings = self.settings.clone();
        let model_key = model.to_owned();
        let now_ms = runtime.now_ms();

        runtime
            .commit(CommitOptions::default(), move |w, _cur| {
                let answer_eid = append_answer_and_usage(w, cid, tid, &response, &model_key)?;
                enter_finish_or_continue_in_tx(
                    w,
                    &mut FinishTransition {
                        cid,
                        tid,
                        answer_eid,
                        yield_continue: yield_continue.as_deref(),
                        settings: &settings,
                        active_start: &mut active_start,
                        now_ms,
                    },
                )
            })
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
        let cont_text = find_yield_continuation(&outcomes);
        let visible = load_visible_entries(&self.session, cid, None).await?;
        let mut active_start = active_range_start_from_visible(&visible);
        let settings = self.settings.clone();
        let now_ms = runtime.now_ms();

        runtime
            .commit(CommitOptions::default(), move |w, _cur| {
                enter_finish_or_continue_in_tx(
                    w,
                    &mut FinishTransition {
                        cid,
                        tid,
                        answer_eid,
                        yield_continue: cont_text.as_deref(),
                        settings: &settings,
                        active_start: &mut active_start,
                        now_ms,
                    },
                )
            })
            .await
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
        let hook_ctx = ScopedTaskContext::new(
            Arc::clone(&self.session),
            self.settings.clone(),
            runtime,
            String::new(),
            None,
            None,
        );
        let after_run_reqs = collect_after_run_tasks(&resolved, answer_eid, &hook_ctx).await;

        let visible = load_visible_entries(&self.session, cid, None).await?;
        let mut active_start = active_range_start_from_visible(&visible);
        let settings = self.settings.clone();
        let now_ms = runtime.now_ms();
        let task_reg = self.extensions.task_registry().clone();

        runtime
            .commit(CommitOptions::default(), move |w, _cur| {
                if !after_run_reqs.is_empty() {
                    let spawned = create_hook_child_tasks(w, cid, tid, &after_run_reqs, &task_reg)?;
                    if !spawned.is_empty() {
                        let drain_cp = GenerationCheckpoint::Drain {
                            answer: answer_eid,
                            tasks: spawned.clone(),
                        }
                        .to_json()?;
                        return Ok(Some(NextTaskState::Waiting {
                            checkpoint: drain_cp,
                            on: spawned,
                            policy: JoinPolicy::AllSettled,
                        }));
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
                Ok(completed_answer(answer_eid))
            })
            .await?;

        if let Some(rec) = runtime.get_task(tid).await?
            && rec.status == pcode_session::TaskStatus::Terminal
        {
            notify_run_end(
                &resolved,
                &RunEndSummary {
                    conversation_id: cid,
                    task_id: tid,
                    end: RunEndKind::Answered {
                        answer_entry_id: answer_eid,
                    },
                },
            );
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
        let visible = load_visible_entries(&self.session, cid, None).await?;
        let mut active_start = active_range_start_from_visible(&visible);
        let settings = self.settings.clone();
        let now_ms = runtime.now_ms();

        runtime
            .commit(CommitOptions::default(), move |w, _cur| {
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
                Ok(completed_answer(answer_eid))
            })
            .await?;

        let agent: AgentState = read_doc_typed(&self.session, cid, DOC_AGENT).await?;
        let resolved = self.extensions.resolve_agent(&agent);
        notify_run_end(
            &resolved,
            &RunEndSummary {
                conversation_id: cid,
                task_id: tid,
                end: RunEndKind::Answered {
                    answer_entry_id: answer_eid,
                },
            },
        );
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
        let mut active_start = active_range_start_from_visible(&visible);
        let settings = self.settings.clone();
        let now_ms = runtime.now_ms();

        runtime
            .commit(CommitOptions::default(), move |w, _cur| {
                let (mut live, mut inbox) = read_candidate_live_and_inbox(w, cid)?;
                let failed_inputs = live
                    .run
                    .as_ref()
                    .map(|r| r.inputs.clone())
                    .unwrap_or_default();
                let first_entry = live.run.as_ref().and_then(|r| r.first_entry);
                settle_run_inputs_in_tx(
                    w,
                    &mut live,
                    SubmissionStatus::Unanswered,
                    None,
                    Some(reason.as_str()),
                    now_ms,
                )?;
                let _partial_eid = convert_partial_stream_in_tx(w, cid, tid, &mut live)?;
                live.tools.clear();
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
                Ok(Some(NextTaskState::Terminal {
                    outcome: TaskOutcome::Failed {
                        error: TaskOutcomeError {
                            message: detail.unwrap_or_else(|| reason.as_str().to_owned()),
                            detail: None,
                        },
                        result: None,
                    },
                }))
            })
            .await?;

        let agent: AgentState = read_doc_typed(&self.session, cid, DOC_AGENT).await?;
        let resolved = self.extensions.resolve_agent(&agent);
        notify_run_end(
            &resolved,
            &RunEndSummary {
                conversation_id: cid,
                task_id: tid,
                end: RunEndKind::Unanswered {
                    reason: reason.as_str().to_owned(),
                },
            },
        );
        Ok(())
    }
}

fn notify_run_end(resolved: &ResolvedAgent, summary: &RunEndSummary) {
    for hook in &resolved.hooks {
        let _ignored = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            hook.on_run_end(summary);
        }));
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
                    InboxItem::Write { .. } => retained.push(item),
                    InboxItem::Steer { id, .. } | InboxItem::FollowUp { id, .. } => {
                        withdrawn_ids.push(id);
                    }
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
        AfterFailedRunPolicy::Continue => {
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
