use pcode_durable_engine::{
    ConversationId, EntryDraft, EntryId, SessionError, SubmissionId, SubmissionStatus,
    TaskEnvelopeData, TaskId, TaskOutcome, TaskRecord, TerminalCleanupFn, WriteTx,
};
use pcode_extension::{ExtensionHooks, RunAnswerReason, RunCut, RunEnd, RunSummary};
use pcode_harness_domain::{
    BoundaryKind, BuiltinTaskKind, CompactionFailure, CompactionTaskInput, DOC_AGENT, DOC_LIVE,
    ENTRY_TOOL_RESULT, InboxState, LiveState, ModelMessage, RunFailure, RunStage, RunState,
    ToolCallBlock, ToolCheckpoint, ToolResultMessage, ToolSlotStatus, inbox_doc_spec,
    live_doc_spec,
};
use pcode_harness_public::{
    AfterFailedRunPolicy, AgentState, CompactionReason, HarnessSettings, InboxItem,
    RunFailureReason,
};
use serde_json::json;
use std::collections::BTreeMap;
use std::sync::Arc;

use crate::commands::{BoundaryParams, apply_boundary_in_tx};
use crate::shared::doc_ops::{
    convert_partial_stream_in_tx, encode_model_message, load_candidate_submissions,
    read_candidate_doc_typed, read_candidate_live_and_inbox, settle_submission,
    spawn_generation_task, write_doc_diff,
};
use crate::shared::run_end::RunEndPort;

pub type ResolveHooksFn = Arc<dyn Fn(&AgentState) -> Vec<Arc<dyn ExtensionHooks>> + Send + Sync>;

#[derive(Debug, Clone)]
pub struct ConcludedRun {
    pub conversation_id: ConversationId,
    pub run_end: RunEnd,
    pub agent: AgentState,
    pub first_entry: Option<EntryId>,
    pub partial_entry_id: Option<EntryId>,
}

#[derive(Debug)]
pub enum ConcludeRunMode<'a> {
    Answered {
        answer: EntryId,
        summary_reason: RunAnswerReason,
        last: EntryId,
        cut: Option<RunCut>,
        apply_final_boundary: bool,
        convert_partial_stream: bool,
        partial_error: Option<String>,
        unstarted_abort_calls: &'a [ToolCallBlock],
    },
    Failed {
        reason: RunFailureReason,
        detail: Option<String>,
        last_hint: Option<EntryId>,
        set_run_failure: bool,
        apply_after_failed_run: bool,
        convert_partial_stream: bool,
        unstarted_abort_calls: &'a [ToolCallBlock],
    },
}

#[derive(Debug)]
pub struct ConcludeRunParams<'a> {
    pub conversation_id: ConversationId,
    pub task_id: TaskId,
    pub require_matching_task_id: bool,
    pub settings: &'a HarnessSettings,
    pub active_start: &'a mut Option<EntryId>,
    pub now_ms: u64,
    pub mode: ConcludeRunMode<'a>,
}

pub(crate) fn settle_run_inputs_in_tx(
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

pub(crate) fn start_successor_if_needed(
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

pub(crate) fn apply_after_failed_run_policy(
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

fn append_unstarted_abort_results(
    w: &mut WriteTx<'_>,
    cid: ConversationId,
    tid: TaskId,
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

struct RunConclusionCtx<'a> {
    cid: ConversationId,
    tid: TaskId,
    first_entry: Option<EntryId>,
    settings: &'a HarnessSettings,
    active_start: &'a mut Option<EntryId>,
    now_ms: u64,
}

struct AnsweredOutcome<'a> {
    answer: EntryId,
    summary_reason: RunAnswerReason,
    last: EntryId,
    cut: Option<RunCut>,
    apply_final_boundary: bool,
    convert_partial_stream: bool,
    partial_error: Option<String>,
    unstarted_abort_calls: &'a [ToolCallBlock],
}

fn conclude_answered_in_tx(
    w: &mut WriteTx<'_>,
    live: &mut LiveState,
    inbox: &mut InboxState,
    ctx: &mut RunConclusionCtx<'_>,
    ans: AnsweredOutcome<'_>,
) -> Result<(RunEnd, Option<EntryId>), SessionError> {
    let partial_eid = if ans.convert_partial_stream {
        convert_partial_stream_in_tx(w, ctx.cid, ctx.tid, live, ans.partial_error)?
    } else {
        None
    };
    let synth_last =
        append_unstarted_abort_results(w, ctx.cid, ctx.tid, live, ans.unstarted_abort_calls)?;
    settle_run_inputs_in_tx(
        w,
        live,
        SubmissionStatus::Done,
        Some(ans.answer),
        None,
        ctx.now_ms,
    )?;
    live.generation_message = None;
    live.tools.clear();
    live.nested_tools.clear();

    if ans.apply_final_boundary {
        let applied = apply_boundary_in_tx(
            w,
            inbox,
            ctx.active_start,
            &BoundaryParams {
                conversation_id: ctx.cid,
                boundary: BoundaryKind::Final,
                settings: ctx.settings,
                now_ms: ctx.now_ms,
                by_task_id: Some(ctx.tid),
            },
        )?;
        start_successor_if_needed(
            w,
            ctx.cid,
            live,
            applied.placed_user_ids,
            applied.first_entry_id,
        )?;
    }

    let effective_last = synth_last
        .or(partial_eid)
        .unwrap_or(ans.last)
        .max(ans.answer);
    let run_end = RunEnd::Answered {
        task_id: ctx.tid,
        summary: RunSummary {
            reason: ans.summary_reason,
            first: ctx.first_entry.unwrap_or(ans.answer),
            answer: ans.answer,
            last: effective_last,
        },
        cut: ans.cut,
    };
    Ok((run_end, partial_eid))
}

struct FailedOutcome<'a> {
    reason: RunFailureReason,
    detail: Option<String>,
    last_hint: Option<EntryId>,
    set_run_failure: bool,
    apply_after_failed_run: bool,
    convert_partial_stream: bool,
    unstarted_abort_calls: &'a [ToolCallBlock],
    failed_inputs: Vec<SubmissionId>,
}

fn conclude_failed_in_tx(
    w: &mut WriteTx<'_>,
    live: &mut LiveState,
    inbox: &mut InboxState,
    ctx: &mut RunConclusionCtx<'_>,
    fail: FailedOutcome<'_>,
) -> Result<(RunEnd, Option<EntryId>), SessionError> {
    let partial_eid = if fail.convert_partial_stream {
        convert_partial_stream_in_tx(w, ctx.cid, ctx.tid, live, fail.detail.clone())?
    } else {
        None
    };
    let synth_last =
        append_unstarted_abort_results(w, ctx.cid, ctx.tid, live, fail.unstarted_abort_calls)?;
    settle_run_inputs_in_tx(
        w,
        live,
        SubmissionStatus::Unanswered,
        None,
        Some(fail.reason.as_str()),
        ctx.now_ms,
    )?;
    live.generation_message = None;
    live.tools.clear();
    live.nested_tools.clear();

    if fail.set_run_failure {
        live.run_failure = Some(RunFailure {
            task_id: ctx.tid,
            inputs: fail.failed_inputs,
            reason: fail.reason,
            detail: fail.detail.clone(),
            first_entry: ctx.first_entry,
        });
    }

    if fail.apply_after_failed_run {
        apply_after_failed_run_policy(
            w,
            ctx.cid,
            live,
            inbox,
            ctx.settings,
            ctx.active_start,
            ctx.now_ms,
        )?;
    }

    let effective_last = synth_last
        .or(partial_eid)
        .or(fail.last_hint)
        .or(ctx.first_entry);
    let run_end = RunEnd::Unanswered {
        task_id: ctx.tid,
        reason: fail.reason.as_str().to_owned(),
        detail: fail.detail,
        first: ctx.first_entry,
        last: effective_last,
    };
    Ok((run_end, partial_eid))
}

pub fn conclude_active_run_in_tx(
    w: &mut WriteTx<'_>,
    params: ConcludeRunParams<'_>,
) -> Result<Option<ConcludedRun>, SessionError> {
    let cid = params.conversation_id;
    let tid = params.task_id;
    let (mut live, mut inbox) = read_candidate_live_and_inbox(w, cid)?;
    if params.require_matching_task_id && live.run.as_ref().is_none_or(|r| r.task_id != tid) {
        return Ok(None);
    }

    let first_entry = live.run.as_ref().and_then(|r| r.first_entry);
    let failed_inputs = live.run.as_ref().map_or_default(|r| r.inputs.clone());
    let mut ctx = RunConclusionCtx {
        cid,
        tid,
        first_entry,
        settings: params.settings,
        active_start: params.active_start,
        now_ms: params.now_ms,
    };

    let (run_end, partial_eid) = match params.mode {
        ConcludeRunMode::Answered {
            answer,
            summary_reason,
            last,
            cut,
            apply_final_boundary,
            convert_partial_stream,
            partial_error,
            unstarted_abort_calls,
        } => conclude_answered_in_tx(
            w,
            &mut live,
            &mut inbox,
            &mut ctx,
            AnsweredOutcome {
                answer,
                summary_reason,
                last,
                cut,
                apply_final_boundary,
                convert_partial_stream,
                partial_error,
                unstarted_abort_calls,
            },
        )?,
        ConcludeRunMode::Failed {
            reason,
            detail,
            last_hint,
            set_run_failure,
            apply_after_failed_run,
            convert_partial_stream,
            unstarted_abort_calls,
        } => conclude_failed_in_tx(
            w,
            &mut live,
            &mut inbox,
            &mut ctx,
            FailedOutcome {
                reason,
                detail,
                last_hint,
                set_run_failure,
                apply_after_failed_run,
                convert_partial_stream,
                unstarted_abort_calls,
                failed_inputs,
            },
        )?,
    };

    write_doc_diff(w, cid, &live_doc_spec(), &live)?;
    let agent: AgentState = read_candidate_doc_typed(w, cid, DOC_AGENT)?;
    Ok(Some(ConcludedRun {
        conversation_id: cid,
        run_end,
        agent,
        first_entry,
        partial_entry_id: partial_eid,
    }))
}

fn classify_outcome(outcome: &TaskOutcome) -> Option<(RunFailureReason, RunCut, Option<String>)> {
    match outcome {
        TaskOutcome::Faulted { error } => {
            let is_restart_limit = error
                .detail
                .as_ref()
                .and_then(|d| d.get("reason"))
                .and_then(pcode_delta::JsonValue::as_str)
                == Some("restart_limit");
            if is_restart_limit {
                Some((
                    RunFailureReason::RestartLimit,
                    RunCut::RestartLimit,
                    Some(error.message.clone()),
                ))
            } else {
                Some((
                    RunFailureReason::Faulted,
                    RunCut::Faulted,
                    Some(error.message.clone()),
                ))
            }
        }
        TaskOutcome::Orphaned { reason } => Some((
            RunFailureReason::Orphaned,
            RunCut::Orphaned,
            Some(reason.clone()),
        )),
        TaskOutcome::Completed { .. }
        | TaskOutcome::Failed { .. }
        | TaskOutcome::Aborted { .. }
        | _ => None,
    }
}

struct TerminalCleanupContext<'a> {
    settings: &'a HarnessSettings,
    resolve_hooks: Option<&'a ResolveHooksFn>,
    run_end_dispatcher: Option<&'a Arc<dyn RunEndPort>>,
}

fn cleanup_generation_terminal_in_tx(
    tx: &mut WriteTx<'_>,
    task: &TaskRecord,
    reason: RunFailureReason,
    cut: RunCut,
    detail: Option<String>,
    ctx: &TerminalCleanupContext<'_>,
) -> Result<(), SessionError> {
    let cid = task.conversation_id;
    let now_ms = task.ended_at.unwrap_or(0);
    let live: LiveState = read_candidate_doc_typed(tx, cid, DOC_LIVE)?;
    let Some(run) = live.run.as_ref() else {
        return Ok(());
    };
    if run.task_id != task.id {
        return Ok(());
    }
    let mut active_start = tx.latest_active_head(cid)?;
    let mode = match run.stage {
        RunStage::Yielding { answer } => ConcludeRunMode::Answered {
            answer,
            summary_reason: RunAnswerReason::Answer,
            last: answer,
            cut: Some(cut),
            apply_final_boundary: true,
            convert_partial_stream: true,
            partial_error: detail,
            unstarted_abort_calls: &[],
        },
        RunStage::Active => ConcludeRunMode::Failed {
            reason,
            detail,
            last_hint: None,
            set_run_failure: true,
            apply_after_failed_run: true,
            convert_partial_stream: true,
            unstarted_abort_calls: &[],
        },
        RunStage::AfterRun => ConcludeRunMode::Failed {
            reason,
            detail,
            last_hint: None,
            set_run_failure: false,
            apply_after_failed_run: true,
            convert_partial_stream: true,
            unstarted_abort_calls: &[],
        },
    };
    if let Some(concluded) = conclude_active_run_in_tx(
        tx,
        ConcludeRunParams {
            conversation_id: cid,
            task_id: task.id,
            require_matching_task_id: true,
            settings: ctx.settings,
            active_start: &mut active_start,
            now_ms,
            mode,
        },
    )? && let (Some(resolver), Some(dispatcher)) = (ctx.resolve_hooks, ctx.run_end_dispatcher)
    {
        let hooks = resolver(&concluded.agent);
        dispatcher.stage_for_publish(task.id, concluded.conversation_id, hooks, concluded.run_end);
    }
    Ok(())
}

fn cleanup_scheduler_terminal_inner(
    tx: &mut WriteTx<'_>,
    task: &TaskRecord,
    outcome: &TaskOutcome,
    ctx: &TerminalCleanupContext<'_>,
) -> Result<(), SessionError> {
    let Some(builtin_kind) = BuiltinTaskKind::parse(&task.kind) else {
        return Ok(());
    };
    let Some((reason, cut, detail)) = classify_outcome(outcome) else {
        return Ok(());
    };
    let cid = task.conversation_id;

    match builtin_kind {
        BuiltinTaskKind::Generation => {
            cleanup_generation_terminal_in_tx(tx, task, reason, cut, detail, ctx)
        }
        BuiltinTaskKind::Tool => {
            let mut live: LiveState = read_candidate_doc_typed(tx, cid, DOC_LIVE)?;
            let mut changed = false;
            for slot in live.tools.iter_mut().chain(live.nested_tools.iter_mut()) {
                if slot.task_id == Some(task.id) {
                    slot.status = ToolSlotStatus::Done;
                    changed = true;
                }
            }
            if changed {
                write_doc_diff(tx, cid, &live_doc_spec(), &live)?;
            }
            Ok(())
        }
        BuiltinTaskKind::Compaction => {
            let mut live: LiveState = read_candidate_doc_typed(tx, cid, DOC_LIVE)?;
            let removed = live.remove_compaction(task.id);
            let trigger = removed
                .map(|c| c.trigger)
                .or_else(|| {
                    CompactionTaskInput::from_json(&task.input)
                        .ok()
                        .map(|inp| inp.reason)
                })
                .unwrap_or(CompactionReason::Manual);
            live.compaction_failure = Some(CompactionFailure {
                task_id: task.id,
                trigger,
                error: detail.unwrap_or_else(|| reason.as_str().to_owned()),
            });
            write_doc_diff(tx, cid, &live_doc_spec(), &live)
        }
    }
}

pub fn make_scheduler_terminal_cleanup(
    settings: HarnessSettings,
    resolve_hooks: ResolveHooksFn,
    run_end_dispatcher: Arc<dyn RunEndPort>,
) -> TerminalCleanupFn {
    Arc::new(move |tx, task, outcome| {
        cleanup_scheduler_terminal_inner(
            tx,
            task,
            outcome,
            &TerminalCleanupContext {
                settings: &settings,
                resolve_hooks: Some(&resolve_hooks),
                run_end_dispatcher: Some(&run_end_dispatcher),
            },
        )
    })
}

pub fn cleanup_scheduler_terminal(
    tx: &mut WriteTx<'_>,
    task: &TaskRecord,
    outcome: &TaskOutcome,
) -> Result<(), SessionError> {
    let default_settings = HarnessSettings::default();
    cleanup_scheduler_terminal_inner(
        tx,
        task,
        outcome,
        &TerminalCleanupContext {
            settings: &default_settings,
            resolve_hooks: None,
            run_end_dispatcher: None,
        },
    )
}

pub fn is_tool_abandon_exempt(rec: &TaskRecord, by_id: &BTreeMap<TaskId, TaskRecord>) -> bool {
    let Some(owner_id) = rec.owner_task_id else {
        return false;
    };
    let Some(owner) = by_id.get(&owner_id) else {
        return false;
    };
    if BuiltinTaskKind::parse(&owner.kind) != Some(BuiltinTaskKind::Tool) {
        return false;
    }
    let Ok(owner_env) = TaskEnvelopeData::from_record(owner) else {
        return false;
    };
    owner_env
        .state
        .checkpoint()
        .and_then(|cp| ToolCheckpoint::from_json(cp).ok())
        .is_some_and(|cp| cp.is_exempt_from_abandon())
}

#[must_use]
pub fn scheduler_limits_restarts(kind: &str) -> bool {
    BuiltinTaskKind::parse(kind).is_none()
}
