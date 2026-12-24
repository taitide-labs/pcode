use pcode_durable_engine::{
    ConversationId, EntryDraft, EntryId, NextTaskState, SessionError, SubmissionStatus, TaskId,
    TaskOutcome, TaskOutcomeError, WriteTx,
};
use pcode_harness_domain::{
    AssistantMessage, BoundaryKind, ENTRY_ASSISTANT, GenerationCheckpoint, GenerationTaskResult,
    InboxState, ModelMessage, RunStage, RunState, UserContentBlock, has_queued_reset,
    live_doc_spec,
};
use pcode_harness_public::{HarnessSettings, InboxItem, RunFailureReason};
use serde_json::json;

use crate::commands::{BoundaryApplied, BoundaryParams, apply_boundary_in_tx};
use crate::shared::cleanup::{
    ConcludeRunMode, ConcludeRunParams, ConcludedRun, conclude_active_run_in_tx,
    settle_run_inputs_in_tx,
};
use crate::shared::doc_ops::{
    append_user_input_entry, read_candidate_live_and_inbox, record_model_usage_in_tx,
    spawn_generation_task, write_doc_diff,
};
use crate::shared::run_end::RunEndPort;
use std::sync::Arc;

use super::super::super::types::GenerationExtensionPort;

type StageHook = (Arc<dyn GenerationExtensionPort>, Arc<dyn RunEndPort>);

pub(super) fn stage_if_concluded(
    tid: TaskId,
    concluded: Option<&ConcludedRun>,
    stage_hook: Option<&StageHook>,
) {
    if let (Some(c), Some((ext, port))) = (concluded, stage_hook) {
        let hooks = ext.resolve_agent(&c.agent).hooks;
        port.stage_for_publish(tid, c.conversation_id, hooks, c.run_end.clone());
    }
}

pub(in super::super) fn completed_answer(answer_eid: EntryId) -> NextTaskState {
    let result = serde_json::to_value(GenerationTaskResult {
        entry_id: answer_eid,
    })
    .unwrap_or_else(|_| json!({ "entryId": answer_eid.get() }));
    NextTaskState::Terminal {
        outcome: TaskOutcome::Completed { result },
    }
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

pub(in super::super) fn inbox_allows_continuation(inbox: &InboxState) -> bool {
    !has_queued_reset(inbox)
        && !inbox
            .items
            .iter()
            .any(|item| matches!(item, InboxItem::Steer { .. } | InboxItem::FollowUp { .. }))
}

pub(super) fn append_answer_and_usage(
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
    let answer_eid = w.append_entry(
        cid,
        EntryDraft {
            kind: ENTRY_ASSISTANT.to_owned(),
            model: Some(vec![ModelMessage::assistant(message.clone())]),
            data: None,
            head: None,
            edits: Vec::new(),
            by_task_id: Some(tid),
        },
    )?;
    record_model_usage_in_tx(w, cid, &model_key, message.usage)?;
    Ok(answer_eid)
}

pub(super) struct FinishTransition<'a> {
    pub(super) cid: ConversationId,
    pub(super) tid: TaskId,
    pub(super) answer_eid: EntryId,
    pub(super) yield_continue: Option<Vec<UserContentBlock>>,
    pub(super) settings: &'a HarnessSettings,
    pub(super) active_start: &'a mut Option<EntryId>,
    pub(super) now_ms: u64,
}

pub(super) fn enter_finish_or_continue_in_tx(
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

pub(super) struct TurnLimitYieldCtx<'a> {
    pub(super) cid: ConversationId,
    pub(super) tid: TaskId,
    pub(super) answer_eid: EntryId,
    pub(super) turns: u32,
    pub(super) last_before: Option<EntryId>,
    pub(super) settings: &'a HarnessSettings,
    pub(super) active_start: &'a mut Option<EntryId>,
    pub(super) now_ms: u64,
}

pub(super) fn settle_turn_limit_yield_in_tx(
    w: &mut WriteTx<'_>,
    cont_blocks: Option<Vec<UserContentBlock>>,
    ctx: &mut TurnLimitYieldCtx<'_>,
) -> Result<(Option<ConcludedRun>, Option<NextTaskState>), SessionError> {
    let (mut live, inbox) = read_candidate_live_and_inbox(w, ctx.cid)?;
    if let Some(blocks) = cont_blocks
        && inbox_allows_continuation(&inbox)
    {
        live.tools.clear();
        live.nested_tools.clear();
        let _ceid = append_user_input_entry(w, ctx.cid, blocks, None, None, Some(ctx.tid))?;
        let next_gen = spawn_generation_task(w, ctx.cid)?;
        if let Some(ref mut run) = live.run {
            run.task_id = next_gen;
            run.turns = 0;
        }
        write_doc_diff(w, ctx.cid, &live_doc_spec(), &live)?;
        return Ok((None, Some(completed_answer(ctx.answer_eid))));
    }
    let detail = format!("{} turns", ctx.turns);
    let concluded = conclude_active_run_in_tx(
        w,
        ConcludeRunParams {
            conversation_id: ctx.cid,
            task_id: ctx.tid,
            require_matching_task_id: false,
            settings: ctx.settings,
            active_start: ctx.active_start,
            now_ms: ctx.now_ms,
            mode: ConcludeRunMode::Failed {
                reason: RunFailureReason::TurnLimit,
                detail: Some(detail.clone()),
                last_hint: ctx.last_before,
                set_run_failure: true,
                apply_after_failed_run: true,
                convert_partial_stream: false,
                unstarted_abort_calls: &[],
            },
        },
    )?;
    Ok((
        concluded,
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
