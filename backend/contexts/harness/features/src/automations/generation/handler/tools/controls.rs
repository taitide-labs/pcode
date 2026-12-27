use pcode_contracts_core::{SelectionFilter, ToolExecutionMode};
use pcode_durable_engine::{
    ConversationId, EntryDraft, EntryHead, EntryId, NextTaskState, SessionError, SubmissionStatus,
    TaskCreateOptions, TaskId, TaskOutcome, TaskOwnership, WriteTx,
};
use pcode_extension::ToolControl;
use pcode_harness_domain::{
    BoundaryKind, DOC_AGENT, DOC_LIVE, ENTRY_RESET, GenerationCheckpoint, InboxState, LiveState,
    ModelMessage, RunStage, RunState, TASK_TOOL, ToolCallBlock, ToolCheckpoint, ToolTaskInput,
    ToolTaskResult, agent_doc_spec, allows_tool_name, attenuate_agent_state_with_ceiling,
    live_doc_spec,
};
use pcode_harness_public::{AgentState, HarnessSettings, RunFailureReason};
use std::collections::BTreeSet;

use crate::commands::{BoundaryParams, apply_boundary_in_tx};
use crate::shared::cleanup::{
    ConcludeRunMode, ConcludeRunParams, ConcludedRun, conclude_active_run_in_tx,
    settle_run_inputs_in_tx, start_successor_if_needed,
};
use crate::shared::doc_ops::{
    parent_and_owner_ids, read_candidate_agent_ceiling_in_tx, read_candidate_doc_typed,
    spawn_generation_task, write_doc_diff,
};
use crate::shared::model_types::ResolvedAgent;

use super::super::settle::completed_answer;

pub(super) fn spawn_one_tool_task(
    w: &mut WriteTx<'_>,
    cid: ConversationId,
    parent_tid: TaskId,
    asst_eid: EntryId,
    call_id: &str,
    offered: bool,
) -> Result<TaskId, SessionError> {
    let input = serde_json::to_value(ToolTaskInput {
        assistant: asst_eid,
        call_id: call_id.to_owned(),
        offered,
    })
    .map_err(|err| SessionError::InvalidTaskState {
        detail: err.to_string(),
    })?;
    let cp = ToolCheckpoint::call_initial().to_json()?;
    w.create_task(
        TASK_TOOL,
        5,
        input,
        cp,
        &TaskCreateOptions {
            ownership: TaskOwnership::Task(parent_tid),
            conversation_id: cid,
            background: false,
            abandon_on_restart: false,
        },
    )
}

fn add_to_selection_filter(filter: &mut Option<SelectionFilter>, name: &str) {
    match filter {
        Some(SelectionFilter::Exact(list)) => {
            if !list.iter().any(|item| item == name) {
                list.push(name.to_owned());
            }
        }
        Some(SelectionFilter::Patch { add, remove }) => {
            remove.retain(|item| item != name);
            if !add.iter().any(|item| item == name) {
                add.push(name.to_owned());
            }
        }
        None => {}
    }
}

pub(super) fn apply_round_controls_in_tx(
    w: &mut WriteTx<'_>,
    cid: ConversationId,
    tid: TaskId,
    add_tools: Vec<String>,
    deferred_names: &BTreeSet<String>,
    handoff_text: Option<String>,
    active_start: &mut Option<EntryId>,
) -> Result<AgentState, SessionError> {
    let mut agent: AgentState = read_candidate_doc_typed(w, cid, DOC_AGENT)?;
    if !add_tools.is_empty() {
        let starts = w
            .collect_candidate_conversations()?
            .into_iter()
            .find(|c| c.id == cid)
            .map_or_default(|c| parent_and_owner_ids(&c));
        let ceiling = read_candidate_agent_ceiling_in_tx(w, &starts)?;
        let mut changed = false;
        for name in add_tools {
            if !deferred_names.contains(&name) {
                continue;
            }
            if !allows_tool_name(agent.tools.as_ref(), &name) {
                continue;
            }
            if let Some(ref c) = ceiling
                && !c.unlocks_deferred(&name)
            {
                continue;
            }
            if !agent.added_tools.contains(&name) {
                agent.added_tools.push(name.clone());
                changed = true;
            }
            if matches!(
                agent.model_tools.as_ref(),
                Some(SelectionFilter::Patch { .. })
            ) {
                add_to_selection_filter(&mut agent.model_tools, &name);
                changed = true;
            }
        }
        if let Some(ref c) = ceiling {
            let clamped = attenuate_agent_state_with_ceiling(c, &agent);
            if clamped != agent {
                agent = clamped;
                changed = true;
            }
        }
        if changed {
            write_doc_diff(w, cid, &agent_doc_spec(), &agent)?;
        }
    }
    if let Some(handoff) = handoff_text {
        let reset_eid = w.append_entry(
            cid,
            EntryDraft {
                kind: ENTRY_RESET.to_owned(),
                model: Some(vec![ModelMessage::user_text(handoff)]),
                data: None,
                head: Some(EntryHead::SelfEntry),
                edits: Vec::new(),
                by_task_id: Some(tid),
            },
        )?;
        *active_start = Some(reset_eid);
    }
    Ok(agent)
}

pub(super) fn round_requires_sequential(
    settings_mode: ToolExecutionMode,
    calls: &[ToolCallBlock],
    offered_tools: &[String],
    resolved: &ResolvedAgent,
) -> bool {
    if settings_mode == ToolExecutionMode::Sequential {
        return true;
    }
    calls.iter().any(|call| {
        offered_tools.iter().any(|name| name == &call.name)
            && resolved.tools.get(&call.name).is_some_and(|t| {
                t.descriptor().execution_mode == Some(ToolExecutionMode::Sequential)
            })
    })
}

pub(super) fn enter_terminate_finish_in_tx(
    w: &mut WriteTx<'_>,
    live: &mut LiveState,
    tid: TaskId,
    asst_eid: EntryId,
    now_ms: u64,
) -> Result<NextTaskState, SessionError> {
    let first_entry = live.run.as_ref().and_then(|r| r.first_entry);
    settle_run_inputs_in_tx(
        w,
        live,
        SubmissionStatus::Done,
        Some(asst_eid),
        None,
        now_ms,
    )?;
    live.run = Some(RunState {
        task_id: tid,
        inputs: Vec::new(),
        turns: 0,
        first_entry: first_entry.or(Some(asst_eid)),
        stage: RunStage::AfterRun,
    });
    live.tools.clear();
    live.nested_tools.clear();
    live.generation_message = None;
    let finish_cp = GenerationCheckpoint::Finish { answer: asst_eid }.to_json()?;
    Ok(NextTaskState::Running {
        checkpoint: finish_cp,
    })
}

pub(super) struct PostToolsContext<'a> {
    pub(super) cid: ConversationId,
    pub(super) tid: TaskId,
    pub(super) asst_eid: EntryId,
    pub(super) last_before: Option<EntryId>,
    pub(super) settings: &'a HarnessSettings,
    pub(super) active_start: &'a mut Option<EntryId>,
    pub(super) now_ms: u64,
}

pub(super) fn apply_post_tools_continuation_in_tx(
    w: &mut WriteTx<'_>,
    live: &mut LiveState,
    inbox: &mut InboxState,
    ctx: &mut PostToolsContext<'_>,
) -> Result<(NextTaskState, Option<ConcludedRun>), SessionError> {
    live.tools.clear();
    live.nested_tools.clear();
    let applied = apply_boundary_in_tx(
        w,
        inbox,
        ctx.active_start,
        &BoundaryParams {
            conversation_id: ctx.cid,
            boundary: BoundaryKind::PostTools,
            settings: ctx.settings,
            now_ms: ctx.now_ms,
            by_task_id: Some(ctx.tid),
        },
    )?;
    if applied.placed_reset {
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
                    reason: RunFailureReason::Reset,
                    detail: None,
                    last_hint: ctx.last_before.or(Some(ctx.asst_eid)),
                    set_run_failure: true,
                    apply_after_failed_run: false,
                    convert_partial_stream: false,
                    unstarted_abort_calls: &[],
                },
            },
        )?;
        *live = read_candidate_doc_typed(w, ctx.cid, DOC_LIVE)?;
        start_successor_if_needed(
            w,
            ctx.cid,
            live,
            applied.placed_user_ids,
            applied.first_entry_id,
        )?;
        write_doc_diff(w, ctx.cid, &live_doc_spec(), live)?;
        return Ok((completed_answer(ctx.asst_eid), concluded));
    }

    let next_gen = spawn_generation_task(w, ctx.cid)?;
    if let Some(ref mut run) = live.run {
        run.task_id = next_gen;
        run.inputs.extend(applied.placed_user_ids);
    }
    write_doc_diff(w, ctx.cid, &live_doc_spec(), live)?;
    Ok((completed_answer(ctx.asst_eid), None))
}

pub(super) fn collect_tool_controls(
    outcomes: &[TaskOutcome],
) -> (bool, Option<String>, Vec<String>) {
    let mut all_terminate = !outcomes.is_empty();
    let mut handoff = None;
    let mut add_tools = Vec::new();
    for outcome in outcomes {
        let ctrl = match outcome {
            TaskOutcome::Completed { result } => {
                serde_json::from_value::<ToolTaskResult>(result.clone())
                    .map_or_else(|_| ToolControl::default(), |r| r.control)
            }
            TaskOutcome::Failed {
                result: Some(result),
                ..
            }
            | TaskOutcome::Aborted {
                result: Some(result),
                ..
            } => serde_json::from_value::<ToolTaskResult>(result.clone())
                .map_or_else(|_| ToolControl::default(), |r| r.control),
            TaskOutcome::Failed { result: None, .. }
            | TaskOutcome::Aborted { result: None, .. }
            | TaskOutcome::Orphaned { .. }
            | TaskOutcome::Faulted { .. }
            | _ => ToolControl::default(),
        };
        if !ctrl.terminate {
            all_terminate = false;
        }
        if handoff.is_none() && ctrl.handoff.is_some() {
            handoff = ctrl.handoff;
        }
        add_tools.extend(ctrl.add_tools);
    }
    (all_terminate, handoff, add_tools)
}
