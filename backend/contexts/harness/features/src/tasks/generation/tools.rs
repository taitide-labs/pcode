//! `Tools` and `AfterTools` phases of `pcode.generation`: Parallel & Sequential tool execution,
//! `unoffered` marking, `afterTools` hook tasks, and atomic in-transaction round completion.

use pcode_extension::ToolControl;
use pcode_harness_domain::{
    AssistantStopReason, BoundaryKind, DOC_AGENT, DOC_LIVE, ENTRY_ASSISTANT, ENTRY_RESET,
    GenerationCheckpoint, GenerationTaskResult, InboxState, LiveState, ModelMessage, RunFailure,
    TASK_TOOL, ToolCheckpoint, ToolSlot, ToolSlotStatus, ToolTaskInput, ToolTaskResult,
    agent_doc_spec, live_doc_spec,
};
use pcode_harness_public::{AgentState, HarnessSettings, RunFailureReason, ToolExecutionMode};
use pcode_session::{
    CommitOptions, ConversationId, EntryDraft, EntryHead, EntryId, JoinPolicy, NextTaskState,
    SessionError, SubmissionStatus, TaskCreateOptions, TaskId, TaskOutcome, TaskOwnership,
    TaskRecord, TaskRuntime, WriteTx,
};
use serde_json::json;
use std::sync::Arc;

use crate::ModelResponse;
use crate::commands::{BoundaryParams, apply_boundary_in_tx};
use crate::doc_ops::{
    active_range_start_from_visible, load_visible_entries, mutate_doc_in_tx,
    read_candidate_doc_typed, read_candidate_live_and_inbox, read_doc_typed,
    record_model_usage_in_tx, spawn_generation_task, write_doc_diff,
};
use crate::tasks::hook_ctx::ScopedTaskContext;

use super::GenerationTaskHandler;
use super::hooks::{create_hook_child_tasks, has_after_tools_terminate};
use super::settle::{
    apply_after_failed_run_policy, apply_final_boundary, settle_run_inputs_in_tx,
    start_successor_if_needed,
};

fn spawn_one_tool_task(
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
    let cp = ToolCheckpoint::Call.to_json()?;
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

fn apply_round_controls_in_tx(
    w: &mut WriteTx<'_>,
    cid: ConversationId,
    tid: TaskId,
    add_tools: Vec<String>,
    handoff_text: Option<String>,
    active_start: &mut Option<EntryId>,
) -> Result<AgentState, SessionError> {
    let mut agent: AgentState = read_candidate_doc_typed(w, cid, DOC_AGENT)?;
    if !add_tools.is_empty() {
        for name in add_tools {
            if !agent.added_tools.contains(&name) {
                agent.added_tools.push(name.clone());
            }
            if let Some(ref mut allowed) = agent.tools
                && !allowed.contains(&name)
            {
                allowed.push(name.clone());
            }
            if let Some(ref mut model_allowed) = agent.model_tools
                && !model_allowed.contains(&name)
            {
                model_allowed.push(name);
            }
        }
        write_doc_diff(w, cid, &agent_doc_spec(), &agent)?;
    }
    if let Some(handoff) = handoff_text {
        let msg = ModelMessage::User { content: handoff };
        let reset_eid = w.append_entry(
            cid,
            EntryDraft {
                kind: ENTRY_RESET.to_owned(),
                model: Some(vec![msg.to_json()]),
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

struct RoundDecision<'a> {
    cid: ConversationId,
    tid: TaskId,
    asst_eid: EntryId,
    should_terminate: bool,
    max_turns: u32,
    settings: &'a HarnessSettings,
    active_start: &'a mut Option<EntryId>,
    now_ms: u64,
}

fn fail_turn_limit_in_tx(
    w: &mut WriteTx<'_>,
    live: &mut LiveState,
    inbox: &mut InboxState,
    dec: &mut RoundDecision<'_>,
    turns: u32,
) -> Result<(), SessionError> {
    let failed_inputs = live
        .run
        .as_ref()
        .map(|r| r.inputs.clone())
        .unwrap_or_default();
    let first_entry = live.run.as_ref().and_then(|r| r.first_entry);
    settle_run_inputs_in_tx(
        w,
        live,
        SubmissionStatus::Unanswered,
        None,
        Some(RunFailureReason::TurnLimit.as_str()),
        dec.now_ms,
    )?;
    live.run_failure = Some(RunFailure {
        task_id: dec.tid,
        inputs: failed_inputs,
        reason: RunFailureReason::TurnLimit,
        detail: Some(format!("{turns} turns")),
        first_entry,
    });
    apply_after_failed_run_policy(
        w,
        dec.cid,
        live,
        inbox,
        dec.settings,
        dec.active_start,
        dec.now_ms,
    )
}

fn apply_round_decision_in_tx(
    w: &mut WriteTx<'_>,
    live: &mut LiveState,
    inbox: &mut InboxState,
    dec: &mut RoundDecision<'_>,
) -> Result<(), SessionError> {
    live.tools.clear();
    let turns = live.run.as_ref().map_or(0, |r| r.turns);

    if dec.should_terminate {
        settle_run_inputs_in_tx(
            w,
            live,
            SubmissionStatus::Done,
            Some(dec.asst_eid),
            None,
            dec.now_ms,
        )?;
        let applied = apply_final_boundary(
            w,
            dec.cid,
            dec.tid,
            inbox,
            dec.settings,
            dec.active_start,
            dec.now_ms,
        )?;
        return start_successor_if_needed(
            w,
            dec.cid,
            live,
            applied.placed_user_ids,
            applied.first_entry_id,
        );
    }

    if turns >= dec.max_turns {
        return fail_turn_limit_in_tx(w, live, inbox, dec, turns);
    }

    let applied = apply_boundary_in_tx(
        w,
        inbox,
        dec.active_start,
        &BoundaryParams {
            conversation_id: dec.cid,
            boundary: BoundaryKind::PostTools,
            settings: dec.settings,
            now_ms: dec.now_ms,
            by_task_id: Some(dec.tid),
        },
    )?;
    if applied.placed_reset {
        let failed_inputs = live
            .run
            .as_ref()
            .map(|r| r.inputs.clone())
            .unwrap_or_default();
        let first_entry = live.run.as_ref().and_then(|r| r.first_entry);
        settle_run_inputs_in_tx(
            w,
            live,
            SubmissionStatus::Unanswered,
            None,
            Some(RunFailureReason::Reset.as_str()),
            dec.now_ms,
        )?;
        live.run_failure = Some(RunFailure {
            task_id: dec.tid,
            inputs: failed_inputs,
            reason: RunFailureReason::Reset,
            detail: None,
            first_entry,
        });
        return start_successor_if_needed(
            w,
            dec.cid,
            live,
            applied.placed_user_ids,
            applied.first_entry_id,
        );
    }

    let next_gen = spawn_generation_task(w, dec.cid)?;
    if let Some(ref mut run) = live.run {
        run.task_id = next_gen;
        run.inputs.extend(applied.placed_user_ids);
    }
    Ok(())
}

impl GenerationTaskHandler {
    pub(super) async fn start_tool_round(
        &self,
        task: &TaskRecord,
        model: &str,
        response: ModelResponse,
        offered_tools: Vec<String>,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let cid = task.conversation_id;
        let tid = task.id;
        let model_key = model.to_owned();
        let exec_mode = self.settings.tool_execution_mode;

        runtime
            .commit(CommitOptions::default(), move |w, _cur| {
                let msg = ModelMessage::Assistant {
                    stop_reason: AssistantStopReason::ToolUse,
                    content: response.content,
                    tool_calls: response.tool_calls.clone(),
                };
                let asst_eid = w.append_entry(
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
                    &model_key,
                    response.usage.input_tokens,
                    response.usage.output_tokens,
                )?;

                let mut spawned_ids = Vec::new();
                let mut pending_call_ids = Vec::new();
                let mut slots = Vec::with_capacity(response.tool_calls.len());

                for (idx, call) in response.tool_calls.iter().enumerate() {
                    let offered = offered_tools.iter().any(|name| name == &call.name);
                    let spawn_now = exec_mode == ToolExecutionMode::Parallel || idx == 0;
                    let task_id = if spawn_now {
                        let child_id =
                            spawn_one_tool_task(w, cid, tid, asst_eid, &call.id, offered)?;
                        spawned_ids.push(child_id);
                        Some(child_id)
                    } else {
                        pending_call_ids.push(call.id.clone());
                        None
                    };
                    slots.push(ToolSlot {
                        task_id,
                        call_id: call.id.clone(),
                        tool_name: call.name.clone(),
                        status: ToolSlotStatus::Pending,
                        unoffered: !offered,
                        output: String::new(),
                        result_entry_id: None,
                        dropped_bytes: 0,
                        dropped_lines: 0,
                        duration_ms: None,
                        diagnostics: Vec::new(),
                    });
                }

                mutate_doc_in_tx::<LiveState, _, _>(w, cid, &live_doc_spec(), |live| {
                    live.generation_message = None;
                    if let Some(ref mut run) = live.run {
                        run.turns = run.turns.saturating_add(1);
                    }
                    live.tools = slots;
                    Ok(())
                })?;

                let cp = GenerationCheckpoint::Tools {
                    assistant: asst_eid,
                    tools: spawned_ids.clone(),
                    pending: pending_call_ids,
                    offered_tools,
                }
                .to_json()?;
                Ok(Some(NextTaskState::Waiting {
                    checkpoint: cp,
                    on: spawned_ids,
                    policy: JoinPolicy::AllSettled,
                }))
            })
            .await
    }

    async fn advance_sequential_tool(
        task: &TaskRecord,
        asst_eid: EntryId,
        mut tool_ids: Vec<TaskId>,
        mut pending: Vec<String>,
        offered_tools: Vec<String>,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let cid = task.conversation_id;
        let tid = task.id;
        let next_call_id = pending.remove(0);
        runtime
            .commit(CommitOptions::default(), move |w, _cur| {
                let live: LiveState = read_candidate_doc_typed(w, cid, DOC_LIVE)?;
                let offered = !live
                    .tools
                    .iter()
                    .find(|s| s.call_id == next_call_id)
                    .is_some_and(|s| s.unoffered);
                let child_id = spawn_one_tool_task(w, cid, tid, asst_eid, &next_call_id, offered)?;
                mutate_doc_in_tx::<LiveState, _, _>(w, cid, &live_doc_spec(), |live_state| {
                    if let Some(slot) = live_state
                        .tools
                        .iter_mut()
                        .find(|s| s.call_id == next_call_id)
                    {
                        slot.task_id = Some(child_id);
                    }
                    Ok(())
                })?;
                tool_ids.push(child_id);
                let cp = GenerationCheckpoint::Tools {
                    assistant: asst_eid,
                    tools: tool_ids,
                    pending,
                    offered_tools,
                }
                .to_json()?;
                Ok(Some(NextTaskState::Waiting {
                    checkpoint: cp,
                    on: vec![child_id],
                    policy: JoinPolicy::AllSettled,
                }))
            })
            .await
    }

    pub(super) async fn run_tools_phase(
        &self,
        task: &TaskRecord,
        asst_eid: EntryId,
        tool_ids: Vec<TaskId>,
        pending: Vec<String>,
        offered_tools: Vec<String>,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let cid = task.conversation_id;
        let tid = task.id;
        if !pending.is_empty() {
            return Self::advance_sequential_tool(
                task,
                asst_eid,
                tool_ids,
                pending,
                offered_tools,
                runtime,
            )
            .await;
        }

        let agent: AgentState = read_doc_typed(&self.session, cid, DOC_AGENT).await?;
        let resolved = self.extensions.resolve_agent(&agent);
        let live: LiveState = read_doc_typed(&self.session, cid, DOC_LIVE).await?;
        let result_entries: Vec<EntryId> = live
            .tools
            .iter()
            .filter_map(|s| s.result_entry_id)
            .collect();
        let hook_ctx = ScopedTaskContext::new(
            Arc::clone(&self.session),
            self.settings.clone(),
            runtime,
            String::new(),
            None,
            None,
        );
        let mut hook_terminate = false;
        let mut hook_tasks = Vec::new();
        for hook in &resolved.hooks {
            if let Ok(dec) = hook.after_tools(asst_eid, &result_entries, &hook_ctx).await {
                if dec.terminate {
                    hook_terminate = true;
                }
                hook_tasks.extend(dec.tasks);
            }
        }

        if !hook_tasks.is_empty() {
            let task_reg = self.extensions.task_registry().clone();
            let tools_for_cp = tool_ids.clone();
            runtime
                .commit(CommitOptions::default(), move |w, _cur| {
                    let ids = create_hook_child_tasks(w, cid, tid, &hook_tasks, &task_reg)?;
                    if ids.is_empty() {
                        return Ok(None);
                    }
                    let cp = GenerationCheckpoint::AfterTools {
                        assistant: asst_eid,
                        tools: tools_for_cp,
                        tasks: ids.clone(),
                        hook_terminate,
                    }
                    .to_json()?;
                    Ok(Some(NextTaskState::Waiting {
                        checkpoint: cp,
                        on: ids,
                        policy: JoinPolicy::AllSettled,
                    }))
                })
                .await?;
            if let Some(rec) = runtime.get_task(tid).await?
                && rec.status == pcode_session::TaskStatus::Waiting
            {
                return Ok(());
            }
        }

        self.complete_tools_round(task, asst_eid, &tool_ids, hook_terminate, runtime)
            .await
    }

    pub(super) async fn run_after_tools_phase(
        &self,
        task: &TaskRecord,
        asst_eid: EntryId,
        tool_ids: Vec<TaskId>,
        after_ids: Vec<TaskId>,
        prev_term: bool,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let after_outcomes = runtime.outcomes(&after_ids).await?;
        let hook_terminate = prev_term || has_after_tools_terminate(&after_outcomes);
        self.complete_tools_round(task, asst_eid, &tool_ids, hook_terminate, runtime)
            .await
    }

    async fn complete_tools_round(
        &self,
        task: &TaskRecord,
        asst_eid: EntryId,
        tool_ids: &[TaskId],
        hook_terminate: bool,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let cid = task.conversation_id;
        let tid = task.id;
        let outcomes = runtime.outcomes(tool_ids).await?;
        let (all_terminate, handoff_text, add_tools) = collect_tool_controls(&outcomes);
        let visible = load_visible_entries(&self.session, cid, None).await?;
        let mut active_start = active_range_start_from_visible(&visible);
        let settings = self.settings.clone();
        let should_terminate = all_terminate || hook_terminate;
        let now_ms = runtime.now_ms();

        runtime
            .commit(CommitOptions::default(), move |w, _cur| {
                let agent = apply_round_controls_in_tx(
                    w,
                    cid,
                    tid,
                    add_tools,
                    handoff_text,
                    &mut active_start,
                )?;
                let max_turns = agent.max_turns.unwrap_or(settings.default_max_turns);
                let (mut live, mut inbox) = read_candidate_live_and_inbox(w, cid)?;
                apply_round_decision_in_tx(
                    w,
                    &mut live,
                    &mut inbox,
                    &mut RoundDecision {
                        cid,
                        tid,
                        asst_eid,
                        should_terminate,
                        max_turns,
                        settings: &settings,
                        active_start: &mut active_start,
                        now_ms,
                    },
                )?;
                write_doc_diff(w, cid, &live_doc_spec(), &live)?;
                let result = serde_json::to_value(GenerationTaskResult { entry_id: asst_eid })
                    .unwrap_or_else(|_| json!({ "entryId": asst_eid.get() }));
                Ok(Some(NextTaskState::Terminal {
                    outcome: TaskOutcome::Completed { result },
                }))
            })
            .await
    }
}

fn collect_tool_controls(outcomes: &[TaskOutcome]) -> (bool, Option<String>, Vec<String>) {
    let mut all_terminate = !outcomes.is_empty();
    let mut handoff = None;
    let mut add_tools = Vec::new();

    for outcome in outcomes {
        let control = match outcome {
            TaskOutcome::Completed { result } => {
                serde_json::from_value::<ToolTaskResult>(result.clone())
                    .map(|r| r.control)
                    .unwrap_or_default()
            }
            TaskOutcome::Failed { .. }
            | TaskOutcome::Aborted { .. }
            | TaskOutcome::Orphaned { .. }
            | TaskOutcome::Faulted { .. } => {
                all_terminate = false;
                ToolControl::default()
            }
        };
        if !control.terminate {
            all_terminate = false;
        }
        if control.handoff.is_some() {
            handoff = control.handoff;
        }
        add_tools.extend(control.add_tools);
    }
    (all_terminate, handoff, add_tools)
}
