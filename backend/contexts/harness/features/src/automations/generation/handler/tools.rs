use pcode_contracts_core::{SelectionFilter, ToolExecutionMode};
use pcode_durable_engine::{
    CommitOptions, ConversationId, EntryDraft, EntryHead, EntryId, JoinPolicy, NextTaskState,
    SessionError, SubmissionStatus, TaskCreateOptions, TaskId, TaskOutcome, TaskOwnership,
    TaskRecord, TaskRuntime, WriteTx,
};
use pcode_extension::{RunEnd, ToolControl, YieldHookDecision};
use pcode_harness_domain::{
    AssistantMessage, BoundaryKind, DOC_AGENT, DOC_LIVE, ENTRY_ASSISTANT, ENTRY_RESET,
    GenerationCheckpoint, InboxState, LiveState, ModelMessage, RunFailure, RunStage, RunState,
    TASK_TOOL, ToolCallBlock, ToolCheckpoint, ToolSlot, ToolSlotStatus, ToolTaskInput,
    ToolTaskResult, agent_doc_spec, live_doc_spec,
};
use pcode_harness_public::{AgentState, HarnessSettings, RunFailureReason};

use crate::commands::{BoundaryParams, apply_boundary_in_tx};
use crate::shared::doc_ops::{
    active_range_start_from_visible, append_user_input_entry, encode_model_message,
    load_visible_entries, merge_active_head, mutate_doc_in_tx, read_candidate_doc_typed,
    read_candidate_live_and_inbox, read_doc_typed, record_model_usage_in_tx, spawn_generation_task,
    write_doc_diff,
};
use crate::shared::model_types::{ModelResponse, ResolvedAgent, ToolContextOptions};

use super::GenerationTaskHandler;
use super::hooks::{create_hook_child_tasks, has_after_tools_terminate};
use super::settle::{
    completed_answer, inbox_allows_continuation, notify_run_end, settle_run_inputs_in_tx,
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
            add_to_selection_filter(&mut agent.tools, &name);
            add_to_selection_filter(&mut agent.model_tools, &name);
        }
        write_doc_diff(w, cid, &agent_doc_spec(), &agent)?;
    }
    if let Some(handoff) = handoff_text {
        let encoded = encode_model_message(&ModelMessage::user_text(handoff))?;
        let reset_eid = w.append_entry(
            cid,
            EntryDraft {
                kind: ENTRY_RESET.to_owned(),
                model: Some(vec![encoded]),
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

fn round_requires_sequential(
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

fn enter_terminate_finish_in_tx(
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

struct PostToolsContext<'a> {
    cid: ConversationId,
    tid: TaskId,
    asst_eid: EntryId,
    last_before: Option<EntryId>,
    settings: &'a HarnessSettings,
    active_start: &'a mut Option<EntryId>,
    now_ms: u64,
}

fn apply_post_tools_continuation_in_tx(
    w: &mut WriteTx<'_>,
    live: &mut LiveState,
    inbox: &mut InboxState,
    ctx: &mut PostToolsContext<'_>,
) -> Result<(NextTaskState, Option<RunEnd>), SessionError> {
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
        let failed_inputs = live.run.as_ref().map_or_default(|r| r.inputs.clone());
        let first_entry = live.run.as_ref().and_then(|r| r.first_entry);
        settle_run_inputs_in_tx(
            w,
            live,
            SubmissionStatus::Unanswered,
            None,
            Some(RunFailureReason::Reset.as_str()),
            ctx.now_ms,
        )?;
        live.run_failure = Some(RunFailure {
            task_id: ctx.tid,
            inputs: failed_inputs,
            reason: RunFailureReason::Reset,
            detail: None,
            first_entry,
        });
        start_successor_if_needed(
            w,
            ctx.cid,
            live,
            applied.placed_user_ids,
            applied.first_entry_id,
        )?;
        let run_end = RunEnd::Unanswered {
            task_id: ctx.tid,
            reason: RunFailureReason::Reset.as_str().to_owned(),
            detail: None,
            first: first_entry,
            last: ctx.last_before.or(Some(ctx.asst_eid)),
        };
        return Ok((completed_answer(ctx.asst_eid), Some(run_end)));
    }

    let next_gen = spawn_generation_task(w, ctx.cid)?;
    if let Some(ref mut run) = live.run {
        run.task_id = next_gen;
        run.inputs.extend(applied.placed_user_ids);
    }
    Ok((completed_answer(ctx.asst_eid), None))
}

impl GenerationTaskHandler {
    pub(super) async fn start_tool_round(
        &self,
        task: &TaskRecord,
        resolved: &ResolvedAgent,
        model: &str,
        response: ModelResponse,
        offered_tools: Vec<String>,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let cid = task.conversation_id;
        let tid = task.id;
        let model_key =
            if !response.message.provider.is_empty() && !response.message.model.is_empty() {
                format!("{}/{}", response.message.provider, response.message.model)
            } else {
                model.to_owned()
            };
        let tool_calls: Vec<ToolCallBlock> = response.message.tool_calls().cloned().collect();
        let sequential = round_requires_sequential(
            self.settings.tool_execution_mode,
            &tool_calls,
            &offered_tools,
            resolved,
        );

        runtime
            .commit(CommitOptions::default(), move |w, _cur| {
                let encoded =
                    encode_model_message(&ModelMessage::assistant(response.message.clone()))?;
                let asst_eid = w.append_entry(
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
                record_model_usage_in_tx(w, cid, &model_key, response.message.usage)?;

                let mut spawned_ids = Vec::new();
                let mut pending_call_ids = Vec::new();
                let mut slots = Vec::with_capacity(tool_calls.len());

                for (idx, call) in tool_calls.iter().enumerate() {
                    let offered = offered_tools.iter().any(|name| name == &call.name);
                    let spawn_now = !sequential || idx == 0;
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
                        details: None,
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
                        if run.first_entry.is_none() {
                            run.first_entry = Some(asst_eid);
                        }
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
        let hook_ctx = self
            .extensions
            .tool_context(runtime, ToolContextOptions::default());
        let mut hook_terminate = false;
        let mut hook_tasks = Vec::new();
        for hook in &resolved.hooks {
            match hook
                .after_tools(asst_eid, &result_entries, &*hook_ctx)
                .await
            {
                Ok(dec) => {
                    if dec.terminate {
                        hook_terminate = true;
                    }
                    hook_tasks.extend(dec.tasks);
                }
                Err(err) => self.reporter.emit_extension_error(
                    Some(cid),
                    Some(tid),
                    None,
                    format!("after_tools hook failed: {err}"),
                ),
            }
        }

        if !hook_tasks.is_empty() {
            let task_reg = self.extensions.task_registry();
            let reporter = self.reporter.clone();
            let tools_for_cp = tool_ids.clone();
            let parked = runtime
                .commit_with_read(
                    CommitOptions::default(),
                    async move |_tx, _cur| Ok(()),
                    move |w, _cur, ()| {
                        let ids = create_hook_child_tasks(
                            w,
                            cid,
                            tid,
                            &hook_tasks,
                            &task_reg,
                            &reporter,
                        )?;
                        if ids.is_empty() {
                            return Ok((false, None));
                        }
                        let cp = GenerationCheckpoint::AfterTools {
                            assistant: asst_eid,
                            tools: tools_for_cp,
                            tasks: ids.clone(),
                            hook_terminate,
                        }
                        .to_json()?;
                        Ok((
                            true,
                            Some(NextTaskState::Waiting {
                                checkpoint: cp,
                                on: ids,
                                policy: JoinPolicy::AllSettled,
                            }),
                        ))
                    },
                )
                .await?;
            if parked {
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

    async fn load_assistant_message(
        &self,
        asst_eid: EntryId,
    ) -> Result<AssistantMessage, SessionError> {
        if let Some(entry) = self.session.get_entry(asst_eid).await?
            && let Some(messages) = entry.model
        {
            for raw in &messages {
                if let Ok(ModelMessage::Assistant(asst)) = ModelMessage::from_json(raw) {
                    return Ok(asst);
                }
            }
        }
        Ok(AssistantMessage::default())
    }

    async fn handle_turn_limit_yield(
        &self,
        task: &TaskRecord,
        asst_eid: EntryId,
        turns: u32,
        add_tools: Vec<String>,
        handoff_text: Option<String>,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let cid = task.conversation_id;
        let tid = task.id;
        let agent: AgentState = read_doc_typed(&self.session, cid, DOC_AGENT).await?;
        let resolved = self.extensions.resolve_agent(&agent);
        let assistant_msg = self.load_assistant_message(asst_eid).await?;
        let hook_ctx = self
            .extensions
            .tool_context(runtime, ToolContextOptions::default());

        let mut yield_decision: Option<YieldHookDecision> = None;
        for hook in &resolved.hooks {
            match hook.on_yield(&assistant_msg, &*hook_ctx).await {
                Ok(Some(dec)) => {
                    yield_decision = Some(dec);
                    break;
                }
                Ok(None) => {}
                Err(err) => self.reporter.emit_extension_error(
                    Some(cid),
                    Some(tid),
                    None,
                    format!("on_yield hook failed on turn limit: {err}"),
                ),
            }
        }

        let visible = load_visible_entries(&self.session, cid, None).await?;
        let mut active_start = active_range_start_from_visible(&visible);
        match yield_decision {
            Some(YieldHookDecision::Tasks { tasks }) => {
                if self
                    .park_turn_limit_yield_tasks(
                        task,
                        asst_eid,
                        tasks,
                        add_tools,
                        handoff_text,
                        active_start,
                        runtime,
                    )
                    .await?
                {
                    return Ok(());
                }
            }
            Some(YieldHookDecision::Continue { content }) => {
                if Self::continue_from_turn_limit(
                    task,
                    asst_eid,
                    content,
                    add_tools,
                    handoff_text,
                    active_start,
                    runtime,
                )
                .await?
                {
                    return Ok(());
                }
            }
            None | Some(_) => {
                if !add_tools.is_empty() || handoff_text.is_some() {
                    runtime
                        .commit(CommitOptions::default(), move |w, _cur| {
                            let _agent = apply_round_controls_in_tx(
                                w,
                                cid,
                                tid,
                                add_tools,
                                handoff_text,
                                &mut active_start,
                            )?;
                            Ok(None)
                        })
                        .await?;
                }
            }
        }

        self.fail_run(
            task,
            runtime,
            RunFailureReason::TurnLimit,
            Some(format!("{turns} turns")),
        )
        .await
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "internal turn-limit helper forwarding phase parameters"
    )]
    async fn park_turn_limit_yield_tasks(
        &self,
        task: &TaskRecord,
        asst_eid: EntryId,
        tasks: Vec<pcode_extension::HookTaskRequest>,
        add_tools: Vec<String>,
        handoff_text: Option<String>,
        mut active_start: Option<EntryId>,
        runtime: &TaskRuntime,
    ) -> Result<bool, SessionError> {
        let cid = task.conversation_id;
        let tid = task.id;
        let task_reg = self.extensions.task_registry();
        let reporter = self.reporter.clone();
        runtime
            .commit_with_read(
                CommitOptions::default(),
                async move |_tx, _cur| Ok(()),
                move |w, _cur, ()| {
                    let _agent = apply_round_controls_in_tx(
                        w,
                        cid,
                        tid,
                        add_tools,
                        handoff_text,
                        &mut active_start,
                    )?;
                    let spawned =
                        create_hook_child_tasks(w, cid, tid, &tasks, &task_reg, &reporter)?;
                    if spawned.is_empty() {
                        return Ok((false, None));
                    }
                    let cp = GenerationCheckpoint::Yield {
                        answer: asst_eid,
                        tasks: spawned.clone(),
                    }
                    .to_json()?;
                    Ok((
                        true,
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

    async fn continue_from_turn_limit(
        task: &TaskRecord,
        asst_eid: EntryId,
        content: Vec<pcode_harness_domain::UserContentBlock>,
        add_tools: Vec<String>,
        handoff_text: Option<String>,
        mut active_start: Option<EntryId>,
        runtime: &TaskRuntime,
    ) -> Result<bool, SessionError> {
        let cid = task.conversation_id;
        let tid = task.id;
        runtime
            .commit_with_read(
                CommitOptions::default(),
                async move |_tx, _cur| Ok(()),
                move |w, _cur, ()| {
                    let _agent = apply_round_controls_in_tx(
                        w,
                        cid,
                        tid,
                        add_tools,
                        handoff_text,
                        &mut active_start,
                    )?;
                    let (mut live, inbox) = read_candidate_live_and_inbox(w, cid)?;
                    if !inbox_allows_continuation(&inbox) {
                        return Ok((false, None));
                    }
                    live.tools.clear();
                    live.nested_tools.clear();
                    let _ceid = append_user_input_entry(w, cid, content, None, None, Some(tid))?;
                    let next_gen = spawn_generation_task(w, cid)?;
                    if let Some(ref mut run) = live.run {
                        run.task_id = next_gen;
                        run.turns = 0;
                    }
                    write_doc_diff(w, cid, &live_doc_spec(), &live)?;
                    Ok((true, Some(completed_answer(asst_eid))))
                },
            )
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
        let should_terminate = all_terminate || hook_terminate;

        let agent: AgentState = read_doc_typed(&self.session, cid, DOC_AGENT).await?;
        let max_turns = agent
            .max_turns
            .unwrap_or(self.settings.default_max_turns)
            .get();
        let live_now: LiveState = read_doc_typed(&self.session, cid, DOC_LIVE).await?;
        let turns = live_now.run.as_ref().map_or(0, |r| r.turns);

        if !should_terminate && turns >= max_turns {
            return self
                .handle_turn_limit_yield(task, asst_eid, turns, add_tools, handoff_text, runtime)
                .await;
        }

        let visible = load_visible_entries(&self.session, cid, None).await?;
        let last_before = visible.last().map(|e| e.id);
        let mut active_start = active_range_start_from_visible(&visible);
        let settings = self.settings.clone();
        let now_ms = runtime.now_ms();

        let reset_end = runtime
            .commit_with_read(
                CommitOptions::default(),
                async move |tx, _cur| tx.latest_active_head(cid).await,
                move |w, _cur, fresh_head| {
                    active_start = merge_active_head(active_start, fresh_head);
                    let _agent = apply_round_controls_in_tx(
                        w,
                        cid,
                        tid,
                        add_tools,
                        handoff_text,
                        &mut active_start,
                    )?;
                    let (mut live, mut inbox) = read_candidate_live_and_inbox(w, cid)?;
                    let (next_state, reset_end) = if should_terminate {
                        (
                            enter_terminate_finish_in_tx(w, &mut live, tid, asst_eid, now_ms)?,
                            None,
                        )
                    } else {
                        apply_post_tools_continuation_in_tx(
                            w,
                            &mut live,
                            &mut inbox,
                            &mut PostToolsContext {
                                cid,
                                tid,
                                asst_eid,
                                last_before,
                                settings: &settings,
                                active_start: &mut active_start,
                                now_ms,
                            },
                        )?
                    };
                    write_doc_diff(w, cid, &live_doc_spec(), &live)?;
                    Ok((reset_end, Some(next_state)))
                },
            )
            .await?;

        if let Some(run_end) = reset_end {
            let fresh_agent: AgentState = read_doc_typed(&self.session, cid, DOC_AGENT).await?;
            let resolved = self.extensions.resolve_agent(&fresh_agent);
            let run_end_ctx = self.extensions.run_end_context(cid);
            notify_run_end(&resolved, &run_end, &*run_end_ctx, &self.reporter).await;
        }
        Ok(())
    }
}

fn collect_tool_controls(outcomes: &[TaskOutcome]) -> (bool, Option<String>, Vec<String>) {
    let mut all_terminate = !outcomes.is_empty();
    let mut handoff = None;
    let mut add_tools = Vec::new();

    for outcome in outcomes {
        let control = if let TaskOutcome::Completed { result } = outcome {
            serde_json::from_value::<ToolTaskResult>(result.clone()).map_or_default(|r| r.control)
        } else {
            all_terminate = false;
            ToolControl::default()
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
