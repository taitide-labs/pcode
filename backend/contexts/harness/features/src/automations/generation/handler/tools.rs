mod controls;
mod turn_limit;

use pcode_durable_engine::{
    CommitOptions, EntryDraft, EntryId, JoinPolicy, NextTaskState, SessionError, TaskId,
    TaskRecord, TaskRuntime,
};
use pcode_harness_domain::{
    DOC_AGENT, DOC_LIVE, ENTRY_ASSISTANT, GenerationCheckpoint, LiveState, ModelMessage,
    ToolCallBlock, ToolSlot, ToolSlotStatus, live_doc_spec,
};
use pcode_harness_public::AgentState;

use crate::shared::doc_ops::{
    merge_active_head, mutate_doc_in_tx, read_candidate_doc_typed, read_candidate_live_and_inbox,
    read_doc_typed, record_model_usage_in_tx, write_doc_diff,
};
use crate::shared::model_types::{ModelResponse, ResolvedAgent, ToolContextOptions};

use super::GenerationTaskHandler;
use super::hooks::{create_hook_child_tasks, has_after_tools_terminate};

use self::controls::{
    PostToolsContext, apply_post_tools_continuation_in_tx, apply_round_controls_in_tx,
    collect_tool_controls, enter_terminate_finish_in_tx, round_requires_sequential,
    spawn_one_tool_task,
};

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
                let asst_eid = w.append_entry(
                    cid,
                    EntryDraft {
                        kind: ENTRY_ASSISTANT.to_owned(),
                        model: Some(vec![ModelMessage::assistant(response.message.clone())]),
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
        let ceiling =
            crate::shared::doc_ops::resolve_agent_ceiling_session(&self.session, cid).await?;
        let resolved = self
            .extensions
            .resolve_agent_with_ceiling(&agent, ceiling.as_ref());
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
                    move |_tx, _cur| Ok(()),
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
        let ceiling =
            crate::shared::doc_ops::resolve_agent_ceiling_session(&self.session, cid).await?;
        let resolved = self
            .extensions
            .resolve_agent_with_ceiling(&agent, ceiling.as_ref());
        let deferred_names: std::collections::BTreeSet<String> =
            resolved.deferred.iter().map(|d| d.name.clone()).collect();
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

        let (mut active_start, last_before) = self.context_cache.head_and_tail(cid).await?;
        let settings = self.settings.clone();
        let now_ms = runtime.now_ms();
        let stage_hook = self.stage_concluded_hook();

        let result = runtime
            .commit_with_read(
                CommitOptions::default(),
                move |tx, _cur| {
                    if let Some(conv) = tx.conversation(cid)? {
                        let starts = crate::shared::doc_ops::parent_and_owner_ids(&conv);
                        if !starts.is_empty() {
                            let _prefetched =
                                crate::shared::doc_ops::prefetch_agent_ceiling_in_read_tx(
                                    tx, &starts,
                                )?;
                        }
                    }
                    tx.latest_active_head(cid)
                },
                move |w, _cur, fresh_head| {
                    active_start = merge_active_head(active_start, fresh_head);
                    let _agent = apply_round_controls_in_tx(
                        w,
                        cid,
                        tid,
                        add_tools,
                        &deferred_names,
                        handoff_text,
                        &mut active_start,
                    )?;
                    let (mut live, mut inbox) = read_candidate_live_and_inbox(w, cid)?;
                    let (next_state, reset_concluded) = if should_terminate {
                        let next =
                            enter_terminate_finish_in_tx(w, &mut live, tid, asst_eid, now_ms)?;
                        write_doc_diff(w, cid, &live_doc_spec(), &live)?;
                        (next, None)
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
                    if let (Some(c), Some((ext, port))) = (&reset_concluded, &stage_hook) {
                        let hooks = ext.resolve_agent(&c.agent).hooks;
                        port.stage_for_publish(tid, c.conversation_id, hooks, c.run_end.clone());
                    }
                    Ok((reset_concluded, Some(next_state)))
                },
            )
            .await;

        self.finish_staged_run_end(tid, result).await
    }
}
