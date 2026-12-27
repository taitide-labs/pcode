use pcode_durable_engine::{
    CommitOptions, ConversationId, EntryId, JoinPolicy, NextTaskState, SessionError, TaskRecord,
    TaskRuntime,
};
use pcode_extension::{HookTaskRequest, YieldHookDecision};
use pcode_harness_domain::{
    AssistantMessage, DOC_AGENT, GenerationCheckpoint, ModelMessage, UserContentBlock,
    live_doc_spec,
};
use pcode_harness_public::{AgentState, RunFailureReason};
use std::collections::BTreeSet;

use crate::shared::doc_ops::{
    append_user_input_entry, parent_and_owner_ids, prefetch_agent_ceiling_in_read_tx,
    read_candidate_live_and_inbox, read_doc_typed, resolve_agent_ceiling_session,
    spawn_generation_task, write_doc_diff,
};
use crate::shared::model_types::ToolContextOptions;

use super::super::GenerationTaskHandler;
use super::super::hooks::create_hook_child_tasks;
use super::super::settle::{completed_answer, inbox_allows_continuation};
use super::controls::apply_round_controls_in_tx;

struct ParkTurnLimitYieldInput<'a> {
    task: &'a TaskRecord,
    asst_eid: EntryId,
    tasks: Vec<HookTaskRequest>,
    add_tools: Vec<String>,
    deferred_names: BTreeSet<String>,
    handoff_text: Option<String>,
    active_start: Option<EntryId>,
}

struct ContinueTurnLimitInput<'a> {
    task: &'a TaskRecord,
    asst_eid: EntryId,
    content: Vec<UserContentBlock>,
    add_tools: Vec<String>,
    deferred_names: BTreeSet<String>,
    handoff_text: Option<String>,
    active_start: Option<EntryId>,
}

fn prefetch_conv_ceiling(
    tx: &pcode_durable_engine::ReadTx<'_>,
    cid: ConversationId,
) -> Result<(), SessionError> {
    if let Some(conv) = tx.conversation(cid)? {
        let starts = parent_and_owner_ids(&conv);
        if !starts.is_empty() {
            let _prefetched = prefetch_agent_ceiling_in_read_tx(tx, &starts)?;
        }
    }
    Ok(())
}

impl GenerationTaskHandler {
    async fn load_assistant_message(
        &self,
        cid: ConversationId,
        asst_eid: EntryId,
    ) -> Result<AssistantMessage, SessionError> {
        if let Some(entry) = self.context_cache.get_entry_cached(cid, asst_eid).await?
            && let Some(messages) = entry.model
        {
            for message in messages {
                if let ModelMessage::Assistant(asst) = message {
                    return Ok(asst);
                }
            }
        }
        Ok(AssistantMessage::default())
    }

    pub(super) async fn handle_turn_limit_yield(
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
        let ceiling = resolve_agent_ceiling_session(&self.session, cid).await?;
        let resolved = self
            .extensions
            .resolve_agent_with_ceiling(&agent, ceiling.as_ref());
        let deferred_names: BTreeSet<String> =
            resolved.deferred.iter().map(|d| d.name.clone()).collect();
        let assistant_msg = self.load_assistant_message(cid, asst_eid).await?;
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

        let (mut active_start, _) = self.context_cache.head_and_tail(cid).await?;
        match yield_decision {
            Some(YieldHookDecision::Tasks { tasks }) => {
                if self
                    .park_turn_limit_yield_tasks(
                        ParkTurnLimitYieldInput {
                            task,
                            asst_eid,
                            tasks,
                            add_tools,
                            deferred_names,
                            handoff_text,
                            active_start,
                        },
                        runtime,
                    )
                    .await?
                {
                    return Ok(());
                }
            }
            Some(YieldHookDecision::Continue { content }) => {
                if Self::continue_from_turn_limit(
                    ContinueTurnLimitInput {
                        task,
                        asst_eid,
                        content,
                        add_tools,
                        deferred_names,
                        handoff_text,
                        active_start,
                    },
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
                        .commit_with_read(
                            CommitOptions::default(),
                            move |tx, _cur| prefetch_conv_ceiling(tx, cid),
                            move |w, _cur, ()| {
                                let _agent = apply_round_controls_in_tx(
                                    w,
                                    cid,
                                    tid,
                                    add_tools,
                                    &deferred_names,
                                    handoff_text,
                                    &mut active_start,
                                )?;
                                Ok(((), None))
                            },
                        )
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

    async fn park_turn_limit_yield_tasks(
        &self,
        input: ParkTurnLimitYieldInput<'_>,
        runtime: &TaskRuntime,
    ) -> Result<bool, SessionError> {
        let ParkTurnLimitYieldInput {
            task,
            asst_eid,
            tasks,
            add_tools,
            deferred_names,
            handoff_text,
            mut active_start,
        } = input;
        let cid = task.conversation_id;
        let tid = task.id;
        let task_reg = self.extensions.task_registry();
        let reporter = self.reporter.clone();
        runtime
            .commit_with_read(
                CommitOptions::default(),
                move |tx, _cur| prefetch_conv_ceiling(tx, cid),
                move |w, _cur, ()| {
                    let _agent = apply_round_controls_in_tx(
                        w,
                        cid,
                        tid,
                        add_tools,
                        &deferred_names,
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
        input: ContinueTurnLimitInput<'_>,
        runtime: &TaskRuntime,
    ) -> Result<bool, SessionError> {
        let ContinueTurnLimitInput {
            task,
            asst_eid,
            content,
            add_tools,
            deferred_names,
            handoff_text,
            mut active_start,
        } = input;
        let cid = task.conversation_id;
        let tid = task.id;
        runtime
            .commit_with_read(
                CommitOptions::default(),
                move |tx, _cur| prefetch_conv_ceiling(tx, cid),
                move |w, _cur, ()| {
                    let _agent = apply_round_controls_in_tx(
                        w,
                        cid,
                        tid,
                        add_tools,
                        &deferred_names,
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
}
