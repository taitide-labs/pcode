//! Built-in `pi.generation` v3 task handler (`spec.md §8.3, §8.5`, `suspendable/spec.md §6`).

mod hooks;

use pcode_delta::JsonValue;
use pcode_extension::{
    HookTaskRequest, PromptInput, ToolControl, ToolDescriptor, YieldHookDecision,
};
use pcode_harness_domain::{
    BoundaryKind, DOC_AGENT, DOC_INBOX, DOC_LIVE, DOC_USAGE, ENTRY_ASSISTANT, ENTRY_RESET,
    ENTRY_SYSTEM, InboxState, LiveState, PromptDiff, RunFailure, RunState, TASK_GENERATION,
    TASK_TOOL, ToolSlot, ToolSlotStatus, UsageState, agent_doc_spec, compute_system_prompt_diff,
    inbox_doc_spec, live_doc_spec,
};
use pcode_harness_public::{AfterFailedRunPolicy, AgentState, HarnessSettings, InboxItem};
use pcode_session::{
    BoxFuture, CommitOptions, ConversationId, EntryDraft, EntryHead, EntryId, EntryRecord,
    JoinPolicy, NextTaskState, Session, SessionError, SubmissionId, SubmissionRecord,
    SubmissionStatus, TaskCreateOptions, TaskHandler, TaskId, TaskOutcome, TaskOutcomeError,
    TaskOwnership, TaskRecord, TaskRuntime, WakeReason, WriteTx, derive_context,
};
use serde_json::json;
use std::collections::BTreeMap;
use std::sync::Arc;

use crate::commands::{BoundaryParams, apply_boundary_in_tx};
use crate::doc_ops::{
    active_range_start_from_visible, append_user_input_entry, load_visible_entries, read_doc_typed,
    record_model_usage, replace_doc_typed, settle_submission, spawn_generation_task,
};
use crate::{ExtensionRegistry, ModelProvider, ModelRequest, ModelResponse, ModelStopReason};

use self::hooks::{
    collect_after_run_tasks, create_hook_child_tasks, extract_task_ids, find_yield_continuation,
    has_after_tools_terminate,
};
use super::hook_ctx::ScopedTaskContext;

/// Built-in `pi.generation` v3 task handler (`spec.md §8.3, §8.5`).
pub struct GenerationTaskHandler {
    session: Arc<Session>,
    provider: Arc<dyn ModelProvider>,
    extensions: ExtensionRegistry,
    settings: HarnessSettings,
}

impl std::fmt::Debug for GenerationTaskHandler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GenerationTaskHandler")
            .field("settings", &self.settings)
            .finish_non_exhaustive()
    }
}

impl GenerationTaskHandler {
    /// Creates a `pi.generation` handler wired to `session`, `provider`, `extensions`, and `settings`.
    #[must_use]
    pub fn new(
        session: Arc<Session>,
        provider: Arc<dyn ModelProvider>,
        extensions: ExtensionRegistry,
        settings: HarnessSettings,
    ) -> Self {
        Self {
            session,
            provider,
            extensions,
            settings,
        }
    }

    async fn run_prepare(
        &self,
        task: &TaskRecord,
        checkpoint: &JsonValue,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let cid = task.conversation_id;
        let agent: AgentState = read_doc_typed(&self.session, cid, DOC_AGENT).await?;
        let resolved = self.extensions.resolve_agent(&agent);
        let visible = load_visible_entries(&self.session, cid, None).await?;
        let (prev_sections, prev_tools) = replay_active_system_state(&visible);

        let mut next_sections = BTreeMap::new();
        if let Some(ref instr) = agent.instructions {
            next_sections.insert("instructions".to_owned(), instr.clone());
        }
        let prompt_input = PromptInput {
            conversation_id: cid,
            offered_tools: resolved.tools.keys().cloned().collect(),
            shown_sections: prev_sections.clone(),
            latest_entry_id: visible.last().map(|e| e.id),
        };
        for section in &resolved.sections {
            if let Some(rendered) = section.render(&prompt_input).await {
                let text = if section.tagged() {
                    let k = section.key();
                    format!("<{k}>\n{rendered}\n</{k}>")
                } else {
                    rendered
                };
                next_sections.insert(section.key().to_owned(), text);
            }
        }

        let mut next_tools = BTreeMap::new();
        for (name, tool) in &resolved.tools {
            if let Ok(val) = serde_json::to_value(tool.descriptor()) {
                next_tools.insert(name.clone(), val);
            }
        }

        let diff =
            compute_system_prompt_diff(&prev_sections, &next_sections, &prev_tools, &next_tools);
        let model = agent
            .model
            .unwrap_or_else(|| self.settings.default_model.clone());
        let attempt = checkpoint
            .get("attempt")
            .and_then(JsonValue::as_u64)
            .unwrap_or(0);
        let tid = task.id;

        runtime
            .commit(CommitOptions::default(), move |w, _cur| {
                if !diff.is_empty() {
                    let rendered = render_system_diff_text(&diff);
                    let data_val = serde_json::to_value(&diff).ok();
                    let _eid = w.append_entry(
                        cid,
                        EntryDraft {
                            kind: ENTRY_SYSTEM.to_owned(),
                            model: Some(vec![json!({
                                "role": "system",
                                "content": rendered,
                                "sections": diff.set_sections,
                            })]),
                            data: data_val,
                            head: None,
                            edits: Vec::new(),
                            by_task_id: Some(tid),
                        },
                    )?;
                }
                Ok(Some(NextTaskState::Running {
                    checkpoint: json!({
                        "phase": "request",
                        "model": model,
                        "attempt": attempt,
                    }),
                }))
            })
            .await
    }

    async fn run_request(
        &self,
        task: &TaskRecord,
        checkpoint: &JsonValue,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let cid = task.conversation_id;
        let agent: AgentState = read_doc_typed(&self.session, cid, DOC_AGENT).await?;
        let resolved = self.extensions.resolve_agent(&agent);
        let visible = load_visible_entries(&self.session, cid, None).await?;
        let derived = derive_context(&visible);

        if !context_has_pending_prompt(&derived.messages) {
            return self.fail_run(cid, runtime, "nothing_to_answer", None).await;
        }

        let model = checkpoint
            .get("model")
            .and_then(JsonValue::as_str)
            .map(str::to_owned)
            .or(agent.model)
            .unwrap_or_else(|| self.settings.default_model.clone());
        let tool_descriptors: Vec<ToolDescriptor> =
            resolved.tools.values().map(|t| t.descriptor()).collect();

        let request = ModelRequest {
            model: model.clone(),
            messages: derived.messages,
            tools: tool_descriptors,
        };
        let response = match self.provider.complete(&request).await {
            Ok(resp) => resp,
            Err(err) => {
                return self
                    .fail_run(cid, runtime, "model_error", Some(err.to_string()))
                    .await;
            }
        };

        match response.stop_reason {
            ModelStopReason::ToolUse if !response.tool_calls.is_empty() => {
                self.start_tool_round(task, &model, response, runtime).await
            }
            ModelStopReason::Stop | ModelStopReason::Length | ModelStopReason::ToolUse => {
                self.settle_text_answer(task, &resolved, &model, response, runtime)
                    .await
            }
        }
    }

    async fn start_tool_round(
        &self,
        task: &TaskRecord,
        model: &str,
        response: ModelResponse,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let cid = task.conversation_id;
        let tid = task.id;
        let mut live: LiveState = read_doc_typed(&self.session, cid, DOC_LIVE).await?;
        let mut usage: UsageState = read_doc_typed(&self.session, cid, DOC_USAGE).await?;
        let model_key = model.to_owned();

        runtime
            .commit(CommitOptions::default(), move |w, _cur| {
                let calls_json: Vec<JsonValue> = response
                    .tool_calls
                    .iter()
                    .map(|c| json!({ "id": c.id, "name": c.name, "arguments": c.arguments }))
                    .collect();
                let asst_eid = w.append_entry(
                    cid,
                    EntryDraft {
                        kind: ENTRY_ASSISTANT.to_owned(),
                        model: Some(vec![json!({
                            "role": "assistant",
                            "stopReason": "toolUse",
                            "content": response.content,
                            "toolCalls": calls_json,
                        })]),
                        data: None,
                        head: None,
                        edits: Vec::new(),
                        by_task_id: Some(tid),
                    },
                )?;
                record_model_usage(
                    w,
                    cid,
                    &mut usage,
                    &model_key,
                    response.usage.input_tokens,
                    response.usage.output_tokens,
                )?;

                let mut child_ids = Vec::with_capacity(response.tool_calls.len());
                let mut slots = Vec::with_capacity(response.tool_calls.len());
                for call in &response.tool_calls {
                    let child_id = w.create_task(
                        TASK_TOOL,
                        5,
                        json!({ "assistant": asst_eid.get(), "callId": call.id }),
                        json!({ "phase": "call" }),
                        &TaskCreateOptions {
                            ownership: TaskOwnership::Task(tid),
                            conversation_id: cid,
                            background: false,
                            abandon_on_restart: false,
                        },
                    )?;
                    child_ids.push(child_id);
                    slots.push(ToolSlot {
                        task_id: child_id,
                        call_id: call.id.clone(),
                        tool_name: call.name.clone(),
                        status: ToolSlotStatus::Pending,
                        output: String::new(),
                        result_entry_id: None,
                    });
                }

                if let Some(ref mut run) = live.run {
                    run.turns = run.turns.saturating_add(1);
                }
                live.tools = slots;
                replace_doc_typed(w, cid, &live_doc_spec(), &live)?;

                let child_raw: Vec<u64> = child_ids.iter().map(|id| id.get()).collect();
                Ok(Some(NextTaskState::Waiting {
                    checkpoint: json!({
                        "phase": "tools",
                        "assistant": asst_eid.get(),
                        "tools": child_raw,
                    }),
                    on: child_ids,
                    policy: JoinPolicy::AllSettled,
                }))
            })
            .await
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
        let mut live: LiveState = read_doc_typed(&self.session, cid, DOC_LIVE).await?;
        let mut inbox: InboxState = read_doc_typed(&self.session, cid, DOC_INBOX).await?;
        let mut usage: UsageState = read_doc_typed(&self.session, cid, DOC_USAGE).await?;
        let visible = load_visible_entries(&self.session, cid, None).await?;
        let mut active_start = active_range_start_from_visible(&visible);
        let subs = load_all_relevant_submissions(&self.session, &live, &inbox).await?;
        let settings = self.settings.clone();
        let model_key = model.to_owned();
        let now_ms = runtime.now_ms();
        let task_reg = self.extensions.task_registry().clone();
        let stop_str = stop_reason_str(response.stop_reason);

        runtime
            .commit(CommitOptions::default(), move |w, _cur| {
                let answer_eid = append_answer_and_usage(
                    w, cid, tid, stop_str, &response, &mut usage, &model_key,
                )?;
                let spawned = create_hook_child_tasks(w, cid, tid, &tasks, &task_reg)?;
                if spawned.is_empty() {
                    return finish_settled_answer(
                        w,
                        FinishAnswerTx {
                            cid,
                            tid,
                            answer_eid,
                            yield_continue: None,
                            after_run_reqs: Vec::new(),
                            task_reg: &task_reg,
                            live: &mut live,
                            inbox: &mut inbox,
                            subs: &subs,
                            settings: &settings,
                            active_start: &mut active_start,
                            now_ms,
                        },
                    );
                }
                if let Some(ref mut run) = live.run {
                    run.yield_answer = Some(answer_eid);
                }
                replace_doc_typed(w, cid, &live_doc_spec(), &live)?;
                let raw_ids: Vec<u64> = spawned.iter().map(|id| id.get()).collect();
                Ok(Some(NextTaskState::Waiting {
                    checkpoint: json!({
                        "phase": "yield",
                        "answer": answer_eid.get(),
                        "tasks": raw_ids,
                    }),
                    on: spawned,
                    policy: JoinPolicy::AllSettled,
                }))
            })
            .await
    }

    async fn settle_text_answer(
        &self,
        task: &TaskRecord,
        resolved: &crate::ResolvedAgent,
        model: &str,
        response: ModelResponse,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let cid = task.conversation_id;
        let tid = task.id;
        let hook_ctx = ScopedTaskContext {
            session: Arc::clone(&self.session),
            settings: self.settings.clone(),
            runtime,
            call_id: String::new(),
            wake: None,
            checkpoint: None,
        };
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
        let after_run_reqs = if yield_continue.is_none() {
            collect_after_run_tasks(
                resolved,
                EntryId::new(1).unwrap_or_else(|| unreachable!()),
                &hook_ctx,
            )
            .await
        } else {
            Vec::new()
        };

        let mut live: LiveState = read_doc_typed(&self.session, cid, DOC_LIVE).await?;
        let mut inbox: InboxState = read_doc_typed(&self.session, cid, DOC_INBOX).await?;
        let mut usage: UsageState = read_doc_typed(&self.session, cid, DOC_USAGE).await?;
        let visible = load_visible_entries(&self.session, cid, None).await?;
        let mut active_start = active_range_start_from_visible(&visible);
        let subs = load_all_relevant_submissions(&self.session, &live, &inbox).await?;
        let settings = self.settings.clone();
        let model_key = model.to_owned();
        let now_ms = runtime.now_ms();
        let task_reg = self.extensions.task_registry().clone();

        runtime
            .commit(CommitOptions::default(), move |w, _cur| {
                commit_text_answer_tx(
                    w,
                    TextAnswerTx {
                        cid,
                        tid,
                        model_key,
                        response,
                        yield_continue,
                        after_run_reqs,
                        task_reg: &task_reg,
                        live: &mut live,
                        inbox: &mut inbox,
                        usage: &mut usage,
                        subs: &subs,
                        settings: &settings,
                        active_start: &mut active_start,
                        now_ms,
                    },
                )
            })
            .await
    }

    async fn run_yield_phase(
        &self,
        task: &TaskRecord,
        checkpoint: &JsonValue,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let cid = task.conversation_id;
        let tid = task.id;
        let answer_eid = checkpoint
            .get("answer")
            .and_then(JsonValue::as_u64)
            .and_then(EntryId::new)
            .ok_or_else(|| SessionError::InvalidTaskState {
                detail: "yield checkpoint missing answer entry id".to_owned(),
            })?;
        let task_ids = extract_task_ids(checkpoint, "tasks");
        let outcomes = runtime.outcomes(&task_ids).await?;
        let cont_text = find_yield_continuation(&outcomes);

        let agent: AgentState = read_doc_typed(&self.session, cid, DOC_AGENT).await?;
        let resolved = self.extensions.resolve_agent(&agent);
        let hook_ctx = ScopedTaskContext {
            session: Arc::clone(&self.session),
            settings: self.settings.clone(),
            runtime,
            call_id: String::new(),
            wake: None,
            checkpoint: None,
        };
        let after_run_reqs = if cont_text.is_none() {
            collect_after_run_tasks(&resolved, answer_eid, &hook_ctx).await
        } else {
            Vec::new()
        };

        let mut live: LiveState = read_doc_typed(&self.session, cid, DOC_LIVE).await?;
        let mut inbox: InboxState = read_doc_typed(&self.session, cid, DOC_INBOX).await?;
        let visible = load_visible_entries(&self.session, cid, None).await?;
        let mut active_start = active_range_start_from_visible(&visible);
        let subs = load_all_relevant_submissions(&self.session, &live, &inbox).await?;
        let settings = self.settings.clone();
        let now_ms = runtime.now_ms();
        let task_reg = self.extensions.task_registry().clone();

        runtime
            .commit(CommitOptions::default(), move |w, _cur| {
                if let Some(ref mut run) = live.run {
                    run.yield_answer = None;
                }
                finish_settled_answer(
                    w,
                    FinishAnswerTx {
                        cid,
                        tid,
                        answer_eid,
                        yield_continue: cont_text,
                        after_run_reqs,
                        task_reg: &task_reg,
                        live: &mut live,
                        inbox: &mut inbox,
                        subs: &subs,
                        settings: &settings,
                        active_start: &mut active_start,
                        now_ms,
                    },
                )
            })
            .await
    }

    async fn run_finish_phase(
        &self,
        task: &TaskRecord,
        checkpoint: &JsonValue,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let cid = task.conversation_id;
        let tid = task.id;
        let answer_eid = checkpoint
            .get("answer")
            .and_then(JsonValue::as_u64)
            .and_then(EntryId::new)
            .ok_or_else(|| SessionError::InvalidTaskState {
                detail: "finish checkpoint missing answer entry id".to_owned(),
            })?;
        let mut live: LiveState = read_doc_typed(&self.session, cid, DOC_LIVE).await?;
        let mut inbox: InboxState = read_doc_typed(&self.session, cid, DOC_INBOX).await?;
        let visible = load_visible_entries(&self.session, cid, None).await?;
        let mut active_start = active_range_start_from_visible(&visible);
        let subs = load_all_relevant_submissions(&self.session, &live, &inbox).await?;
        let settings = self.settings.clone();
        let now_ms = runtime.now_ms();

        runtime
            .commit(CommitOptions::default(), move |w, _cur| {
                live.run = None;
                let applied = apply_final_boundary(
                    w,
                    cid,
                    tid,
                    &mut inbox,
                    &subs,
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
                replace_doc_typed(w, cid, &live_doc_spec(), &live)?;
                Ok(Some(NextTaskState::Terminal {
                    outcome: TaskOutcome::Completed {
                        result: json!({ "entryId": answer_eid.get() }),
                    },
                }))
            })
            .await
    }

    async fn run_tools_phase(
        &self,
        task: &TaskRecord,
        checkpoint: &JsonValue,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let cid = task.conversation_id;
        let tid = task.id;
        let asst_eid = checkpoint
            .get("assistant")
            .and_then(JsonValue::as_u64)
            .and_then(EntryId::new)
            .ok_or_else(|| SessionError::InvalidTaskState {
                detail: "tools checkpoint missing assistant entry id".to_owned(),
            })?;
        let tool_ids = extract_task_ids(checkpoint, "tools");

        let agent: AgentState = read_doc_typed(&self.session, cid, DOC_AGENT).await?;
        let resolved = self.extensions.resolve_agent(&agent);
        let live: LiveState = read_doc_typed(&self.session, cid, DOC_LIVE).await?;
        let result_entries: Vec<EntryId> = live
            .tools
            .iter()
            .filter_map(|s| s.result_entry_id)
            .collect();
        let hook_ctx = ScopedTaskContext {
            session: Arc::clone(&self.session),
            settings: self.settings.clone(),
            runtime,
            call_id: String::new(),
            wake: None,
            checkpoint: None,
        };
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
            let tool_raw: Vec<u64> = tool_ids.iter().map(|id| id.get()).collect();
            let spawned = runtime
                .commit(CommitOptions::default(), move |w, _cur| {
                    let ids = create_hook_child_tasks(w, cid, tid, &hook_tasks, &task_reg)?;
                    if ids.is_empty() {
                        return Ok(None);
                    }
                    let ids_raw: Vec<u64> = ids.iter().map(|id| id.get()).collect();
                    Ok(Some(NextTaskState::Waiting {
                        checkpoint: json!({
                            "phase": "afterTools",
                            "assistant": asst_eid.get(),
                            "tools": tool_raw,
                            "tasks": ids_raw,
                            "hookTerminate": hook_terminate,
                        }),
                        on: ids,
                        policy: JoinPolicy::AllSettled,
                    }))
                })
                .await;
            spawned?;
            if let Some(rec) = runtime.get_task(tid).await?
                && rec.status == pcode_session::TaskStatus::Waiting
            {
                return Ok(());
            }
        }

        self.complete_tools_round(task, asst_eid, &tool_ids, hook_terminate, runtime)
            .await
    }

    async fn run_after_tools_phase(
        &self,
        task: &TaskRecord,
        checkpoint: &JsonValue,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let asst_eid = checkpoint
            .get("assistant")
            .and_then(JsonValue::as_u64)
            .and_then(EntryId::new)
            .ok_or_else(|| SessionError::InvalidTaskState {
                detail: "afterTools checkpoint missing assistant entry id".to_owned(),
            })?;
        let tool_ids = extract_task_ids(checkpoint, "tools");
        let after_ids = extract_task_ids(checkpoint, "tasks");
        let prev_term = checkpoint
            .get("hookTerminate")
            .and_then(JsonValue::as_bool)
            .unwrap_or(false);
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
        let mut agent: AgentState = read_doc_typed(&self.session, cid, DOC_AGENT).await?;
        let mut live: LiveState = read_doc_typed(&self.session, cid, DOC_LIVE).await?;
        let mut inbox: InboxState = read_doc_typed(&self.session, cid, DOC_INBOX).await?;
        let visible = load_visible_entries(&self.session, cid, None).await?;
        let mut active_start = active_range_start_from_visible(&visible);
        let subs = load_all_relevant_submissions(&self.session, &live, &inbox).await?;
        let settings = self.settings.clone();
        let max_turns = agent.max_turns.unwrap_or(self.settings.default_max_turns);
        let should_terminate = all_terminate || hook_terminate;
        let now_ms = runtime.now_ms();

        runtime
            .commit(CommitOptions::default(), move |w, _cur| {
                commit_tools_round_tx(
                    w,
                    ToolsRoundTx {
                        cid,
                        tid,
                        asst_eid,
                        add_tools,
                        handoff_text,
                        should_terminate,
                        max_turns,
                        agent: &mut agent,
                        live: &mut live,
                        inbox: &mut inbox,
                        subs: &subs,
                        settings: &settings,
                        active_start: &mut active_start,
                        now_ms,
                    },
                )
            })
            .await
    }

    async fn fail_run(
        &self,
        cid: ConversationId,
        runtime: &TaskRuntime,
        reason: &str,
        detail: Option<String>,
    ) -> Result<(), SessionError> {
        let mut live: LiveState = read_doc_typed(&self.session, cid, DOC_LIVE).await?;
        let mut inbox: InboxState = read_doc_typed(&self.session, cid, DOC_INBOX).await?;
        let visible = load_visible_entries(&self.session, cid, None).await?;
        let mut active_start = active_range_start_from_visible(&visible);
        let subs = load_all_relevant_submissions(&self.session, &live, &inbox).await?;
        let reason_owned = reason.to_owned();
        let detail_owned = detail.clone();
        let settings = self.settings.clone();
        let now_ms = runtime.now_ms();

        runtime
            .commit(CommitOptions::default(), move |w, _cur| {
                settle_run_inputs(
                    w,
                    &mut live,
                    &subs,
                    SubmissionStatus::Unanswered,
                    None,
                    Some(&reason_owned),
                    now_ms,
                )?;
                live.tools.clear();
                live.run_failure = Some(RunFailure {
                    reason: reason_owned.clone(),
                    detail: detail_owned.clone(),
                });
                apply_after_failed_run_policy(
                    w,
                    cid,
                    &mut live,
                    &mut inbox,
                    &subs,
                    &settings,
                    &mut active_start,
                    now_ms,
                )?;
                replace_doc_typed(w, cid, &live_doc_spec(), &live)?;
                Ok(Some(NextTaskState::Terminal {
                    outcome: TaskOutcome::Failed {
                        error: TaskOutcomeError {
                            message: detail_owned.unwrap_or(reason_owned),
                            detail: None,
                        },
                        result: None,
                    },
                }))
            })
            .await
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "afterFailedRun policy updates inbox, submissions, and live run state atomically"
)]
fn apply_after_failed_run_policy(
    w: &mut WriteTx<'_>,
    cid: ConversationId,
    live: &mut LiveState,
    inbox: &mut InboxState,
    subs: &BTreeMap<SubmissionId, SubmissionRecord>,
    settings: &HarnessSettings,
    active_start: &mut Option<EntryId>,
    now_ms: u64,
) -> Result<(), SessionError> {
    match settings.after_failed_run {
        AfterFailedRunPolicy::Keep => Ok(()),
        AfterFailedRunPolicy::Withdraw => {
            let mut retained = Vec::new();
            let mut changed = false;
            for item in inbox.items.drain(..) {
                match item {
                    InboxItem::Write { .. } => retained.push(item),
                    InboxItem::Steer { id, .. } | InboxItem::FollowUp { id, .. } => {
                        changed = true;
                        if let Some(sub) = subs.get(&id).cloned() {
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
            }
            inbox.items = retained;
            if changed {
                replace_doc_typed(w, cid, &inbox_doc_spec(), inbox)?;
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
                    submissions: subs,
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

const fn stop_reason_str(reason: ModelStopReason) -> &'static str {
    match reason {
        ModelStopReason::Length => "length",
        ModelStopReason::Stop | ModelStopReason::ToolUse => "stop",
    }
}

fn append_answer_and_usage(
    w: &mut WriteTx<'_>,
    cid: ConversationId,
    tid: TaskId,
    stop_str: &str,
    response: &ModelResponse,
    usage: &mut UsageState,
    model_key: &str,
) -> Result<EntryId, SessionError> {
    let answer_eid = w.append_entry(
        cid,
        EntryDraft {
            kind: ENTRY_ASSISTANT.to_owned(),
            model: Some(vec![json!({
                "role": "assistant",
                "stopReason": stop_str,
                "content": response.content,
            })]),
            data: None,
            head: None,
            edits: Vec::new(),
            by_task_id: Some(tid),
        },
    )?;
    record_model_usage(
        w,
        cid,
        usage,
        model_key,
        response.usage.input_tokens,
        response.usage.output_tokens,
    )?;
    Ok(answer_eid)
}

#[expect(
    clippy::too_many_arguments,
    reason = "wrapper around apply_boundary_in_tx for Final boundary"
)]
fn apply_final_boundary(
    w: &mut WriteTx<'_>,
    cid: ConversationId,
    tid: TaskId,
    inbox: &mut InboxState,
    subs: &BTreeMap<SubmissionId, SubmissionRecord>,
    settings: &HarnessSettings,
    active_start: &mut Option<EntryId>,
    now_ms: u64,
) -> Result<crate::commands::BoundaryApplied, SessionError> {
    apply_boundary_in_tx(
        w,
        inbox,
        active_start,
        &BoundaryParams {
            conversation_id: cid,
            boundary: BoundaryKind::Final,
            settings,
            submissions: subs,
            now_ms,
            by_task_id: Some(tid),
        },
    )
}

struct TextAnswerTx<'a> {
    cid: ConversationId,
    tid: TaskId,
    model_key: String,
    response: ModelResponse,
    yield_continue: Option<String>,
    after_run_reqs: Vec<HookTaskRequest>,
    task_reg: &'a pcode_session::TaskRegistry,
    live: &'a mut LiveState,
    inbox: &'a mut InboxState,
    usage: &'a mut UsageState,
    subs: &'a BTreeMap<SubmissionId, SubmissionRecord>,
    settings: &'a HarnessSettings,
    active_start: &'a mut Option<EntryId>,
    now_ms: u64,
}

fn commit_text_answer_tx(
    w: &mut WriteTx<'_>,
    tx_data: TextAnswerTx<'_>,
) -> Result<Option<NextTaskState>, SessionError> {
    let answer_eid = append_answer_and_usage(
        w,
        tx_data.cid,
        tx_data.tid,
        stop_reason_str(tx_data.response.stop_reason),
        &tx_data.response,
        tx_data.usage,
        &tx_data.model_key,
    )?;
    finish_settled_answer(
        w,
        FinishAnswerTx {
            cid: tx_data.cid,
            tid: tx_data.tid,
            answer_eid,
            yield_continue: tx_data.yield_continue,
            after_run_reqs: tx_data.after_run_reqs,
            task_reg: tx_data.task_reg,
            live: tx_data.live,
            inbox: tx_data.inbox,
            subs: tx_data.subs,
            settings: tx_data.settings,
            active_start: tx_data.active_start,
            now_ms: tx_data.now_ms,
        },
    )
}

struct FinishAnswerTx<'a> {
    cid: ConversationId,
    tid: TaskId,
    answer_eid: EntryId,
    yield_continue: Option<String>,
    after_run_reqs: Vec<HookTaskRequest>,
    task_reg: &'a pcode_session::TaskRegistry,
    live: &'a mut LiveState,
    inbox: &'a mut InboxState,
    subs: &'a BTreeMap<SubmissionId, SubmissionRecord>,
    settings: &'a HarnessSettings,
    active_start: &'a mut Option<EntryId>,
    now_ms: u64,
}

fn complete_answer_outcome(answer_eid: EntryId) -> Option<NextTaskState> {
    Some(NextTaskState::Terminal {
        outcome: TaskOutcome::Completed {
            result: json!({ "entryId": answer_eid.get() }),
        },
    })
}

fn finish_with_continuation(
    w: &mut WriteTx<'_>,
    tx_data: &mut FinishAnswerTx<'_>,
    cont_text: &str,
) -> Result<Option<NextTaskState>, SessionError> {
    let applied = apply_final_boundary(
        w,
        tx_data.cid,
        tx_data.tid,
        tx_data.inbox,
        tx_data.subs,
        tx_data.settings,
        tx_data.active_start,
        tx_data.now_ms,
    )?;
    if applied.placed_user_ids.is_empty() && !applied.placed_reset {
        let _ceid =
            append_user_input_entry(w, tx_data.cid, cont_text, None, None, Some(tx_data.tid))?;
        let next_gen = spawn_generation_task(w, tx_data.cid)?;
        if let Some(ref mut run) = tx_data.live.run {
            run.task_id = next_gen;
        }
    } else {
        settle_run_inputs(
            w,
            tx_data.live,
            tx_data.subs,
            SubmissionStatus::Done,
            Some(tx_data.answer_eid),
            None,
            tx_data.now_ms,
        )?;
        start_successor_if_needed(
            w,
            tx_data.cid,
            tx_data.live,
            applied.placed_user_ids,
            applied.first_entry_id,
        )?;
    }
    replace_doc_typed(w, tx_data.cid, &live_doc_spec(), tx_data.live)?;
    Ok(complete_answer_outcome(tx_data.answer_eid))
}

fn finish_settled_answer(
    w: &mut WriteTx<'_>,
    mut tx_data: FinishAnswerTx<'_>,
) -> Result<Option<NextTaskState>, SessionError> {
    if let Some(cont_text) = tx_data.yield_continue.clone() {
        return finish_with_continuation(w, &mut tx_data, &cont_text);
    }

    settle_run_inputs(
        w,
        tx_data.live,
        tx_data.subs,
        SubmissionStatus::Done,
        Some(tx_data.answer_eid),
        None,
        tx_data.now_ms,
    )?;

    if !tx_data.after_run_reqs.is_empty() {
        let spawned = create_hook_child_tasks(
            w,
            tx_data.cid,
            tx_data.tid,
            &tx_data.after_run_reqs,
            tx_data.task_reg,
        )?;
        if !spawned.is_empty() {
            tx_data.live.run = Some(RunState {
                task_id: tx_data.tid,
                inputs: Vec::new(),
                turns: 0,
                first_entry: Some(tx_data.answer_eid),
                yield_answer: None,
                after_run: true,
            });
            replace_doc_typed(w, tx_data.cid, &live_doc_spec(), tx_data.live)?;
            let raw_ids: Vec<u64> = spawned.iter().map(|id| id.get()).collect();
            return Ok(Some(NextTaskState::Waiting {
                checkpoint: json!({
                    "phase": "finish",
                    "answer": tx_data.answer_eid.get(),
                    "tasks": raw_ids,
                }),
                on: spawned,
                policy: JoinPolicy::AllSettled,
            }));
        }
    }

    let applied = apply_final_boundary(
        w,
        tx_data.cid,
        tx_data.tid,
        tx_data.inbox,
        tx_data.subs,
        tx_data.settings,
        tx_data.active_start,
        tx_data.now_ms,
    )?;
    start_successor_if_needed(
        w,
        tx_data.cid,
        tx_data.live,
        applied.placed_user_ids,
        applied.first_entry_id,
    )?;
    replace_doc_typed(w, tx_data.cid, &live_doc_spec(), tx_data.live)?;
    Ok(complete_answer_outcome(tx_data.answer_eid))
}

struct ToolsRoundTx<'a> {
    cid: ConversationId,
    tid: TaskId,
    asst_eid: EntryId,
    add_tools: Vec<String>,
    handoff_text: Option<String>,
    should_terminate: bool,
    max_turns: u32,
    agent: &'a mut AgentState,
    live: &'a mut LiveState,
    inbox: &'a mut InboxState,
    subs: &'a BTreeMap<SubmissionId, SubmissionRecord>,
    settings: &'a HarnessSettings,
    active_start: &'a mut Option<EntryId>,
    now_ms: u64,
}

fn apply_tool_round_controls(
    w: &mut WriteTx<'_>,
    tx_data: &mut ToolsRoundTx<'_>,
) -> Result<(), SessionError> {
    if !tx_data.add_tools.is_empty()
        && let Some(ref mut allowed) = tx_data.agent.tools
    {
        for name in tx_data.add_tools.drain(..) {
            if !allowed.contains(&name) {
                allowed.push(name);
            }
        }
        replace_doc_typed(w, tx_data.cid, &agent_doc_spec(), tx_data.agent)?;
    }
    if let Some(handoff) = tx_data.handoff_text.take() {
        let reset_eid = w.append_entry(
            tx_data.cid,
            EntryDraft {
                kind: ENTRY_RESET.to_owned(),
                model: Some(vec![json!({ "role": "user", "content": handoff })]),
                data: None,
                head: Some(EntryHead::SelfEntry),
                edits: Vec::new(),
                by_task_id: Some(tx_data.tid),
            },
        )?;
        *tx_data.active_start = Some(reset_eid);
    }
    Ok(())
}

fn commit_tools_round_tx(
    w: &mut WriteTx<'_>,
    mut tx_data: ToolsRoundTx<'_>,
) -> Result<Option<NextTaskState>, SessionError> {
    apply_tool_round_controls(w, &mut tx_data)?;
    tx_data.live.tools.clear();
    let turns = tx_data.live.run.as_ref().map_or(0, |r| r.turns);

    if tx_data.should_terminate {
        settle_run_inputs(
            w,
            tx_data.live,
            tx_data.subs,
            SubmissionStatus::Done,
            Some(tx_data.asst_eid),
            None,
            tx_data.now_ms,
        )?;
        let applied = apply_final_boundary(
            w,
            tx_data.cid,
            tx_data.tid,
            tx_data.inbox,
            tx_data.subs,
            tx_data.settings,
            tx_data.active_start,
            tx_data.now_ms,
        )?;
        start_successor_if_needed(
            w,
            tx_data.cid,
            tx_data.live,
            applied.placed_user_ids,
            applied.first_entry_id,
        )?;
    } else if turns >= tx_data.max_turns {
        settle_run_inputs(
            w,
            tx_data.live,
            tx_data.subs,
            SubmissionStatus::Unanswered,
            None,
            Some("turn_limit"),
            tx_data.now_ms,
        )?;
        tx_data.live.run_failure = Some(RunFailure {
            reason: "turn_limit".to_owned(),
            detail: Some(format!("{turns} turns")),
        });
    } else {
        let applied = apply_boundary_in_tx(
            w,
            tx_data.inbox,
            tx_data.active_start,
            &BoundaryParams {
                conversation_id: tx_data.cid,
                boundary: BoundaryKind::PostTools,
                settings: tx_data.settings,
                submissions: tx_data.subs,
                now_ms: tx_data.now_ms,
                by_task_id: Some(tx_data.tid),
            },
        )?;
        if applied.placed_reset {
            settle_run_inputs(
                w,
                tx_data.live,
                tx_data.subs,
                SubmissionStatus::Unanswered,
                None,
                Some("reset"),
                tx_data.now_ms,
            )?;
            start_successor_if_needed(
                w,
                tx_data.cid,
                tx_data.live,
                applied.placed_user_ids,
                applied.first_entry_id,
            )?;
        } else {
            let next_gen = spawn_generation_task(w, tx_data.cid)?;
            if let Some(ref mut run) = tx_data.live.run {
                run.task_id = next_gen;
                run.inputs.extend(applied.placed_user_ids);
            }
        }
    }

    replace_doc_typed(w, tx_data.cid, &live_doc_spec(), tx_data.live)?;
    Ok(Some(NextTaskState::Terminal {
        outcome: TaskOutcome::Completed {
            result: json!({ "entryId": tx_data.asst_eid.get() }),
        },
    }))
}

fn settle_run_inputs(
    w: &mut WriteTx<'_>,
    live: &mut LiveState,
    subs: &BTreeMap<SubmissionId, SubmissionRecord>,
    status: SubmissionStatus,
    answer_entry_id: Option<EntryId>,
    reason: Option<&str>,
    now_ms: u64,
) -> Result<(), SessionError> {
    if let Some(run) = live.run.take() {
        for sid in run.inputs {
            if let Some(sub) = subs.get(&sid).cloned() {
                settle_submission(w, sub, status, answer_entry_id, reason, now_ms)?;
            }
        }
    }
    Ok(())
}

fn start_successor_if_needed(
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

impl TaskHandler for GenerationTaskHandler {
    fn kind(&self) -> &str {
        TASK_GENERATION
    }

    fn version(&self) -> u32 {
        3
    }

    fn initial_checkpoint(&self, _input: &JsonValue) -> Result<JsonValue, SessionError> {
        Ok(json!({ "phase": "prepare", "attempt": 0 }))
    }

    fn run_phase<'a>(
        &'a self,
        task: &'a TaskRecord,
        checkpoint: &'a JsonValue,
        _wake: Option<&'a WakeReason>,
        runtime: &'a TaskRuntime,
    ) -> BoxFuture<'a, Result<(), SessionError>> {
        let phase = checkpoint
            .get("phase")
            .and_then(JsonValue::as_str)
            .unwrap_or("prepare")
            .to_owned();
        Box::pin(async move {
            match phase.as_str() {
                "prepare" => self.run_prepare(task, checkpoint, runtime).await,
                "request" => self.run_request(task, checkpoint, runtime).await,
                "tools" => self.run_tools_phase(task, checkpoint, runtime).await,
                "afterTools" => self.run_after_tools_phase(task, checkpoint, runtime).await,
                "yield" => self.run_yield_phase(task, checkpoint, runtime).await,
                "finish" => self.run_finish_phase(task, checkpoint, runtime).await,
                _ => Err(SessionError::InvalidTaskState {
                    detail: format!("unknown pi.generation phase `{phase}`"),
                }),
            }
        })
    }

    fn run_abort<'a>(
        &'a self,
        task: &'a TaskRecord,
        _checkpoint: &'a JsonValue,
        runtime: &'a TaskRuntime,
    ) -> BoxFuture<'a, Result<(), SessionError>> {
        let cid = task.conversation_id;
        Box::pin(async move {
            let mut live: LiveState = read_doc_typed(&self.session, cid, DOC_LIVE).await?;
            let inbox: InboxState = read_doc_typed(&self.session, cid, DOC_INBOX).await?;
            let subs = load_all_relevant_submissions(&self.session, &live, &inbox).await?;
            let now_ms = runtime.now_ms();
            runtime
                .commit(CommitOptions::default(), move |w, _cur| {
                    if let Some(answer_eid) = live.run.as_ref().and_then(|r| r.yield_answer) {
                        settle_run_inputs(
                            w,
                            &mut live,
                            &subs,
                            SubmissionStatus::Done,
                            Some(answer_eid),
                            None,
                            now_ms,
                        )?;
                    } else {
                        settle_run_inputs(
                            w,
                            &mut live,
                            &subs,
                            SubmissionStatus::Unanswered,
                            None,
                            Some("aborted"),
                            now_ms,
                        )?;
                    }
                    live.tools.clear();
                    replace_doc_typed(w, cid, &live_doc_spec(), &live)?;
                    Ok(Some(NextTaskState::Terminal {
                        outcome: TaskOutcome::Aborted {
                            reason: Some("aborted".to_owned()),
                            result: None,
                        },
                    }))
                })
                .await
        })
    }
}

fn replay_active_system_state(
    visible: &[EntryRecord],
) -> (BTreeMap<String, String>, BTreeMap<String, JsonValue>) {
    let from_id = visible.iter().rev().find_map(|e| e.head);
    let mut sections = BTreeMap::new();
    let mut tools = BTreeMap::new();
    for entry in visible {
        if from_id.is_some_and(|from| entry.id < from) {
            continue;
        }
        if entry.kind != ENTRY_SYSTEM {
            continue;
        }
        if let Some(ref data) = entry.data
            && let Ok(diff) = serde_json::from_value::<PromptDiff>(data.clone())
        {
            for k in diff.removed_sections {
                let _removed = sections.remove(&k);
            }
            for (k, v) in diff.set_sections {
                sections.insert(k, v);
            }
            for k in diff.removed_tools {
                let _removed = tools.remove(&k);
            }
            for (k, v) in diff.set_tools {
                tools.insert(k, v);
            }
        }
    }
    (sections, tools)
}

fn render_system_diff_text(diff: &PromptDiff) -> String {
    let parts: Vec<&str> = diff.set_sections.values().map(String::as_str).collect();
    parts.join("\n\n")
}

fn context_has_pending_prompt(messages: &[JsonValue]) -> bool {
    for msg in messages.iter().rev() {
        let role = msg.get("role").and_then(JsonValue::as_str);
        if role == Some("system") {
            continue;
        }
        return matches!(role, Some("user" | "toolResult"));
    }
    false
}

fn collect_tool_controls(outcomes: &[TaskOutcome]) -> (bool, Option<String>, Vec<String>) {
    let mut all_terminate = !outcomes.is_empty();
    let mut handoff = None;
    let mut add_tools = Vec::new();

    for outcome in outcomes {
        let control = match outcome {
            TaskOutcome::Completed { result } => result
                .get("control")
                .and_then(|v| serde_json::from_value::<ToolControl>(v.clone()).ok())
                .unwrap_or_default(),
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

async fn load_all_relevant_submissions(
    session: &Session,
    live: &LiveState,
    inbox: &InboxState,
) -> Result<BTreeMap<SubmissionId, SubmissionRecord>, SessionError> {
    let mut map = BTreeMap::new();
    if let Some(ref run) = live.run {
        for &sid in &run.inputs {
            if let Some(sub) = session.get_submission(sid).await? {
                map.insert(sid, sub);
            }
        }
    }
    for item in &inbox.items {
        let sid = item.submission_id();
        if !map.contains_key(&sid)
            && let Some(sub) = session.get_submission(sid).await?
        {
            map.insert(sid, sub);
        }
    }
    Ok(map)
}
