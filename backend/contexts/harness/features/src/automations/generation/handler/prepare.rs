use pcode_delta::JsonValue;
use pcode_durable_engine::{
    CommitOptions, ConversationId, EntryDraft, EntryRecord, JoinPolicy, NextTaskState,
    SessionError, TaskId, TaskOutcome, TaskOwnership, TaskRecord, TaskRuntime,
};
use pcode_extension::{HookContext, PromptInput};
use pcode_harness_domain::{
    DOC_AGENT, DOC_LIVE, DerivedContext, ENTRY_SYSTEM, GenerationCheckpoint,
    INSTRUCTIONS_SECTION_KEY, LiveState, ModelMessage, ModelToolDeclaration, PrepareTrigger,
    PromptDiff, SystemMessage, ThresholdCompactionDecision, estimate_message_tokens,
    evaluate_threshold_compaction_with_extra_tokens, plan_system_prompt_diff, replay_sections,
};
use pcode_harness_public::{AgentState, CompactionReason, CompactionResult, RunFailureReason};
use std::collections::BTreeMap;

use crate::commands::spawn_compaction_in_tx;
use crate::shared::doc_ops::{encode_model_message, read_candidate_doc_typed, read_doc_typed};
use crate::shared::model_types::{ModelRef, ResolvedAgent, ToolContextOptions};

use super::GenerationTaskHandler;
use super::request::context_has_pending_prompt;

fn compaction_produced_summary(outcome: &TaskOutcome) -> bool {
    match outcome {
        TaskOutcome::Completed { result } => {
            serde_json::from_value::<CompactionResult>(result.clone())
                .is_ok_and(|r| r.entry_id.is_some() || r.submission_id.is_some())
        }
        TaskOutcome::Failed { .. }
        | TaskOutcome::Aborted { .. }
        | TaskOutcome::Orphaned { .. }
        | TaskOutcome::Faulted { .. }
        | _ => false,
    }
}

fn compaction_failure_message(outcome: &TaskOutcome) -> String {
    match outcome {
        TaskOutcome::Failed { error, .. } | TaskOutcome::Faulted { error } => {
            format!("compaction failed: {}", error.message)
        }
        TaskOutcome::Orphaned { reason } => format!("compaction orphaned: {reason}"),
        TaskOutcome::Aborted { .. } => "compaction was aborted".to_owned(),
        TaskOutcome::Completed { .. } | _ => "compaction did not reduce context".to_owned(),
    }
}

fn replay_active_tools(messages: &[JsonValue]) -> Vec<ModelToolDeclaration> {
    let mut ordered: Vec<ModelToolDeclaration> = Vec::new();
    for raw in messages {
        let Ok(ModelMessage::System(system)) = ModelMessage::from_json(raw) else {
            continue;
        };
        for removed in system.tools_removed {
            ordered.retain(|t| t.name != removed);
        }
        for added in system.tools_added {
            if let Some(slot) = ordered.iter_mut().find(|t| t.name == added.name) {
                *slot = added;
            } else {
                ordered.push(added);
            }
        }
    }
    ordered
}

fn estimate_prompt_diff_tokens(diff: &PromptDiff) -> usize {
    if diff.is_empty() {
        return 0;
    }
    let msg = ModelMessage::System(SystemMessage {
        content: String::new(),
        sections: diff.to_section_patches(),
        tools_added: diff.set_tools.clone(),
        tools_removed: diff.removed_tools.clone(),
    });
    match encode_model_message(&msg) {
        Ok(encoded) => estimate_message_tokens(&encoded),
        Err(_) => 0,
    }
}

async fn build_prompt_diff(
    cid: ConversationId,
    agent: &AgentState,
    model_ref: &ModelRef,
    resolved: &ResolvedAgent,
    visible: &[EntryRecord],
    derived: &DerivedContext,
    hook_ctx: &dyn HookContext,
) -> PromptDiff {
    let prev_sections = replay_sections(&derived.messages);
    let prev_tools = replay_active_tools(&derived.messages);
    let shown_sections: BTreeMap<String, String> = prev_sections.iter().cloned().collect();
    let agent_snapshot = resolved.to_agent_snapshot(agent, Some(model_ref.clone()));

    let prompt_input = PromptInput {
        conversation_id: cid,
        agent: agent_snapshot,
        shown_sections,
        latest_entry_id: visible.last().map(|e| e.id),
    };

    let mut next_sections: Vec<(String, String)> = Vec::new();
    for section in &resolved.sections {
        if let Some(rendered) = section.render(&prompt_input, hook_ctx).await {
            let key = section.key().to_owned();
            let text = if section.tagged() {
                format!("<{key}>\n{rendered}\n</{key}>")
            } else {
                rendered
            };
            next_sections.push((key, text));
        }
    }
    if let Some(ref instr) = agent.instructions {
        next_sections.push((INSTRUCTIONS_SECTION_KEY.to_owned(), instr.clone()));
    }

    let next_tools: Vec<ModelToolDeclaration> = resolved
        .tools
        .values()
        .map(|tool| tool.descriptor().to_model_declaration())
        .collect();

    plan_system_prompt_diff(
        derived,
        visible,
        &prev_sections,
        &next_sections,
        &prev_tools,
        &next_tools,
    )
}

impl GenerationTaskHandler {
    async fn verify_post_compaction(
        &self,
        task: &TaskRecord,
        trigger: PrepareTrigger,
        runtime: &TaskRuntime,
    ) -> Result<bool, SessionError> {
        match trigger {
            PrepareTrigger::Fresh => Ok(true),
            PrepareTrigger::PostThresholdCompaction { task_id } => {
                let outcomes = runtime.outcomes(&[task_id]).await?;
                if let Some(outcome) = outcomes.first()
                    && !matches!(outcome, TaskOutcome::Completed { .. })
                {
                    self.fail_run(
                        task,
                        runtime,
                        RunFailureReason::ModelError,
                        Some(compaction_failure_message(outcome)),
                    )
                    .await?;
                    return Ok(false);
                }
                Ok(true)
            }
            PrepareTrigger::PostOverflowCompaction {
                task_id,
                overflow_error,
            } => {
                let outcomes = runtime.outcomes(&[task_id]).await?;
                if !outcomes.first().is_some_and(compaction_produced_summary) {
                    self.fail_run(
                        task,
                        runtime,
                        RunFailureReason::ModelError,
                        Some(format!(
                            "context overflow compaction did not reduce context: {overflow_error}"
                        )),
                    )
                    .await?;
                    return Ok(false);
                }
                Ok(true)
            }
        }
    }

    pub(super) async fn run_prepare(
        &self,
        task: &TaskRecord,
        attempt: u32,
        trigger: PrepareTrigger,
        compacted: Option<TaskId>,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let cid = task.conversation_id;
        let tid = task.id;

        if !self.verify_post_compaction(task, trigger, runtime).await? {
            return Ok(());
        }

        let agent: AgentState = read_doc_typed(&self.session, cid, DOC_AGENT).await?;
        let model_ref = agent
            .model
            .clone()
            .unwrap_or_else(|| self.settings.default_model.clone());
        if model_ref.provider().trim().is_empty() || model_ref.model_id().trim().is_empty() {
            return self
                .fail_run(
                    task,
                    runtime,
                    RunFailureReason::NoModel,
                    Some("no model configured".to_owned()),
                )
                .await;
        }

        let (visible, derived) = self.context_cache.active_context(cid).await?;
        if !context_has_pending_prompt(&derived.messages) {
            return self
                .fail_run(task, runtime, RunFailureReason::NothingToAnswer, None)
                .await;
        }

        let resolved = self.extensions.resolve_agent(&agent);
        let hook_ctx = self
            .extensions
            .tool_context(runtime, ToolContextOptions::default());
        let diff = build_prompt_diff(
            cid, &agent, &model_ref, &resolved, &visible, &derived, &*hook_ctx,
        )
        .await;

        let extra_tokens = estimate_prompt_diff_tokens(&diff);
        let context_window = self
            .provider
            .model_info(&model_ref)
            .map(|info| info.context_window);
        let comp_policy = self.settings.resolve_compaction(&agent, &model_ref);
        let compaction_decision = if compacted.is_none() {
            evaluate_threshold_compaction_with_extra_tokens(
                &derived,
                extra_tokens,
                comp_policy,
                context_window,
            )
        } else {
            ThresholdCompactionDecision::None
        };

        if compaction_decision == ThresholdCompactionDecision::Blocking {
            return runtime
                .commit(CommitOptions::default(), move |w, _cur| {
                    let comp_id = spawn_compaction_in_tx(
                        w,
                        cid,
                        TaskOwnership::Task(tid),
                        CompactionReason::Threshold,
                        None,
                    )?;
                    let cp = GenerationCheckpoint::Prepare {
                        attempt,
                        trigger: PrepareTrigger::PostThresholdCompaction { task_id: comp_id },
                        compacted: Some(comp_id),
                    }
                    .to_json()?;
                    Ok(Some(NextTaskState::Waiting {
                        checkpoint: cp,
                        on: vec![comp_id],
                        policy: JoinPolicy::AllSettled,
                    }))
                })
                .await;
        }

        let latest_before = visible.last().map(|e| e.id);
        let model_name = model_ref.qualified_name();
        let spawn_background = compaction_decision == ThresholdCompactionDecision::Background;

        commit_prepare_to_request(
            runtime,
            cid,
            tid,
            attempt,
            compacted,
            model_name,
            diff,
            latest_before,
            spawn_background,
        )
        .await
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "internal commit helper passing prepared phase fields without extra wrapper boilerplate"
)]
async fn commit_prepare_to_request(
    runtime: &TaskRuntime,
    cid: ConversationId,
    tid: TaskId,
    attempt: u32,
    compacted: Option<TaskId>,
    model_name: String,
    diff: PromptDiff,
    latest_before: Option<pcode_durable_engine::EntryId>,
    spawn_background: bool,
) -> Result<(), SessionError> {
    runtime
        .commit(CommitOptions::default(), move |w, _cur| {
            let cutoff = if diff.is_empty() {
                latest_before
            } else {
                let edits = diff.to_edits();
                let section_patches = diff.to_section_patches();
                let msg = ModelMessage::System(SystemMessage {
                    content: String::new(),
                    sections: section_patches,
                    tools_added: diff.set_tools,
                    tools_removed: diff.removed_tools,
                });
                let encoded = encode_model_message(&msg)?;
                Some(w.append_entry(
                    cid,
                    EntryDraft {
                        kind: ENTRY_SYSTEM.to_owned(),
                        model: Some(vec![encoded]),
                        data: None,
                        head: None,
                        edits,
                        by_task_id: Some(tid),
                    },
                )?)
            };

            if spawn_background {
                let live: LiveState = read_candidate_doc_typed(w, cid, DOC_LIVE)?;
                if live.compactions.is_empty() {
                    let _bg_id = spawn_compaction_in_tx(
                        w,
                        cid,
                        TaskOwnership::Conversation,
                        CompactionReason::Threshold,
                        None,
                    )?;
                }
            }

            let cp = GenerationCheckpoint::Request {
                attempt,
                compacted,
                model: model_name,
                cutoff,
            }
            .to_json()?;
            Ok(Some(NextTaskState::Running { checkpoint: cp }))
        })
        .await
}
