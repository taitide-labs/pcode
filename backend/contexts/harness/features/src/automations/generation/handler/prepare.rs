use pcode_delta::JsonValue;
use pcode_durable_engine::{
    CommitOptions, ConversationId, EntryDraft, EntryRecord, JoinPolicy, NextTaskState,
    SessionError, TaskId, TaskOutcome, TaskOwnership, TaskRecord,
};
use pcode_extension::PromptInput;
use pcode_harness_domain::derive_context;
use pcode_harness_domain::{
    DOC_AGENT, ENTRY_SYSTEM, GenerationCheckpoint, ModelMessage, PrepareTrigger, PromptDiff,
    compute_system_prompt_diff, should_trigger_threshold_compaction,
};
use pcode_harness_public::{AgentState, CompactionReason, CompactionResult, RunFailureReason};

use pcode_durable_engine::TaskRuntime;
use std::collections::BTreeMap;

use crate::ResolvedAgent;
use crate::commands::spawn_compaction_in_tx;
use crate::shared::doc_ops::{load_visible_entries, read_doc_typed};

use super::GenerationTaskHandler;

fn compaction_produced_summary(outcome: &TaskOutcome) -> bool {
    match outcome {
        TaskOutcome::Completed { result } => {
            serde_json::from_value::<CompactionResult>(result.clone())
                .is_ok_and(|r| r.entry_id.is_some() || r.submission_id.is_some())
        }
        TaskOutcome::Failed { .. }
        | TaskOutcome::Aborted { .. }
        | TaskOutcome::Orphaned { .. }
        | TaskOutcome::Faulted { .. } => false,
    }
}

async fn build_prompt_diff(
    cid: ConversationId,
    agent: &AgentState,
    resolved: &ResolvedAgent,
    visible: &[EntryRecord],
) -> PromptDiff {
    let (prev_sections, prev_tools) = replay_active_system_state(visible);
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

    compute_system_prompt_diff(&prev_sections, &next_sections, &prev_tools, &next_tools)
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
                let _outcomes = runtime.outcomes(&[task_id]).await?;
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
        let resolved = self.extensions.resolve_agent(&agent);
        let visible = load_visible_entries(&self.session, cid, None).await?;
        let derived = derive_context(&visible);

        let resolved_model = agent
            .model
            .clone()
            .unwrap_or_else(|| self.settings.default_model.clone());
        let comp_policy = self.settings.resolve_compaction(&agent, &resolved_model);
        if compacted.is_none()
            && should_trigger_threshold_compaction(
                &derived,
                comp_policy.keep_recent_tokens,
                comp_policy.threshold_tokens,
            )
        {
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

        let diff = build_prompt_diff(cid, &agent, &resolved, &visible).await;
        let model = agent
            .model
            .unwrap_or_else(|| self.settings.default_model.clone());
        let latest_before = visible.last().map(|e| e.id);

        runtime
            .commit(CommitOptions::default(), move |w, _cur| {
                let cutoff = if diff.is_empty() {
                    latest_before
                } else {
                    let rendered = render_system_diff_text(&diff);
                    let data_val = serde_json::to_value(&diff).ok();
                    let msg = ModelMessage::System {
                        content: rendered,
                        sections: diff.set_sections,
                    };
                    Some(w.append_entry(
                        cid,
                        EntryDraft {
                            kind: ENTRY_SYSTEM.to_owned(),
                            model: Some(vec![msg.to_json()]),
                            data: data_val,
                            head: None,
                            edits: Vec::new(),
                            by_task_id: Some(tid),
                        },
                    )?)
                };
                let cp = GenerationCheckpoint::Request {
                    attempt,
                    compacted,
                    model,
                    cutoff,
                }
                .to_json()?;
                Ok(Some(NextTaskState::Running { checkpoint: cp }))
            })
            .await
    }
}

fn replay_active_system_state(
    visible: &[EntryRecord],
) -> (BTreeMap<String, String>, BTreeMap<String, JsonValue>) {
    let from_id = visible.iter().rev().find_map(|e| e.head);
    let mut sections = BTreeMap::new();
    let mut tools = BTreeMap::new();
    for entry in visible {
        if from_id.is_some_and(|from| entry.id < from) || entry.kind != ENTRY_SYSTEM {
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
    let mut parts: Vec<&str> = Vec::with_capacity(diff.set_sections.len());
    for (k, v) in &diff.set_sections {
        if k != "instructions" {
            parts.push(v.as_str());
        }
    }
    if let Some(instr) = diff.set_sections.get("instructions") {
        parts.push(instr.as_str());
    }
    parts.join("\n\n")
}
