use pcode_delta::JsonObject;
use pcode_durable_engine::{SignalKey, TaskRuntime, WakeReason};
use pcode_extension::{
    BeforeToolDecision, ExtensionCommitBatch, ExtensionHooks, HookPhase, ToolHookCall,
};
use std::sync::Arc;

use crate::shared::model_types::{ResolvedAgent, ToolContextOptions};

use super::ToolTaskHandler;

pub(super) struct GateResume {
    pub(super) idx: usize,
    pub(super) extension: Option<String>,
    pub(super) phase: Option<HookPhase>,
}

impl GateResume {
    pub(super) const fn initial() -> Self {
        Self {
            idx: 0,
            extension: None,
            phase: None,
        }
    }
}

pub(super) enum GateEvaluation {
    Allow(JsonObject),
    Block {
        reason: String,
        arguments: JsonObject,
    },
    Sleep {
        until: Option<u64>,
        signals: Vec<SignalKey>,
        batch: Option<ExtensionCommitBatch>,
        resume: GateResume,
        arguments: JsonObject,
    },
}

fn find_resume_index(
    ordered_hooks: &[(Option<&str>, &Arc<dyn ExtensionHooks>)],
    resume: &GateResume,
) -> usize {
    if let Some(ext) = resume.extension.as_deref() {
        if let Some(pos) = ordered_hooks.iter().position(|(name, hook)| {
            *name == Some(ext) && resume.phase.is_none_or(|p| hook.hook_phase() == p)
        }) {
            return pos;
        }
        return match resume.phase {
            Some(target) => ordered_hooks
                .iter()
                .position(|(_, hook)| hook.hook_phase() >= target)
                .unwrap_or(ordered_hooks.len()),
            None => 0,
        };
    }
    match resume.phase {
        Some(target) => ordered_hooks
            .iter()
            .position(|(_, hook)| hook.hook_phase() >= target)
            .unwrap_or(ordered_hooks.len()),
        None => 0,
    }
}

pub(super) async fn evaluate_before_tool_gates(
    handler: &ToolTaskHandler,
    resolved: &ResolvedAgent,
    mut call: ToolHookCall,
    wake: Option<&WakeReason>,
    resume: &GateResume,
    runtime: &TaskRuntime,
) -> GateEvaluation {
    let is_root =
        crate::shared::doc_ops::is_root_conversation(&handler.session, runtime.conversation_id())
            .await
            .unwrap_or(true);
    let hook_ctx = handler.extensions.tool_context(
        runtime,
        ToolContextOptions {
            call_id: call.id.clone(),
            wake: wake.cloned(),
            parent: call.parent.clone(),
            is_root_conversation: Some(is_root),
            ..ToolContextOptions::default()
        },
    );

    let mut ordered_hooks: Vec<(Option<&str>, &Arc<dyn ExtensionHooks>)> = resolved
        .hooks
        .iter()
        .enumerate()
        .map(|(i, hook)| (resolved.hook_extensions.get(i).map(String::as_str), hook))
        .collect();
    ordered_hooks.sort_by_key(|(_, hook)| hook.hook_phase());
    let start_idx = find_resume_index(&ordered_hooks, resume);

    for (idx, (ext_name, hook)) in ordered_hooks.into_iter().enumerate().skip(start_idx) {
        let phase = hook.hook_phase();
        let args_frozen = phase != HookPhase::Transform;
        match hook.before_tool(&call, &*hook_ctx).await {
            Ok(BeforeToolDecision::Allow { arguments }) => {
                if let Some(new_args) = arguments {
                    if args_frozen {
                        let message = format!(
                            "before_tool hook in {phase:?} phase attempted to mutate frozen arguments for tool `{}`",
                            call.name
                        );
                        handler.reporter.emit_extension_error(
                            Some(runtime.conversation_id()),
                            Some(runtime.task_id()),
                            ext_name.map(str::to_owned),
                            message.clone(),
                        );
                        return GateEvaluation::Block {
                            reason: message,
                            arguments: call.arguments,
                        };
                    }
                    call.arguments = new_args;
                }
            }
            Ok(BeforeToolDecision::Block { reason }) => {
                return GateEvaluation::Block {
                    reason,
                    arguments: call.arguments,
                };
            }
            Ok(BeforeToolDecision::Sleep {
                until,
                signals,
                batch,
            }) => {
                return GateEvaluation::Sleep {
                    until,
                    signals,
                    batch,
                    resume: GateResume {
                        idx,
                        extension: ext_name.map(str::to_owned),
                        phase: Some(phase),
                    },
                    arguments: call.arguments,
                };
            }
            Ok(_) => {}
            Err(err) => {
                let message = format!("before_tool hook failed: {err}");
                handler.reporter.emit_extension_error(
                    Some(runtime.conversation_id()),
                    Some(runtime.task_id()),
                    ext_name.map(str::to_owned),
                    message.clone(),
                );
                return GateEvaluation::Block {
                    reason: message,
                    arguments: call.arguments,
                };
            }
        }
    }
    GateEvaluation::Allow(call.arguments)
}
