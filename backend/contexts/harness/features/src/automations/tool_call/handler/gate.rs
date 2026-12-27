use pcode_delta::JsonObject;
use pcode_durable_engine::{SignalKey, TaskRuntime, WakeReason};
use pcode_extension::{
    BeforeToolDecision, ExtensionCommitBatch, ExtensionHooks, HookPhase, ToolHookCall,
};
use std::collections::BTreeMap;
use std::sync::Arc;

use crate::shared::model_types::{ResolvedAgent, ResolvedTool, ToolContextOptions};

use super::ToolTaskHandler;

pub(super) struct GateResume {
    pub(super) idx: usize,
    pub(super) extension: Option<String>,
    pub(super) phase: Option<HookPhase>,
    pub(super) registry_gen: Option<u64>,
}

impl GateResume {
    pub(super) const fn initial() -> Self {
        Self {
            idx: 0,
            extension: None,
            phase: None,
            registry_gen: None,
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

struct OrderedHook<'a> {
    ext_name: Option<&'a str>,
    phase: HookPhase,
    ordinal: usize,
    hook: &'a Arc<dyn ExtensionHooks>,
}

fn build_ordered_hooks(resolved: &ResolvedAgent) -> Vec<OrderedHook<'_>> {
    let mut entries: Vec<OrderedHook<'_>> = resolved
        .hooks
        .iter()
        .enumerate()
        .map(|(i, hook)| OrderedHook {
            ext_name: resolved.hook_extensions.get(i).map(String::as_str),
            phase: hook.hook_phase(),
            ordinal: 0,
            hook,
        })
        .collect();
    entries.sort_by_key(|entry| entry.phase);
    let mut counters: BTreeMap<(Option<&str>, HookPhase), usize> = BTreeMap::new();
    for entry in &mut entries {
        let count = counters.entry((entry.ext_name, entry.phase)).or_insert(0);
        entry.ordinal = *count;
        *count = count.saturating_add(1);
    }
    entries
}

fn find_exact_resume_pos(ordered_hooks: &[OrderedHook<'_>], resume: &GateResume) -> Option<usize> {
    let ext = resume.extension.as_deref()?;
    let target_phase = resume.phase?;
    ordered_hooks.iter().position(|entry| {
        entry.ext_name == Some(ext) && entry.phase == target_phase && entry.ordinal == resume.idx
    })
}

fn find_resume_index(
    resume: &GateResume,
    current_gen: u64,
    exact_resume_pos: Option<usize>,
) -> usize {
    if resume.extension.is_none() && resume.phase.is_none() {
        return 0;
    }
    if resume.registry_gen != Some(current_gen) {
        return 0;
    }
    exact_resume_pos.unwrap_or(0)
}

fn validate_transform_args(
    handler: &ToolTaskHandler,
    tool: &Arc<ResolvedTool>,
    new_args: JsonObject,
    call_name: &str,
    ext_name: Option<&str>,
    runtime: &TaskRuntime,
) -> Result<JsonObject, Box<GateEvaluation>> {
    let prepared = tool.prepare_arguments(new_args);
    if let Err(err) = tool.validate_arguments(&prepared) {
        let message = format!(
            "before_tool Transform hook produced invalid arguments for tool `{call_name}`: {err}"
        );
        handler.reporter.emit_extension_error(
            Some(runtime.conversation_id()),
            Some(runtime.task_id()),
            ext_name.map(str::to_owned),
            message.clone(),
        );
        return Err(Box::new(GateEvaluation::Block {
            reason: message,
            arguments: prepared,
        }));
    }
    Ok(prepared)
}

fn block_frozen_mutation(
    handler: &ToolTaskHandler,
    phase: HookPhase,
    call_name: &str,
    ext_name: Option<&str>,
    arguments: JsonObject,
    runtime: &TaskRuntime,
) -> GateEvaluation {
    let message = format!(
        "before_tool hook in {phase:?} phase attempted to mutate frozen arguments for tool `{call_name}`"
    );
    handler.reporter.emit_extension_error(
        Some(runtime.conversation_id()),
        Some(runtime.task_id()),
        ext_name.map(str::to_owned),
        message.clone(),
    );
    GateEvaluation::Block {
        reason: message,
        arguments,
    }
}

fn build_hook_ctx<'a>(
    handler: &'a ToolTaskHandler,
    runtime: &'a TaskRuntime,
    call: &ToolHookCall,
    wake: Option<WakeReason>,
    is_root: bool,
) -> Box<dyn pcode_extension::ToolWrapContext + 'a> {
    handler.extensions.tool_context(
        runtime,
        ToolContextOptions {
            call_id: call.id.clone(),
            wake,
            parent: call.parent.clone(),
            is_root_conversation: Some(is_root),
            ..ToolContextOptions::default()
        },
    )
}

pub(super) async fn evaluate_before_tool_gates(
    handler: &ToolTaskHandler,
    resolved: &ResolvedAgent,
    tool: &Arc<ResolvedTool>,
    mut call: ToolHookCall,
    wake: Option<&WakeReason>,
    resume: &GateResume,
    runtime: &TaskRuntime,
) -> GateEvaluation {
    let is_root =
        crate::shared::doc_ops::is_root_conversation(&handler.session, runtime.conversation_id())
            .await
            .unwrap_or(true);
    let plain_ctx = build_hook_ctx(handler, runtime, &call, None, is_root);
    let ordered_hooks = build_ordered_hooks(resolved);
    let exact_resume_pos = find_exact_resume_pos(&ordered_hooks, resume);
    let start_idx = find_resume_index(resume, resolved.generation, exact_resume_pos);
    let wake_ctx = (wake.is_some() && exact_resume_pos.is_some())
        .then(|| build_hook_ctx(handler, runtime, &call, wake.cloned(), is_root));

    for (idx, entry) in ordered_hooks.into_iter().enumerate().skip(start_idx) {
        let phase = entry.phase;
        let active_ctx = match (&wake_ctx, exact_resume_pos) {
            (Some(wctx), Some(pos)) if idx == pos => wctx.as_ref(),
            _ => plain_ctx.as_ref(),
        };
        match entry.hook.before_tool(&call, active_ctx).await {
            Ok(BeforeToolDecision::Allow {
                arguments: Some(new_args),
            }) => {
                if phase != HookPhase::Transform {
                    return block_frozen_mutation(
                        handler,
                        phase,
                        &call.name,
                        entry.ext_name,
                        call.arguments,
                        runtime,
                    );
                }
                match validate_transform_args(
                    handler,
                    tool,
                    new_args,
                    &call.name,
                    entry.ext_name,
                    runtime,
                ) {
                    Ok(prepared) => call.arguments = prepared,
                    Err(blocked) => return *blocked,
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
                        idx: entry.ordinal,
                        extension: entry.ext_name.map(str::to_owned),
                        phase: Some(phase),
                        registry_gen: Some(resolved.generation),
                    },
                    arguments: call.arguments,
                };
            }
            Ok(BeforeToolDecision::Allow { arguments: None } | _) => {}
            Err(err) => {
                let message = format!("before_tool hook failed: {err}");
                handler.reporter.emit_extension_error(
                    Some(runtime.conversation_id()),
                    Some(runtime.task_id()),
                    entry.ext_name.map(str::to_owned),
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
