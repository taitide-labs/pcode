use pcode_delta::JsonObject;
use pcode_durable_engine::{SignalKey, TaskRuntime};
use pcode_extension::{BeforeToolDecision, ToolHookCall};

use crate::shared::model_types::{ResolvedAgent, ToolContextOptions};

use super::ToolTaskHandler;

pub(super) enum GateEvaluation {
    Allow(JsonObject),
    Block {
        reason: String,
        arguments: JsonObject,
    },
    Sleep {
        until: Option<u64>,
        signals: Vec<SignalKey>,
    },
}

pub(super) async fn evaluate_before_tool_gates(
    handler: &ToolTaskHandler,
    resolved: &ResolvedAgent,
    mut call: ToolHookCall,
    runtime: &TaskRuntime,
) -> GateEvaluation {
    let hook_ctx = handler.extensions.tool_context(
        runtime,
        ToolContextOptions {
            call_id: call.id.clone(),
            parent: call.parent.clone(),
            ..ToolContextOptions::default()
        },
    );

    for hook in &resolved.hooks {
        match hook.before_tool(&call, &*hook_ctx).await {
            Ok(BeforeToolDecision::Allow { arguments }) => {
                if let Some(new_args) = arguments {
                    call.arguments = new_args;
                }
            }
            Ok(BeforeToolDecision::Block { reason }) => {
                return GateEvaluation::Block {
                    reason,
                    arguments: call.arguments,
                };
            }
            Ok(BeforeToolDecision::Sleep { until, signals }) => {
                return GateEvaluation::Sleep { until, signals };
            }
            Ok(_) => {}
            Err(err) => {
                let message = format!("before_tool hook failed: {err}");
                handler.reporter.emit_extension_error(
                    Some(runtime.conversation_id()),
                    Some(runtime.task_id()),
                    None,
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
