use pcode_delta::JsonObject;
use pcode_durable_engine::SignalKey;
use pcode_extension::BeforeToolDecision;

use crate::ResolvedAgent;
use crate::automations::hook_ctx::ScopedTaskContext;
use pcode_durable_engine::TaskRuntime;

use super::ToolTaskHandler;

pub(super) enum GateEvaluation {
    Allow(JsonObject),
    Block(String),
    Sleep {
        until: Option<u64>,
        signals: Vec<SignalKey>,
    },
}

pub(super) async fn evaluate_before_tool_gates(
    handler: &ToolTaskHandler,
    resolved: &ResolvedAgent,
    tool_name: &str,
    mut args: JsonObject,
    runtime: &TaskRuntime,
) -> GateEvaluation {
    let hook_ctx = ScopedTaskContext::new(
        handler.session.clone(),
        handler.settings.clone(),
        runtime,
        String::new(),
        None,
        None,
    );

    for hook in &resolved.hooks {
        match hook.before_tool(tool_name, &args, &hook_ctx).await {
            Ok(BeforeToolDecision::Allow { arguments }) => {
                if let Some(new_args) = arguments {
                    args = new_args;
                }
            }
            Ok(BeforeToolDecision::Block { reason }) => {
                return GateEvaluation::Block(reason);
            }
            Ok(BeforeToolDecision::Sleep { until, signals }) => {
                return GateEvaluation::Sleep { until, signals };
            }
            Err(err) => {
                return GateEvaluation::Block(format!("beforeTool hook failed: {err}"));
            }
        }
    }
    GateEvaluation::Allow(args)
}
