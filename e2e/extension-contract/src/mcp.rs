use pcode_delta::{JsonObject, JsonValue};
use pcode_extension::{
    BoxFuture, ExtensionBundle, ExtensionError, ExtensionMetadata, ExtensionNamespace, JoinPolicy,
    NestedToolExecutionResult, NestedToolOutcome, NestedToolRequest, ReplayPolicy, TaskId,
    TaskOutcome, ToolCaller, ToolControl, ToolDescriptor, ToolExecutionContext,
    ToolExecutionOutput, ToolHandler, ToolPark, ToolSubjectOutcome,
};
use pcode_model::ToolResultContentBlock;
use serde_json::json;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

#[derive(Debug)]
pub struct CompositeMcpExtension {
    wrapped_invocations: Arc<AtomicUsize>,
}

impl CompositeMcpExtension {
    #[must_use]
    pub fn new() -> Self {
        Self {
            wrapped_invocations: Arc::new(AtomicUsize::new(0)),
        }
    }

    #[must_use]
    pub fn wrapped_invocations(&self) -> usize {
        self.wrapped_invocations.load(Ordering::SeqCst)
    }
}

impl Default for CompositeMcpExtension {
    fn default() -> Self {
        Self::new()
    }
}

struct HiddenMcpTool;

impl ToolHandler for HiddenMcpTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "mcp__fetch_issue".to_owned(),
            description: "Internal MCP tool callable only by other tools".to_owned(),
            parameters_schema: json!({
                "type": "object",
                "required": ["id"],
                "properties": { "id": { "type": "integer" } }
            }),
            callers: vec![ToolCaller::Tools],
            namespace: Some("mcp".to_owned()),
            replay_policy: ReplayPolicy::Safe,
            ..ToolDescriptor::default()
        }
    }

    fn execute<'a>(
        &'a self,
        arguments: &'a JsonObject,
        _ctx: &'a dyn ToolExecutionContext,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        let id = arguments.get("id").and_then(JsonValue::as_u64).unwrap_or(0);
        Box::pin(async move {
            Ok(ToolExecutionOutput::text(format!(
                "issue-#{id}:Fix durability"
            )))
        })
    }

    fn subject(
        &self,
        arguments: &JsonObject,
        _outcome: Option<&ToolSubjectOutcome>,
    ) -> Option<JsonObject> {
        let id = arguments.get("id")?.clone();
        let mut out = JsonObject::new();
        out.insert("issueId".to_owned(), id);
        Some(out)
    }
}

struct DeferredDeployTool;

impl ToolHandler for DeferredDeployTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "deploy_prod".to_owned(),
            description: "Deferred production deployment pipeline".to_owned(),
            deferred: true,
            replay_policy: ReplayPolicy::Unsafe,
            ..ToolDescriptor::default()
        }
    }

    fn execute<'a>(
        &'a self,
        _arguments: &'a JsonObject,
        _ctx: &'a dyn ToolExecutionContext,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        Box::pin(async { Ok(ToolExecutionOutput::text("deployed-v1")) })
    }
}

struct DeferredAuditTool;

impl ToolHandler for DeferredAuditTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "audit_logs".to_owned(),
            description: "Deferred compliance audit log reader".to_owned(),
            deferred: true,
            replay_policy: ReplayPolicy::Safe,
            ..ToolDescriptor::default()
        }
    }

    fn execute<'a>(
        &'a self,
        _arguments: &'a JsonObject,
        _ctx: &'a dyn ToolExecutionContext,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        Box::pin(async { Ok(ToolExecutionOutput::text("audit-ok")) })
    }
}

struct ToolSearchTool;

impl ToolHandler for ToolSearchTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "tool_search".to_owned(),
            description: "Discovers and dynamically unlocks deferred tools by query".to_owned(),
            parameters_schema: json!({
                "type": "object",
                "required": ["query"],
                "properties": { "query": { "type": "string" } }
            }),
            replay_policy: ReplayPolicy::Safe,
            ..ToolDescriptor::default()
        }
    }

    fn execute<'a>(
        &'a self,
        arguments: &'a JsonObject,
        ctx: &'a dyn ToolExecutionContext,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        let query = arguments
            .get("query")
            .and_then(JsonValue::as_str)
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        Box::pin(async move {
            let snapshot = ctx.agent_snapshot().await?;
            let matched: Vec<String> = snapshot
                .deferred_tools
                .iter()
                .filter(|tool| {
                    !query.is_empty()
                        && (tool.name.to_ascii_lowercase().contains(&query)
                            || tool.description.to_ascii_lowercase().contains(&query))
                })
                .map(|tool| tool.name.clone())
                .collect();
            let text = if matched.is_empty() {
                format!("no deferred tools matched `{query}`")
            } else {
                format!("unlocked: {}", matched.join(", "))
            };
            Ok(ToolExecutionOutput::Result {
                output: Some(vec![ToolResultContentBlock::text(text)]),
                structured_output: None,
                details: Some(json!({
                    "query": query,
                    "matched": matched,
                })),
                diagnostics: Vec::new(),
                usage: None,
                is_error: false,
                control: ToolControl {
                    terminate: false,
                    handoff: None,
                    add_tools: matched,
                },
            })
        })
    }
}

fn format_nested_result(res: &NestedToolExecutionResult) -> String {
    let payload = res
        .structured_output
        .as_ref()
        .map_or_else(String::new, |val| {
            val.as_str().map_or_else(|| val.to_string(), str::to_owned)
        });
    let subject = res.subject.as_ref().map_or_else(
        || "null".to_owned(),
        |obj| JsonValue::Object(obj.clone()).to_string(),
    );
    format!("{payload}|subj={subject}")
}

struct BatchOrchestratorTool;

impl ToolHandler for BatchOrchestratorTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "batch_issues".to_owned(),
            description: "Fetches two issues via sync + async nested execute_tool".to_owned(),
            replay_policy: ReplayPolicy::Safe,
            ..ToolDescriptor::default()
        }
    }

    fn execute<'a>(
        &'a self,
        _arguments: &'a JsonObject,
        ctx: &'a dyn ToolExecutionContext,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        Box::pin(async move {
            let mut args1 = JsonObject::new();
            args1.insert("id".to_owned(), json!(101));
            let sync_out = ctx
                .execute_tool(NestedToolRequest {
                    key: Some("issue-101".to_owned()),
                    tool_name: "fetch_issue".to_owned(),
                    namespace: Some("mcp".to_owned()),
                    arguments: args1,
                    wait: true,
                    progress: Some(true),
                })
                .await?;
            let first_text = match sync_out {
                NestedToolOutcome::Completed(res) => format_nested_result(&res),
                NestedToolOutcome::Handle { .. } => {
                    return Err(ExtensionError::execution("expected sync result"));
                }
            };

            if let Some(cp) = ctx.checkpoint()
                && let Some(async_tid) = cp.get("asyncTaskId").and_then(JsonValue::as_u64)
            {
                let tid = TaskId::new(async_tid)
                    .ok_or_else(|| ExtensionError::invalid_input("invalid asyncTaskId"))?;
                let outs = ctx.task_outcomes(&[tid]).await?;
                let second_text = match outs.first() {
                    Some(TaskOutcome::Completed { result }) => {
                        serde_json::from_value::<NestedToolExecutionResult>(result.clone())
                            .map_or_else(
                                |_| result.to_string(),
                                |parsed| format_nested_result(&parsed),
                            )
                    }
                    other => format!("unexpected-outcome:{other:?}"),
                };
                return Ok(ToolExecutionOutput::text(format!(
                    "{first_text};async={second_text}"
                )));
            }

            let mut args2 = JsonObject::new();
            args2.insert("id".to_owned(), json!(202));
            let async_out = ctx
                .execute_tool(NestedToolRequest {
                    key: Some("issue-202".to_owned()),
                    tool_name: "fetch_issue".to_owned(),
                    namespace: Some("mcp".to_owned()),
                    arguments: args2,
                    wait: false,
                    progress: Some(true),
                })
                .await?;
            match async_out {
                NestedToolOutcome::Handle { task_id } => {
                    Ok(ToolExecutionOutput::Park(ToolPark::Wait {
                        checkpoint: json!({ "asyncTaskId": task_id.get() }),
                        on: vec![task_id],
                        policy: JoinPolicy::AllSettled,
                    }))
                }
                NestedToolOutcome::Completed(res) => Ok(ToolExecutionOutput::text(format!(
                    "{first_text};inline={}",
                    format_nested_result(&res)
                ))),
            }
        })
    }
}

struct CountingToolWrapper {
    inner: Arc<dyn ToolHandler>,
    counter: Arc<AtomicUsize>,
}

impl ToolHandler for CountingToolWrapper {
    fn descriptor(&self) -> ToolDescriptor {
        self.inner.descriptor()
    }

    fn prepare_arguments(&self, raw: JsonObject) -> JsonObject {
        self.inner.prepare_arguments(raw)
    }

    fn execute<'a>(
        &'a self,
        arguments: &'a JsonObject,
        ctx: &'a dyn ToolExecutionContext,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        self.counter.fetch_add(1, Ordering::SeqCst);
        self.inner.execute(arguments, ctx)
    }

    fn cancel<'a>(
        &'a self,
        arguments: &'a JsonObject,
        ctx: &'a dyn ToolExecutionContext,
    ) -> BoxFuture<'a, Result<(), ExtensionError>> {
        self.inner.cancel(arguments, ctx)
    }

    fn subject(
        &self,
        arguments: &JsonObject,
        outcome: Option<&ToolSubjectOutcome>,
    ) -> Option<JsonObject> {
        self.inner.subject(arguments, outcome)
    }
}

impl ExtensionBundle for CompositeMcpExtension {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: "composite-mcp".to_owned(),
            version: 1,
        }
    }

    fn namespaces(&self) -> Vec<ExtensionNamespace> {
        vec![ExtensionNamespace {
            name: "mcp".to_owned(),
            description: Some("Mock MCP namespace".to_owned()),
            instructions: None,
            pending: false,
        }]
    }

    fn tools(&self) -> Vec<Arc<dyn ToolHandler>> {
        vec![
            Arc::new(HiddenMcpTool),
            Arc::new(DeferredDeployTool),
            Arc::new(DeferredAuditTool),
            Arc::new(ToolSearchTool),
            Arc::new(BatchOrchestratorTool),
        ]
    }

    fn wrap_tool(&self, tool: Arc<dyn ToolHandler>) -> Arc<dyn ToolHandler> {
        Arc::new(CountingToolWrapper {
            inner: tool,
            counter: Arc::clone(&self.wrapped_invocations),
        })
    }
}
