//! Zero-intrusion reference extensions proving `harness:INV-08`:
//! this crate's `[dependencies]` contain ONLY `pcode-extension`, `pcode-delta`, and `serde_json`.
//!
//! Includes four canonical real-world extensions:
//! 1. **Coding Tools** (`read_file` Safe + `write_file` Unsafe + schema validation)
//! 2. **Approval Gate** (`before_tool` parking on `approve` signal)
//! 3. **Zero-Process Subagent** (durable task-owned child conversation + `pcode.submission-settled` signal)
//! 4. **Composite MCP + `tool_search`** (`ToolCaller::Tools`, `deferred`, `ExtensionNamespace`,
//!    `execute_tool` sync/async nested calls with `subject`, `wrap_tool`, and `ToolControl.add_tools`)

use pcode_delta::{JsonObject, JsonValue};
use pcode_extension::{
    BeforeToolDecision, BoxFuture, ExtensionBundle, ExtensionHooks, ExtensionMetadata,
    ExtensionNamespace, HookContext, JoinPolicy, NestedToolOutcome, NestedToolRequest,
    ReplayPolicy, SignalKey, SignalSpec, TaskId, ToolCaller, ToolControl, ToolDescriptor,
    ToolExecutionContext, ToolExecutionOutput, ToolHandler, ToolPark,
};
use serde_json::json;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

/// 1. Coding Tools Extension (`read_file` + `write_file` backed by an in-memory workspace map).
pub struct CodingToolsExtension {
    files: Arc<Mutex<BTreeMap<String, String>>>,
}

impl CodingToolsExtension {
    /// Creates a new Coding Tools extension with initial file contents.
    #[must_use]
    pub fn new(initial: BTreeMap<String, String>) -> Self {
        Self {
            files: Arc::new(Mutex::new(initial)),
        }
    }

    /// Reads the current content of `path` from the extension's workspace.
    #[must_use]
    pub fn read_workspace(&self, path: &str) -> Option<String> {
        self.files.lock().ok().and_then(|m| m.get(path).cloned())
    }
}

struct ReadFileTool(Arc<Mutex<BTreeMap<String, String>>>);

impl ToolHandler for ReadFileTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "read_file".to_owned(),
            description: "Reads a UTF-8 file from workspace".to_owned(),
            parameters_schema: json!({
                "type": "object",
                "required": ["path"],
                "properties": { "path": { "type": "string" } }
            }),
            replay_policy: ReplayPolicy::Safe,
            ..ToolDescriptor::default()
        }
    }

    fn execute<'a>(
        &'a self,
        arguments: &'a JsonObject,
        _ctx: &'a dyn ToolExecutionContext,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, String>> {
        let path = arguments
            .get("path")
            .and_then(JsonValue::as_str)
            .unwrap_or("")
            .to_owned();
        let files = Arc::clone(&self.0);
        Box::pin(async move {
            let content = files
                .lock()
                .ok()
                .and_then(|m| m.get(&path).cloned())
                .ok_or_else(|| format!("file not found: {path}"))?;
            Ok(ToolExecutionOutput::Result {
                content,
                details: Some(json!({ "path": path })),
                is_error: false,
                control: ToolControl::default(),
            })
        })
    }

    fn subject(&self, arguments: &JsonObject, _output: Option<&str>) -> Option<JsonValue> {
        arguments.get("path").map(|p| json!({ "path": p }))
    }
}

struct WriteFileTool(Arc<Mutex<BTreeMap<String, String>>>);

impl ToolHandler for WriteFileTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "write_file".to_owned(),
            description: "Writes a UTF-8 file to workspace".to_owned(),
            parameters_schema: json!({
                "type": "object",
                "required": ["path", "content"],
                "properties": {
                    "path": { "type": "string" },
                    "content": { "type": "string" }
                }
            }),
            replay_policy: ReplayPolicy::Unsafe,
            ..ToolDescriptor::default()
        }
    }

    fn execute<'a>(
        &'a self,
        arguments: &'a JsonObject,
        _ctx: &'a dyn ToolExecutionContext,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, String>> {
        let path = arguments
            .get("path")
            .and_then(JsonValue::as_str)
            .unwrap_or("")
            .to_owned();
        let content = arguments
            .get("content")
            .and_then(JsonValue::as_str)
            .unwrap_or("")
            .to_owned();
        let files = Arc::clone(&self.0);
        Box::pin(async move {
            if let Ok(mut guard) = files.lock() {
                guard.insert(path.clone(), content);
            }
            Ok(ToolExecutionOutput::Result {
                content: format!("wrote {path}"),
                details: None,
                is_error: false,
                control: ToolControl::default(),
            })
        })
    }
}

impl ExtensionBundle for CodingToolsExtension {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: "coding-tools".to_owned(),
            version: 1,
        }
    }

    fn tools(&self) -> Vec<Arc<dyn ToolHandler>> {
        vec![
            Arc::new(ReadFileTool(Arc::clone(&self.files))),
            Arc::new(WriteFileTool(Arc::clone(&self.files))),
        ]
    }
}

/// 2. Approval Gate Extension parking `write_file` until an `approve` signal arrives.
pub struct ApprovalGateExtension {
    target_tool: String,
}

impl ApprovalGateExtension {
    /// Creates an approval gate for `target_tool`.
    #[must_use]
    pub fn new(target_tool: impl Into<String>) -> Self {
        Self {
            target_tool: target_tool.into(),
        }
    }
}

struct ApprovalHooks {
    target_tool: String,
}

impl ExtensionHooks for ApprovalHooks {
    fn before_tool<'a>(
        &'a self,
        tool_name: &'a str,
        _arguments: &'a JsonObject,
        ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<BeforeToolDecision, String>> {
        let needs_gate = tool_name == self.target_tool;
        Box::pin(async move {
            if !needs_gate {
                return Ok(BeforeToolDecision::Allow { arguments: None });
            }
            let spec = SignalSpec::new("approve", 1, Arc::new(|_| true), None)
                .map_err(|e| e.to_string())?;
            if ctx.read_signal(&spec, "main").await?.is_some() {
                return Ok(BeforeToolDecision::Allow { arguments: None });
            }
            let key = SignalKey::new("approve", "main").map_err(|e| e.to_string())?;
            Ok(BeforeToolDecision::Sleep {
                until: None,
                signals: vec![key],
            })
        })
    }
}

impl ExtensionBundle for ApprovalGateExtension {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: "approval-gate".to_owned(),
            version: 1,
        }
    }

    fn hooks(&self) -> Option<Arc<dyn ExtensionHooks>> {
        Some(Arc::new(ApprovalHooks {
            target_tool: self.target_tool.clone(),
        }))
    }
}

/// 3. Zero-Process Subagent Extension delegating prompts to a task-owned child conversation.
pub struct SubagentExtension;

struct SubagentTool;

impl ToolHandler for SubagentTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "subagent".to_owned(),
            description: "Delegates a subtask to a durable child conversation".to_owned(),
            parameters_schema: json!({
                "type": "object",
                "required": ["prompt"],
                "properties": { "prompt": { "type": "string" } }
            }),
            replay_policy: ReplayPolicy::Safe,
            ..ToolDescriptor::default()
        }
    }

    fn execute<'a>(
        &'a self,
        arguments: &'a JsonObject,
        ctx: &'a dyn ToolExecutionContext,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, String>> {
        let prompt = arguments
            .get("prompt")
            .and_then(JsonValue::as_str)
            .unwrap_or("")
            .to_owned();
        Box::pin(async move {
            if let Some(cp) = ctx.checkpoint()
                && cp.get("childConversationId").is_some()
            {
                let spec = SignalSpec::new("pcode.submission-settled", 1, Arc::new(|_| true), None)
                    .map_err(|e| e.to_string())?;
                let sig = ctx.read_signal(&spec, "subagent-done").await?;
                return Ok(ToolExecutionOutput::Result {
                    content: format!("subagent-done:{sig:?}"),
                    details: None,
                    is_error: false,
                    control: ToolControl::default(),
                });
            }

            let child_cid = ctx.create_owned_conversation(None).await?;
            let sub_id = ctx
                .submit_input(child_cid, prompt, Some("subagent-done".to_owned()))
                .await?;
            let key = SignalKey::new("pcode.submission-settled", "subagent-done")
                .map_err(|e| e.to_string())?;
            Ok(ToolExecutionOutput::Park(ToolPark::Sleep {
                checkpoint: json!({
                    "childConversationId": child_cid.get(),
                    "submissionId": sub_id.get(),
                }),
                until: None,
                signals: vec![key],
            }))
        })
    }
}

impl ExtensionBundle for SubagentExtension {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: "subagent".to_owned(),
            version: 1,
        }
    }

    fn tools(&self) -> Vec<Arc<dyn ToolHandler>> {
        vec![Arc::new(SubagentTool)]
    }
}

/// Composite MCP + `tool_search` Extension demonstrating `ToolCaller::Tools`, `deferred`,
/// `ExtensionNamespace`, `execute_tool` (sync + async), `wrap_tool`, and `ToolControl.add_tools`.
pub struct CompositeMcpExtension {
    wrapped_invocations: Arc<AtomicUsize>,
}

impl CompositeMcpExtension {
    /// Creates a new Composite MCP + `tool_search` extension with an invocation counter.
    #[must_use]
    pub fn new() -> Self {
        Self {
            wrapped_invocations: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// Returns how many times `wrap_tool` observed tool execution.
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
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, String>> {
        let id = arguments.get("id").and_then(JsonValue::as_u64).unwrap_or(0);
        Box::pin(async move {
            Ok(ToolExecutionOutput::Result {
                content: format!("issue-#{id}:Fix durability"),
                details: None,
                is_error: false,
                control: ToolControl::default(),
            })
        })
    }

    fn subject(&self, arguments: &JsonObject, _output: Option<&str>) -> Option<JsonValue> {
        arguments.get("id").map(|id| json!({ "issueId": id }))
    }
}

struct DeferredDeployTool;

impl ToolHandler for DeferredDeployTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "deploy_prod".to_owned(),
            description: "Deferred production deploy tool unlocked via tool_search".to_owned(),
            deferred: true,
            replay_policy: ReplayPolicy::Unsafe,
            ..ToolDescriptor::default()
        }
    }

    fn execute<'a>(
        &'a self,
        _arguments: &'a JsonObject,
        _ctx: &'a dyn ToolExecutionContext,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, String>> {
        Box::pin(async {
            Ok(ToolExecutionOutput::Result {
                content: "deployed-v1".to_owned(),
                details: None,
                is_error: false,
                control: ToolControl::default(),
            })
        })
    }
}

struct ToolSearchTool;

impl ToolHandler for ToolSearchTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "tool_search".to_owned(),
            description: "Discovers and unlocks deferred tools".to_owned(),
            replay_policy: ReplayPolicy::Safe,
            ..ToolDescriptor::default()
        }
    }

    fn execute<'a>(
        &'a self,
        _arguments: &'a JsonObject,
        _ctx: &'a dyn ToolExecutionContext,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, String>> {
        Box::pin(async {
            Ok(ToolExecutionOutput::Result {
                content: "unlocked deploy_prod".to_owned(),
                details: None,
                is_error: false,
                control: ToolControl {
                    terminate: false,
                    handoff: None,
                    add_tools: vec!["deploy_prod".to_owned()],
                },
            })
        })
    }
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
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, String>> {
        Box::pin(async move {
            let mut args1 = JsonObject::new();
            args1.insert("id".to_owned(), json!(101));
            let sync_out = ctx
                .execute_tool(NestedToolRequest {
                    key: "issue-101".to_owned(),
                    tool_name: "fetch_issue".to_owned(),
                    namespace: Some("mcp".to_owned()),
                    arguments: args1,
                    wait: true,
                })
                .await?;
            let first_text = match sync_out {
                NestedToolOutcome::Completed(res) => format!(
                    "{}|subj={}",
                    res.content,
                    res.subject.unwrap_or(JsonValue::Null)
                ),
                NestedToolOutcome::Handle { .. } => return Err("expected sync result".to_owned()),
            };

            if let Some(cp) = ctx.checkpoint()
                && let Some(async_tid) = cp.get("asyncTaskId").and_then(JsonValue::as_u64)
            {
                let tid = TaskId::new(async_tid).ok_or_else(|| "invalid asyncTaskId".to_owned())?;
                let outs = ctx.task_outcomes(&[tid]).await?;
                return Ok(ToolExecutionOutput::Result {
                    content: format!("{first_text};async={outs:?}"),
                    details: None,
                    is_error: false,
                    control: ToolControl::default(),
                });
            }

            let mut args2 = JsonObject::new();
            args2.insert("id".to_owned(), json!(202));
            let async_out = ctx
                .execute_tool(NestedToolRequest {
                    key: "issue-202".to_owned(),
                    tool_name: "fetch_issue".to_owned(),
                    namespace: Some("mcp".to_owned()),
                    arguments: args2,
                    wait: false,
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
                NestedToolOutcome::Completed(res) => Ok(ToolExecutionOutput::Result {
                    content: format!("{first_text};inline={}", res.content),
                    details: None,
                    is_error: false,
                    control: ToolControl::default(),
                }),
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

    fn execute<'a>(
        &'a self,
        arguments: &'a JsonObject,
        ctx: &'a dyn ToolExecutionContext,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, String>> {
        self.counter.fetch_add(1, Ordering::SeqCst);
        self.inner.execute(arguments, ctx)
    }

    fn cancel<'a>(
        &'a self,
        arguments: &'a JsonObject,
        ctx: &'a dyn ToolExecutionContext,
    ) -> BoxFuture<'a, Result<(), String>> {
        self.inner.cancel(arguments, ctx)
    }

    fn subject(&self, arguments: &JsonObject, output: Option<&str>) -> Option<JsonValue> {
        self.inner.subject(arguments, output)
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
