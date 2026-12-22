use pcode_delta::{JsonObject, JsonValue};
use pcode_durable_engine::{
    BoxFuture, CommitOptions, ConversationId, ConversationOwner, ConversationOwnership,
    DocumentAddress, DocumentScope, DocumentScopeKey, DocumentScopeKind, DocumentSpec, Session,
    SignalSpec, SignalState, SubmissionId, TaskCreateOptions, TaskId, TaskOutcome, TaskOwnership,
    WakeReason,
};
use pcode_extension::{
    ExtensionError, ExtensionTaskRuntime, HookContext, NestedToolExecutionResult,
    NestedToolOutcome, NestedToolRequest, ReplayPolicy, ToolExecutionContext, ToolExecutionOutput,
    ToolHandler,
};
use pcode_harness_domain::{
    DOC_AGENT, DOC_NESTED_CALL, LiveState, TASK_TOOL, ToolCheckpoint, ToolSlot, ToolSlotStatus,
    live_doc_spec,
};
use pcode_harness_public::{
    AgentState, HarnessSettings, OnAbortPolicy, SubmissionNotify, SubmitDraft, WhenBusy, WhenIdle,
};
use serde_json::json;
use std::sync::Arc;

use super::ExtensionRegistry;
use pcode_durable_engine::TaskRuntime;
use pcode_harness_features::commands;
use pcode_harness_features::doc_ops::{mutate_doc_in_tx, read_doc_typed};
const MAX_SUBJECT_JSON_LEN: usize = 1_024;

fn nested_call_doc_spec() -> DocumentSpec {
    DocumentSpec {
        kind: DOC_NESTED_CALL.to_owned(),
        version: 1,
        scope_kind: DocumentScopeKind::Task,
        initial: JsonObject::new(),
        checkpoint_when: Arc::new(|_, _, info| info.deltas_since_base >= 8),
    }
}

pub(crate) struct ScopedTaskContext<'a> {
    pub(crate) session: Session,
    pub(crate) settings: HarnessSettings,
    pub(crate) extensions: Option<ExtensionRegistry>,
    pub(crate) runtime: &'a TaskRuntime,
    pub(crate) call_id: String,
    pub(crate) wake: Option<WakeReason>,
    pub(crate) checkpoint: Option<JsonValue>,
    pub(crate) caller_is_unsafe: bool,
}

impl<'a> ScopedTaskContext<'a> {
    pub(crate) const fn new(
        session: Session,
        settings: HarnessSettings,
        runtime: &'a TaskRuntime,
        call_id: String,
        wake: Option<WakeReason>,
        checkpoint: Option<JsonValue>,
    ) -> Self {
        Self {
            session,
            settings,
            extensions: None,
            runtime,
            call_id,
            wake,
            checkpoint,
            caller_is_unsafe: true,
        }
    }

    pub(crate) fn with_extensions(
        mut self,
        extensions: ExtensionRegistry,
        caller_is_unsafe: bool,
    ) -> Self {
        self.extensions = Some(extensions);
        self.caller_is_unsafe = caller_is_unsafe;
        self
    }
}

fn extract_bounded_subject(
    tool: &Arc<dyn ToolHandler>,
    args: &JsonObject,
    content: &str,
) -> (Option<JsonValue>, Vec<JsonValue>) {
    let Some(raw) = tool.subject(args, Some(content)) else {
        return (None, Vec::new());
    };
    let encoded = serde_json::to_string(&raw).unwrap_or_default();
    if encoded.len() > MAX_SUBJECT_JSON_LEN {
        return (
            None,
            vec![json!({
                "severity": "warn",
                "code": "subject_dropped",
                "detail": format!("tool subject exceeded {MAX_SUBJECT_JSON_LEN} chars")
            })],
        );
    }
    (Some(raw), Vec::new())
}

impl HookContext for ScopedTaskContext<'_> {
    fn conversation_id(&self) -> ConversationId {
        self.runtime.conversation_id()
    }

    fn task_id(&self) -> TaskId {
        self.runtime.task_id()
    }

    fn now_ms(&self) -> u64 {
        self.runtime.now_ms()
    }

    fn read_signal<'a>(
        &'a self,
        spec: &'a SignalSpec,
        key: &'a str,
    ) -> BoxFuture<'a, Result<Option<SignalState>, ExtensionError>> {
        Box::pin(async move {
            self.runtime
                .read_signal(spec, key)
                .await
                .map_err(|e| ExtensionError::execution(e.to_string()))
        })
    }

    fn memo_put<'a>(
        &'a self,
        name: &'a str,
        candidate: JsonValue,
    ) -> BoxFuture<'a, Result<JsonValue, ExtensionError>> {
        Box::pin(async move {
            self.runtime
                .memo_put(name, candidate)
                .await
                .map_err(|e| ExtensionError::execution(e.to_string()))
        })
    }

    fn snapshot_doc<'a>(
        &'a self,
        address: &'a DocumentAddress,
    ) -> BoxFuture<'a, Result<Option<Arc<JsonObject>>, ExtensionError>> {
        Box::pin(async move {
            self.runtime
                .snapshot_doc(address)
                .await
                .map_err(|e| ExtensionError::execution(e.to_string()))
        })
    }
}

impl ScopedTaskContext<'_> {
    async fn lookup_existing_nested_call(
        &self,
        parent_tid: TaskId,
        req: &NestedToolRequest,
    ) -> Result<Option<NestedToolOutcome>, ExtensionError> {
        let nested_addr = DocumentAddress {
            kind: DOC_NESTED_CALL.to_owned(),
            scope: DocumentScopeKey::Task(parent_tid),
            key: Some(req.key.clone()),
        };
        let Some(existing) = self
            .runtime
            .snapshot_doc(&nested_addr)
            .await
            .map_err(|e| ExtensionError::execution(e.to_string()))?
        else {
            return Ok(None);
        };
        let saved_name = existing
            .get("tool")
            .and_then(JsonValue::as_str)
            .unwrap_or("");
        let saved_args = existing.get("arguments").and_then(JsonValue::as_object);
        if saved_name != req.tool_name || saved_args != Some(&req.arguments) {
            return Err(ExtensionError::invalid_input(format!(
                "nested call key `{}` reused with mismatched tool or arguments",
                req.key
            )));
        }
        if let Some(res_val) = existing.get("result")
            && let Ok(parsed) = serde_json::from_value::<NestedToolExecutionResult>(res_val.clone())
        {
            return Ok(Some(NestedToolOutcome::Completed(parsed)));
        }
        if let Some(tid_raw) = existing.get("taskId").and_then(JsonValue::as_u64)
            && let Some(tid) = TaskId::new(tid_raw)
        {
            return Ok(Some(NestedToolOutcome::Handle { task_id: tid }));
        }
        Ok(None)
    }

    async fn spawn_async_nested_tool(
        &self,
        cid: ConversationId,
        parent_tid: TaskId,
        target_name: String,
        nested_call_id: String,
        tool: Arc<dyn ToolHandler>,
        req: NestedToolRequest,
    ) -> Result<NestedToolOutcome, ExtensionError> {
        let abandon = self.caller_is_unsafe;
        let req_key = req.key;
        let req_args = req.arguments;
        let req_tool = req.tool_name;
        let nested_id_for_live = nested_call_id.clone();
        let spawned_slot = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let spawned_ref = Arc::clone(&spawned_slot);
        self.runtime
            .commit(CommitOptions::default(), move |w, _cur| {
                let cp = ToolCheckpoint::Execute {
                    tool: target_name.clone(),
                    arguments: req_args.clone(),
                    intent_safe: tool.descriptor().replay_policy == ReplayPolicy::Safe,
                    wake: None,
                    checkpoint: None,
                }
                .to_json()?;
                let child_id = w.create_task(
                    TASK_TOOL,
                    5,
                    json!({
                        "nested": true,
                        "callId": nested_id_for_live,
                        "tool": target_name,
                        "arguments": req_args,
                        "parentTaskId": parent_tid.get(),
                        "nestedKey": req_key,
                    }),
                    cp,
                    &TaskCreateOptions {
                        ownership: TaskOwnership::Task(parent_tid),
                        conversation_id: cid,
                        background: false,
                        abandon_on_restart: abandon,
                    },
                )?;
                let mut spec = nested_call_doc_spec();
                spec.initial.insert("tool".to_owned(), json!(req_tool));
                spec.initial
                    .insert("arguments".to_owned(), JsonValue::Object(req_args));
                spec.initial
                    .insert("taskId".to_owned(), json!(child_id.get()));
                let _doc = w.create_doc(
                    &spec,
                    DocumentScope::Task {
                        task_id: parent_tid,
                    },
                    Some(req_key),
                )?;
                mutate_doc_in_tx::<LiveState, _, _>(w, cid, &live_doc_spec(), |live| {
                    live.nested_tools.push(ToolSlot {
                        task_id: Some(child_id),
                        call_id: nested_call_id,
                        tool_name: target_name,
                        status: ToolSlotStatus::Pending,
                        unoffered: false,
                        output: String::new(),
                        result_entry_id: None,
                        dropped_bytes: 0,
                        dropped_lines: 0,
                        duration_ms: None,
                        diagnostics: Vec::new(),
                    });
                    Ok(())
                })?;
                spawned_ref.store(child_id.get(), std::sync::atomic::Ordering::Release);
                Ok(None)
            })
            .await
            .map_err(|e| ExtensionError::execution(e.to_string()))?;
        let child_tid = TaskId::new(spawned_slot.load(std::sync::atomic::Ordering::Acquire))
            .ok_or_else(|| ExtensionError::execution("nested child task id not recorded"))?;
        Ok(NestedToolOutcome::Handle { task_id: child_tid })
    }

    async fn run_inline_nested_tool(
        &self,
        parent_tid: TaskId,
        nested_call_id: String,
        ext_reg: &ExtensionRegistry,
        tool: Arc<dyn ToolHandler>,
        req: NestedToolRequest,
    ) -> Result<NestedToolOutcome, ExtensionError> {
        let started_ms = self.runtime.now_ms();
        let child_ctx = ScopedTaskContext::new(
            self.session.clone(),
            self.settings.clone(),
            self.runtime,
            nested_call_id,
            None,
            None,
        )
        .with_extensions(
            ext_reg.clone(),
            tool.descriptor().replay_policy == ReplayPolicy::Unsafe,
        );

        let exec_res = tool.execute(&req.arguments, &child_ctx).await;
        let duration_ms = Some(self.runtime.now_ms().saturating_sub(started_ms));
        let (content, details, is_error) = match exec_res {
            Ok(ToolExecutionOutput::Result {
                content,
                details,
                is_error,
                ..
            }) => (content, details, is_error),
            Ok(ToolExecutionOutput::Park(_)) => {
                return Err(ExtensionError::unsupported(
                    "nested tool requested park; use execute_tool with wait=false and ToolPark::Wait",
                ));
            }
            Err(err) => (err.to_string(), None, true),
        };

        let (subject, diagnostics) = extract_bounded_subject(&tool, &req.arguments, &content);
        let nested_result = NestedToolExecutionResult {
            task_id: parent_tid,
            content,
            is_error,
            details,
            subject,
            duration_ms,
            diagnostics,
        };
        let result_val = serde_json::to_value(&nested_result)?;
        let req_key = req.key;
        let req_tool = req.tool_name;
        let req_args = req.arguments;
        self.runtime
            .commit(CommitOptions::default(), move |w, _cur| {
                let mut spec = nested_call_doc_spec();
                spec.initial.insert("tool".to_owned(), json!(req_tool));
                spec.initial
                    .insert("arguments".to_owned(), JsonValue::Object(req_args));
                spec.initial.insert("result".to_owned(), result_val);
                let _doc = w.create_doc(
                    &spec,
                    DocumentScope::Task {
                        task_id: parent_tid,
                    },
                    Some(req_key),
                )?;
                Ok(None)
            })
            .await
            .map_err(|e| ExtensionError::execution(e.to_string()))?;
        Ok(NestedToolOutcome::Completed(nested_result))
    }

    async fn execute_nested_tool(
        &self,
        req: NestedToolRequest,
    ) -> Result<NestedToolOutcome, ExtensionError> {
        if req.key.is_empty() || req.key.contains('\0') {
            return Err(ExtensionError::invalid_input(
                "nested tool key must be non-empty and valid",
            ));
        }
        let Some(ref ext_reg) = self.extensions else {
            return Err(ExtensionError::unavailable(
                "nested execute_tool unavailable outside tool context",
            ));
        };
        let cid = self.runtime.conversation_id();
        let parent_tid = self.runtime.task_id();
        if let Some(cached) = self.lookup_existing_nested_call(parent_tid, &req).await? {
            return Ok(cached);
        }

        let agent: AgentState = read_doc_typed(&self.session, cid, DOC_AGENT)
            .await
            .map_err(|e| ExtensionError::execution(e.to_string()))?;
        let resolved = ext_reg.resolve_agent(&agent);

        let target_name = match &req.namespace {
            Some(ns) => {
                let qualified = format!("{ns}__{}", req.tool_name);
                if resolved.callable.contains_key(&qualified) {
                    qualified
                } else if resolved.namespaces.get(ns).is_some_and(|n| n.pending) {
                    return Err(ExtensionError::unavailable(format!(
                        "namespace `{ns}` is pending connection"
                    )));
                } else {
                    req.tool_name.clone()
                }
            }
            None => req.tool_name.clone(),
        };
        let Some(tool) = resolved.callable.get(&target_name).cloned() else {
            return Err(ExtensionError::unavailable(format!(
                "callable tool `{target_name}` not found"
            )));
        };
        let nested_call_id = format!("{}/{}", self.call_id, req.key);

        if !req.wait {
            return self
                .spawn_async_nested_tool(cid, parent_tid, target_name, nested_call_id, tool, req)
                .await;
        }
        self.run_inline_nested_tool(parent_tid, nested_call_id, ext_reg, tool, req)
            .await
    }
}

impl ToolExecutionContext for ScopedTaskContext<'_> {
    fn call_id(&self) -> &str {
        &self.call_id
    }

    fn wake(&self) -> Option<&WakeReason> {
        self.wake.as_ref()
    }

    fn checkpoint(&self) -> Option<&JsonValue> {
        self.checkpoint.as_ref()
    }

    fn is_cancelled(&self) -> bool {
        self.runtime.is_cancelled()
    }

    fn report_output(&self, chunk: String) -> BoxFuture<'_, Result<(), ExtensionError>> {
        let cid = self.runtime.conversation_id();
        let tid = self.runtime.task_id();
        let within_ms = self.settings.stream_persist_within_ms;
        Box::pin(async move {
            self.runtime
                .commit_deferred(within_ms, move |w, _cur| {
                    mutate_doc_in_tx::<LiveState, _, _>(w, cid, &live_doc_spec(), |live| {
                        for slot in &mut live.tools {
                            if slot.task_id == Some(tid) {
                                slot.output.push_str(&chunk);
                            }
                        }
                        for slot in &mut live.nested_tools {
                            if slot.task_id == Some(tid) {
                                slot.output.push_str(&chunk);
                            }
                        }
                        Ok(())
                    })
                })
                .await
                .map_err(|err| ExtensionError::execution(err.to_string()))
        })
    }

    fn create_owned_conversation(
        &self,
        agent_patch: Option<JsonObject>,
    ) -> BoxFuture<'_, Result<ConversationId, ExtensionError>> {
        let session = self.session.clone();
        let owner = ConversationOwner {
            conversation_id: self.runtime.conversation_id(),
            task_id: self.runtime.task_id(),
        };
        Box::pin(async move {
            let agent = agent_patch
                .map(|obj| serde_json::from_value::<AgentState>(JsonValue::Object(obj)))
                .transpose()
                .map_err(|err| {
                    ExtensionError::invalid_input(format!("invalid agent patch: {err}"))
                })?;
            commands::create_conversation(&session, ConversationOwnership::Task(owner), agent)
                .await
                .map_err(|err| ExtensionError::execution(err.to_string()))
        })
    }

    fn submit_input(
        &self,
        target_conversation_id: ConversationId,
        content: String,
        notify_key: Option<String>,
    ) -> BoxFuture<'_, Result<SubmissionId, ExtensionError>> {
        let session = self.session.clone();
        let settings = self.settings.clone();
        let notify = notify_key.map(|key| SubmissionNotify {
            task_id: self.runtime.task_id(),
            key,
        });
        Box::pin(async move {
            let outcome = commands::submit(
                &session,
                &settings,
                target_conversation_id,
                SubmitDraft::Input {
                    content,
                    request_id: None,
                    when_busy: WhenBusy::FollowUp,
                    when_idle: WhenIdle::Start,
                    on_abort: OnAbortPolicy::Keep,
                    entry_kind: None,
                    entry_data: None,
                    notify,
                },
            )
            .await
            .map_err(|err| ExtensionError::execution(err.to_string()))?;
            Ok(outcome.submission_id)
        })
    }

    fn task_outcomes<'a>(
        &'a self,
        ids: &'a [TaskId],
    ) -> BoxFuture<'a, Result<Vec<TaskOutcome>, ExtensionError>> {
        Box::pin(async move {
            self.runtime
                .outcomes(ids)
                .await
                .map_err(|e| ExtensionError::execution(e.to_string()))
        })
    }

    fn execute_tool(
        &self,
        req: NestedToolRequest,
    ) -> BoxFuture<'_, Result<NestedToolOutcome, ExtensionError>> {
        Box::pin(async move { self.execute_nested_tool(req).await })
    }
}

impl ExtensionTaskRuntime for ScopedTaskContext<'_> {
    fn memo_get<'a>(
        &'a self,
        name: &'a str,
    ) -> BoxFuture<'a, Result<Option<JsonValue>, ExtensionError>> {
        Box::pin(async move {
            self.runtime
                .memo_get(name)
                .await
                .map_err(|e| ExtensionError::execution(e.to_string()))
        })
    }

    fn submit_steer(&self, content: String) -> BoxFuture<'_, Result<SubmissionId, ExtensionError>> {
        let session = self.session.clone();
        let settings = self.settings.clone();
        let cid = self.runtime.conversation_id();
        Box::pin(async move {
            let outcome = commands::submit(
                &session,
                &settings,
                cid,
                SubmitDraft::Input {
                    content,
                    request_id: None,
                    when_busy: WhenBusy::Steer,
                    when_idle: WhenIdle::Start,
                    on_abort: OnAbortPolicy::Withdraw,
                    entry_kind: None,
                    entry_data: None,
                    notify: None,
                },
            )
            .await
            .map_err(|err| ExtensionError::execution(err.to_string()))?;
            Ok(outcome.submission_id)
        })
    }
}
