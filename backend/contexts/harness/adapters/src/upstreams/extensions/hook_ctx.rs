use pcode_contracts_core::{AbortScope, CancelToken, EntryPageQuery, Page};
use pcode_delta::{JsonObject, JsonValue};
use pcode_durable_engine::{
    BoxFuture, CommitOptions, ConversationId, ConversationOwner, ConversationOwnership,
    DocumentAddress, DocumentScope, DocumentScopeKey, DocumentScopeKind, DocumentSpec, EntryId,
    EntryQuery, EntryRecord, Session, SignalSpec, SignalState, SubmissionId, TaskCreateOptions,
    TaskEnvelopeData, TaskEnvelopeState, TaskId, TaskOutcome, TaskOwnership, TaskRecord,
    TaskRuntime, TaskScheduler, TaskStatus, WakeReason, ordinary_conversation_live_tasks,
};
use pcode_extension::{
    AgentSnapshot, ExtensionCommitBatch, ExtensionCommitReceipt, ExtensionError,
    ExtensionSubmitDraft, ExtensionTaskRuntime, ExtensionTaskStep, HookContext,
    NestedToolExecutionResult, NestedToolOutcome, NestedToolRequest, OutputRetain, OutputSkip,
    OutputWindow, RetainedOutput, RunEndContext, ToolDiagnostic, ToolExecutionContext,
    ToolOutputLimits,
};
use pcode_harness_domain::{
    DOC_AGENT, DOC_NESTED_CALL, LiveState, TASK_TOOL, ToolCheckpoint, ToolSlot, ToolSlotStatus,
    live_doc_spec,
};
use pcode_harness_features::Reporter;
use pcode_harness_features::automations::tool_call::{ResolvedOutputLimits, truncate_output};
use pcode_harness_features::commands;
use pcode_harness_features::doc_ops::{mutate_doc_in_tx, read_doc_typed};
use pcode_harness_public::{AgentPatch, AgentState, HarnessSettings};
use pcode_model::ModelRouter;
use serde_json::json;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use super::ExtensionRegistry;
use super::commit_batch::{convert_submit_draft, execute_commit_batch};

const OUTPUT_MIN_INTERVAL_MS: u64 = 100;
const OUTPUT_BYTES_PER_SECOND: usize = 65_536;

fn nested_call_doc_spec() -> DocumentSpec {
    DocumentSpec {
        kind: DOC_NESTED_CALL.to_owned(),
        version: 1,
        scope_kind: DocumentScopeKind::Task,
        initial: JsonObject::new(),
        checkpoint_when: Arc::new(|_, _, info| info.deltas_since_base >= 8),
    }
}

#[derive(Default)]
struct OutputBufferState {
    text: String,
    truncated: bool,
    dropped_bytes: usize,
    dropped_lines: usize,
}

pub(crate) struct ScopedRunEndContext {
    session: Session,
    conversation_id: ConversationId,
    models: Option<ModelRouter>,
}

impl ScopedRunEndContext {
    pub(crate) const fn new(
        session: Session,
        conversation_id: ConversationId,
        models: Option<ModelRouter>,
    ) -> Self {
        Self {
            session,
            conversation_id,
            models,
        }
    }
}

impl RunEndContext for ScopedRunEndContext {
    fn conversation_id(&self) -> ConversationId {
        self.conversation_id
    }

    fn now_ms(&self) -> u64 {
        self.session.clock().now_ms()
    }

    fn snapshot_doc<'a>(
        &'a self,
        address: &'a DocumentAddress,
    ) -> BoxFuture<'a, Result<Option<Arc<JsonObject>>, ExtensionError>> {
        Box::pin(async move {
            self.session
                .snapshot_doc(address)
                .await
                .map_err(|err| ExtensionError::execution(err.to_string()))
        })
    }

    fn get_entry(
        &self,
        entry_id: EntryId,
    ) -> BoxFuture<'_, Result<Option<EntryRecord>, ExtensionError>> {
        Box::pin(async move {
            self.session
                .get_entry(entry_id)
                .await
                .map_err(|err| ExtensionError::execution(err.to_string()))
        })
    }

    fn list_entries<'a>(
        &'a self,
        query: &'a EntryPageQuery,
    ) -> BoxFuture<'a, Result<Page<EntryRecord>, ExtensionError>> {
        let entry_query = EntryQuery {
            conversation_id: self.conversation_id,
            min_entry_id: query.min_entry_id,
            max_entry_id: query.max_entry_id,
            order: query.order,
        };
        let limit = query.limit;
        let cursor = query.cursor;
        Box::pin(async move {
            self.session
                .scan_entries(&entry_query, limit, cursor)
                .await
                .map_err(|err| ExtensionError::execution(err.to_string()))
        })
    }

    fn models(&self) -> Option<ModelRouter> {
        self.models.clone()
    }
}

pub(crate) struct ScopedContextConfig {
    pub(crate) call_id: String,
    pub(crate) wake: Option<WakeReason>,
    pub(crate) checkpoint: Option<JsonValue>,
    pub(crate) caller_is_unsafe: bool,
    pub(crate) allow_nested_tools: bool,
    pub(crate) output_limits: Option<ToolOutputLimits>,
    pub(crate) progress: bool,
    pub(crate) extension_name: Option<String>,
}

impl Default for ScopedContextConfig {
    fn default() -> Self {
        Self {
            call_id: String::new(),
            wake: None,
            checkpoint: None,
            caller_is_unsafe: true,
            allow_nested_tools: false,
            output_limits: None,
            progress: true,
            extension_name: None,
        }
    }
}

pub(crate) struct ScopedTaskContext<'a> {
    session: Session,
    settings: HarnessSettings,
    extensions: ExtensionRegistry,
    reporter: Reporter,
    models: Option<ModelRouter>,
    runtime: &'a TaskRuntime,
    config: ScopedContextConfig,
    output_limits: ResolvedOutputLimits,
    output_buffer: Mutex<OutputBufferState>,
    nested_seq: AtomicU64,
    committed_state: AtomicBool,
}

impl<'a> ScopedTaskContext<'a> {
    pub(crate) fn new(
        session: Session,
        settings: HarnessSettings,
        extensions: ExtensionRegistry,
        reporter: Reporter,
        models: Option<ModelRouter>,
        runtime: &'a TaskRuntime,
        config: ScopedContextConfig,
    ) -> Self {
        let output_limits = match config.output_limits {
            Some(limits) => ResolvedOutputLimits {
                max_bytes: limits
                    .max_bytes
                    .unwrap_or_else(|| ResolvedOutputLimits::default().max_bytes),
                max_lines: limits
                    .max_lines
                    .unwrap_or_else(|| ResolvedOutputLimits::default().max_lines),
                retain: limits.retain,
            },
            None => ResolvedOutputLimits::default(),
        };
        Self {
            session,
            settings,
            extensions,
            reporter,
            models,
            runtime,
            config,
            output_limits,
            output_buffer: Mutex::new(OutputBufferState::default()),
            nested_seq: AtomicU64::new(0),
            committed_state: AtomicBool::new(false),
        }
    }

    pub(crate) fn has_committed_state(&self) -> bool {
        self.committed_state.load(Ordering::Acquire)
    }

    fn require_scheduler(&self) -> Result<TaskScheduler, ExtensionError> {
        self.extensions
            .scheduler()
            .ok_or_else(|| ExtensionError::unavailable("task scheduler not attached"))
    }

    async fn wait_for_task_cancellable(
        &self,
        task_id: TaskId,
    ) -> Result<TaskOutcome, ExtensionError> {
        let scheduler = self.require_scheduler()?;
        let cancel = self.runtime.cancel_token();
        if cancel.is_cancelled() {
            return Err(ExtensionError::execution(
                "task cancelled while waiting for child task",
            ));
        }

        if let Some(record) = self
            .session
            .get_task_published(task_id)
            .await
            .map_err(|err| ExtensionError::execution(err.to_string()))?
        {
            let env = TaskEnvelopeData::from_record(&record)
                .map_err(|err| ExtensionError::execution(err.to_string()))?;
            if let TaskEnvelopeState::Terminal { outcome } = env.state {
                return Ok(outcome);
            }
        } else {
            return Err(ExtensionError::unavailable(format!(
                "task {} not found",
                task_id.get()
            )));
        }

        if scheduler.is_running() {
            let fut = scheduler.wait_for_task(task_id);
            return tokio::select! {
                biased;
                () = cancel.cancelled() => Err(ExtensionError::execution(
                    "task cancelled while waiting for child task",
                )),
                res = fut => res.map_err(|err| ExtensionError::execution(err.to_string())),
            };
        }

        loop {
            if cancel.is_cancelled() {
                return Err(ExtensionError::execution(
                    "task cancelled while waiting for child task",
                ));
            }
            let progressed = scheduler
                .step_once()
                .await
                .map_err(|err| ExtensionError::execution(err.to_string()))?;
            if let Some(record) = self
                .session
                .get_task_published(task_id)
                .await
                .map_err(|err| ExtensionError::execution(err.to_string()))?
            {
                let env = TaskEnvelopeData::from_record(&record)
                    .map_err(|err| ExtensionError::execution(err.to_string()))?;
                if let TaskEnvelopeState::Terminal { outcome } = env.state {
                    return Ok(outcome);
                }
            }
            if !progressed {
                return Err(ExtensionError::unsupported(
                    "child task parked while parent awaited it in single-step mode; use wait=false + ToolPark::Wait or run with Harness::resume()",
                ));
            }
        }
    }

    async fn wait_for_conversation_idle_cancellable(
        &self,
        conversation_id: ConversationId,
    ) -> Result<(), ExtensionError> {
        let scheduler = self.require_scheduler()?;
        let cancel = self.runtime.cancel_token();
        if cancel.is_cancelled() {
            return Err(ExtensionError::execution(
                "task cancelled while waiting for conversation idle",
            ));
        }

        if scheduler.is_running() {
            let fut = commands::wait_for_conversation_idle(
                &scheduler,
                conversation_id,
                AbortScope::ForegroundOnly,
            );
            return tokio::select! {
                biased;
                () = cancel.cancelled() => Err(ExtensionError::execution(
                    "task cancelled while waiting for conversation idle",
                )),
                res = fut => res.map_err(|err| ExtensionError::execution(err.to_string())),
            };
        }

        loop {
            if cancel.is_cancelled() {
                return Err(ExtensionError::execution(
                    "task cancelled while waiting for conversation idle",
                ));
            }
            let tasks = self
                .session
                .scan_all_tasks()
                .await
                .map_err(|err| ExtensionError::execution(err.to_string()))?;
            let convs = self
                .session
                .scan_all_conversations()
                .await
                .map_err(|err| ExtensionError::execution(err.to_string()))?;
            if ordinary_conversation_live_tasks(conversation_id, false, &tasks, &convs).is_empty() {
                return Ok(());
            }
            let progressed = scheduler
                .step_once()
                .await
                .map_err(|err| ExtensionError::execution(err.to_string()))?;
            if !progressed {
                let tasks_after = self
                    .session
                    .scan_all_tasks()
                    .await
                    .map_err(|err| ExtensionError::execution(err.to_string()))?;
                let convs_after = self
                    .session
                    .scan_all_conversations()
                    .await
                    .map_err(|err| ExtensionError::execution(err.to_string()))?;
                if ordinary_conversation_live_tasks(
                    conversation_id,
                    false,
                    &tasks_after,
                    &convs_after,
                )
                .is_empty()
                {
                    return Ok(());
                }
                return Err(ExtensionError::unsupported(
                    "conversation tasks parked while waiting for idle in single-step mode",
                ));
            }
        }
    }

    fn resolve_nested_key(&self, requested: Option<&str>) -> Result<String, ExtensionError> {
        if let Some(key) = requested {
            if key.is_empty() || key.contains('\0') {
                return Err(ExtensionError::invalid_input(
                    "nested tool key must be non-empty and contain no NUL byte",
                ));
            }
            Ok(key.to_owned())
        } else {
            if self.config.wake.is_some() {
                return Err(ExtensionError::invalid_input(
                    "nested tool call after wake requires an explicit `key`",
                ));
            }
            let seq = self
                .nested_seq
                .fetch_add(1, Ordering::Relaxed)
                .saturating_add(1);
            Ok(format!("call-{seq}"))
        }
    }

    async fn lookup_existing_nested_call(
        &self,
        parent_tid: TaskId,
        key: &str,
        req: &NestedToolRequest,
    ) -> Result<Option<NestedToolOutcome>, ExtensionError> {
        let nested_addr = DocumentAddress {
            kind: DOC_NESTED_CALL.to_owned(),
            scope: DocumentScopeKey::Task(parent_tid),
            key: Some(key.to_owned()),
        };
        let Some(existing) = self
            .runtime
            .snapshot_doc(&nested_addr)
            .await
            .map_err(|err| ExtensionError::execution(err.to_string()))?
        else {
            return Ok(None);
        };
        if existing.get("kind").and_then(JsonValue::as_str) == Some("task") {
            return Err(ExtensionError::invalid_input(format!(
                "nested call key `{key}` was already used by a keyed task"
            )));
        }
        let saved_name = existing
            .get("tool")
            .and_then(JsonValue::as_str)
            .unwrap_or("");
        let saved_args = existing.get("arguments").and_then(JsonValue::as_object);
        let saved_ns = existing.get("namespace").and_then(JsonValue::as_str);
        if saved_name != req.tool_name
            || saved_args != Some(&req.arguments)
            || saved_ns != req.namespace.as_deref()
        {
            return Err(ExtensionError::invalid_input(format!(
                "nested call key `{key}` reused with mismatched tool, namespace, or arguments"
            )));
        }
        if let Some(res_val) = existing.get("result")
            && let Ok(parsed) = serde_json::from_value::<NestedToolExecutionResult>(res_val.clone())
        {
            return Ok(Some(NestedToolOutcome::Completed(Box::new(parsed))));
        }
        if let Some(tid_raw) = existing.get("taskId").and_then(JsonValue::as_u64)
            && let Some(tid) = TaskId::new(tid_raw)
        {
            if req.wait {
                return self.await_nested_result(parent_tid, tid, key).await;
            }
            return Ok(Some(NestedToolOutcome::Handle { task_id: tid }));
        }
        Ok(None)
    }

    async fn await_nested_result(
        &self,
        parent_tid: TaskId,
        child_tid: TaskId,
        key: &str,
    ) -> Result<Option<NestedToolOutcome>, ExtensionError> {
        let outcome = self.wait_for_task_cancellable(child_tid).await?;
        let nested_addr = DocumentAddress {
            kind: DOC_NESTED_CALL.to_owned(),
            scope: DocumentScopeKey::Task(parent_tid),
            key: Some(key.to_owned()),
        };
        if let Some(doc) = self
            .runtime
            .snapshot_doc(&nested_addr)
            .await
            .map_err(|err| ExtensionError::execution(err.to_string()))?
            && let Some(res_val) = doc.get("result")
            && let Ok(parsed) = serde_json::from_value::<NestedToolExecutionResult>(res_val.clone())
        {
            return Ok(Some(NestedToolOutcome::Completed(Box::new(parsed))));
        }

        let fallback_msg = match outcome {
            TaskOutcome::Completed { result } => {
                if let Ok(parsed) = serde_json::from_value::<NestedToolExecutionResult>(result) {
                    return Ok(Some(NestedToolOutcome::Completed(Box::new(parsed))));
                }
                "nested tool completed without writing nested-call result".to_owned()
            }
            TaskOutcome::Failed { error, result } => {
                if let Some(val) = result
                    && let Ok(parsed) = serde_json::from_value::<NestedToolExecutionResult>(val)
                {
                    return Ok(Some(NestedToolOutcome::Completed(Box::new(parsed))));
                }
                error.message
            }
            TaskOutcome::Aborted { reason, result } => {
                if let Some(val) = result
                    && let Ok(parsed) = serde_json::from_value::<NestedToolExecutionResult>(val)
                {
                    return Ok(Some(NestedToolOutcome::Completed(Box::new(parsed))));
                }
                reason.unwrap_or_else(|| "nested tool aborted".to_owned())
            }
            TaskOutcome::Orphaned { reason } => reason,
            TaskOutcome::Faulted { error } => error.message,
            _ => "nested tool ended unexpectedly".to_owned(),
        };

        Ok(Some(NestedToolOutcome::Completed(Box::new(
            NestedToolExecutionResult {
                task_id: child_tid,
                structured: false,
                structured_output: None,
                is_error: true,
                details: None,
                diagnostics: vec![ToolDiagnostic::error(
                    fallback_msg,
                    Some("nested_task_failed".to_owned()),
                )],
                usage: None,
                subject: None,
                duration_ms: None,
            },
        ))))
    }

    async fn enqueue_nested_tool(
        &self,
        cid: ConversationId,
        parent_tid: TaskId,
        key: String,
        req: NestedToolRequest,
    ) -> Result<TaskId, ExtensionError> {
        let abandon = self.config.caller_is_unsafe;
        let progress = req.progress.unwrap_or(true);
        let parent_call_id = self.config.call_id.clone();
        let nested_call_id = format!("{parent_call_id}/{key}");
        let req_tool = req.tool_name;
        let req_args = req.arguments;
        let req_ns = req.namespace;
        let spawned_slot = Arc::new(AtomicU64::new(0));
        let spawned_ref = Arc::clone(&spawned_slot);

        self.runtime
            .commit(CommitOptions::default(), move |w, _cur| {
                let cp = ToolCheckpoint::Call.to_json()?;
                let mut task_input = json!({
                    "nested": true,
                    "callId": nested_call_id,
                    "tool": req_tool,
                    "arguments": req_args,
                    "parentTaskId": parent_tid.get(),
                    "parentCallId": parent_call_id,
                    "nestedKey": key,
                    "progress": progress,
                });
                if let Some(ref ns) = req_ns
                    && let Some(obj) = task_input.as_object_mut()
                {
                    obj.insert("namespace".to_owned(), json!(ns));
                }
                let child_id = w.create_task(
                    TASK_TOOL,
                    5,
                    task_input,
                    cp,
                    &TaskCreateOptions {
                        ownership: TaskOwnership::Task(parent_tid),
                        conversation_id: cid,
                        background: false,
                        abandon_on_restart: abandon,
                    },
                )?;
                let mut spec = nested_call_doc_spec();
                spec.initial.insert("kind".to_owned(), json!("nested"));
                spec.initial.insert("tool".to_owned(), json!(req_tool));
                spec.initial
                    .insert("arguments".to_owned(), JsonValue::Object(req_args));
                if let Some(ns) = req_ns {
                    spec.initial.insert("namespace".to_owned(), json!(ns));
                }
                spec.initial
                    .insert("taskId".to_owned(), json!(child_id.get()));
                let _doc = w.create_doc(
                    &spec,
                    DocumentScope::Task {
                        task_id: parent_tid,
                    },
                    Some(key),
                )?;
                if progress {
                    mutate_doc_in_tx::<LiveState, _, _>(w, cid, &live_doc_spec(), |live| {
                        live.nested_tools.push(ToolSlot {
                            task_id: Some(child_id),
                            call_id: nested_call_id,
                            tool_name: req_tool,
                            status: ToolSlotStatus::Pending,
                            unoffered: false,
                            output: String::new(),
                            details: None,
                            result_entry_id: None,
                            dropped_bytes: 0,
                            dropped_lines: 0,
                            duration_ms: None,
                            diagnostics: Vec::new(),
                        });
                        Ok(())
                    })?;
                }
                spawned_ref.store(child_id.get(), Ordering::Release);
                Ok(None)
            })
            .await
            .map_err(|err| ExtensionError::execution(err.to_string()))?;

        TaskId::new(spawned_slot.load(Ordering::Acquire))
            .ok_or_else(|| ExtensionError::execution("nested child task id not recorded"))
    }

    async fn execute_nested_tool(
        &self,
        req: NestedToolRequest,
    ) -> Result<NestedToolOutcome, ExtensionError> {
        if !self.config.allow_nested_tools {
            return Err(ExtensionError::unavailable(
                "nested execute_tool unavailable outside tool context",
            ));
        }
        let key = self.resolve_nested_key(req.key.as_deref())?;
        let cid = self.runtime.conversation_id();
        let parent_tid = self.runtime.task_id();
        if let Some(cached) = self
            .lookup_existing_nested_call(parent_tid, &key, &req)
            .await?
        {
            return Ok(cached);
        }

        let wait = req.wait;
        let child_tid = self
            .enqueue_nested_tool(cid, parent_tid, key.clone(), req)
            .await?;

        if !wait {
            return Ok(NestedToolOutcome::Handle { task_id: child_tid });
        }

        self.await_nested_result(parent_tid, child_tid, &key)
            .await?
            .ok_or_else(|| ExtensionError::execution("nested tool finished without outcome"))
    }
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
                .map_err(|err| ExtensionError::execution(err.to_string()))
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
                .map_err(|err| ExtensionError::execution(err.to_string()))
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
                .map_err(|err| ExtensionError::execution(err.to_string()))
        })
    }

    fn get_entry(
        &self,
        entry_id: EntryId,
    ) -> BoxFuture<'_, Result<Option<EntryRecord>, ExtensionError>> {
        Box::pin(async move {
            self.session
                .get_entry(entry_id)
                .await
                .map_err(|err| ExtensionError::execution(err.to_string()))
        })
    }

    fn list_entries<'a>(
        &'a self,
        query: &'a EntryPageQuery,
    ) -> BoxFuture<'a, Result<Page<EntryRecord>, ExtensionError>> {
        let entry_query = EntryQuery {
            conversation_id: self.runtime.conversation_id(),
            min_entry_id: query.min_entry_id,
            max_entry_id: query.max_entry_id,
            order: query.order,
        };
        let limit = query.limit;
        let cursor = query.cursor;
        Box::pin(async move {
            self.session
                .scan_entries(&entry_query, limit, cursor)
                .await
                .map_err(|err| ExtensionError::execution(err.to_string()))
        })
    }

    fn agent_snapshot(&self) -> BoxFuture<'_, Result<AgentSnapshot, ExtensionError>> {
        let cid = self.runtime.conversation_id();
        Box::pin(async move {
            let agent: AgentState = read_doc_typed(&self.session, cid, DOC_AGENT)
                .await
                .map_err(|err| ExtensionError::execution(err.to_string()))?;
            let resolved = self.extensions.resolve_agent(&agent);
            let effective_model = agent
                .model
                .clone()
                .or_else(|| Some(self.settings.default_model.clone()));
            Ok(resolved.to_agent_snapshot(&agent, effective_model))
        })
    }

    fn models(&self) -> Option<ModelRouter> {
        self.models.clone()
    }
}

impl ToolExecutionContext for ScopedTaskContext<'_> {
    fn call_id(&self) -> &str {
        &self.config.call_id
    }

    fn wake(&self) -> Option<&WakeReason> {
        self.config.wake.as_ref()
    }

    fn checkpoint(&self) -> Option<&JsonValue> {
        self.config.checkpoint.as_ref()
    }

    fn cancel_token(&self) -> CancelToken {
        self.runtime.cancel_token()
    }

    fn is_cancelled(&self) -> bool {
        self.runtime.is_cancelled()
    }

    fn output_window(&self) -> Option<OutputWindow> {
        if self.output_limits.retain == OutputRetain::Head {
            return None;
        }
        Some(OutputWindow {
            max_bytes: self.output_limits.max_bytes,
            max_lines: self.output_limits.max_lines,
            min_interval_ms: OUTPUT_MIN_INTERVAL_MS,
            bytes_per_second: OUTPUT_BYTES_PER_SECOND,
        })
    }

    fn report_output(
        &self,
        chunk: String,
        skipped: Option<OutputSkip>,
    ) -> BoxFuture<'_, Result<(), ExtensionError>> {
        let (snapshot_text, dropped_bytes, dropped_lines) = {
            let Ok(mut buf) = self.output_buffer.lock() else {
                return Box::pin(async {
                    Err(ExtensionError::execution("output buffer lock poisoned"))
                });
            };
            if let Some(skip) = skipped
                && (skip.bytes > 0 || skip.lines > 0)
            {
                buf.truncated = true;
                buf.dropped_bytes = buf.dropped_bytes.saturating_add(skip.bytes);
                buf.dropped_lines = buf.dropped_lines.saturating_add(skip.lines);
                if self.output_limits.retain == OutputRetain::Tail {
                    buf.text.clear();
                }
            }
            buf.text.push_str(&chunk);
            let truncated = truncate_output(&buf.text, self.output_limits);
            if truncated.dropped_bytes > 0 || truncated.dropped_lines > 0 {
                buf.text = truncated.text;
                buf.truncated = true;
                buf.dropped_bytes = buf.dropped_bytes.saturating_add(truncated.dropped_bytes);
                buf.dropped_lines = buf.dropped_lines.saturating_add(truncated.dropped_lines);
            }
            (buf.text.clone(), buf.dropped_bytes, buf.dropped_lines)
        };

        if !self.config.progress {
            return Box::pin(async { Ok(()) });
        }

        let cid = self.runtime.conversation_id();
        let tid = self.runtime.task_id();
        let within_ms = self.settings.stream_persist_within_ms;
        Box::pin(async move {
            self.runtime
                .commit_deferred(within_ms, move |w, _cur| {
                    mutate_doc_in_tx::<LiveState, _, _>(w, cid, &live_doc_spec(), |live| {
                        for slot in live.tools.iter_mut().chain(live.nested_tools.iter_mut()) {
                            if slot.task_id == Some(tid) {
                                slot.output.clone_from(&snapshot_text);
                                slot.dropped_bytes = dropped_bytes;
                                slot.dropped_lines = dropped_lines;
                            }
                        }
                        Ok(())
                    })
                })
                .await
                .map_err(|err| ExtensionError::execution(err.to_string()))
        })
    }

    fn retained_output(&self) -> RetainedOutput {
        self.output_buffer.lock().map_or_else(
            |_| RetainedOutput::default(),
            |buf| RetainedOutput {
                text: buf.text.clone(),
                truncated: buf.truncated,
            },
        )
    }

    fn report_details(&self, value: JsonValue) -> BoxFuture<'_, Result<(), ExtensionError>> {
        if !self.config.progress {
            return Box::pin(async { Ok(()) });
        }
        let cid = self.runtime.conversation_id();
        let tid = self.runtime.task_id();
        let within_ms = self.settings.stream_persist_within_ms;
        Box::pin(async move {
            self.runtime
                .commit_deferred(within_ms, move |w, _cur| {
                    mutate_doc_in_tx::<LiveState, _, _>(w, cid, &live_doc_spec(), |live| {
                        for slot in live.tools.iter_mut().chain(live.nested_tools.iter_mut()) {
                            if slot.task_id == Some(tid) {
                                slot.details = Some(value.clone());
                            }
                        }
                        Ok(())
                    })
                })
                .await
                .map_err(|err| ExtensionError::execution(err.to_string()))
        })
    }

    fn record_diagnostic(
        &self,
        diagnostic: ToolDiagnostic,
    ) -> BoxFuture<'_, Result<(), ExtensionError>> {
        let encoded = match serde_json::to_value(diagnostic) {
            Ok(val) => val,
            Err(err) => {
                return Box::pin(
                    async move { Err(ExtensionError::invalid_input(err.to_string())) },
                );
            }
        };
        if !self.config.progress {
            return Box::pin(async { Ok(()) });
        }
        let cid = self.runtime.conversation_id();
        let tid = self.runtime.task_id();
        let within_ms = self.settings.stream_persist_within_ms;
        Box::pin(async move {
            self.runtime
                .commit_deferred(within_ms, move |w, _cur| {
                    mutate_doc_in_tx::<LiveState, _, _>(w, cid, &live_doc_spec(), |live| {
                        for slot in live.tools.iter_mut().chain(live.nested_tools.iter_mut()) {
                            if slot.task_id == Some(tid) {
                                slot.diagnostics.push(encoded.clone());
                            }
                        }
                        Ok(())
                    })
                })
                .await
                .map_err(|err| ExtensionError::execution(err.to_string()))
        })
    }

    fn commit_batch(
        &self,
        batch: ExtensionCommitBatch,
    ) -> BoxFuture<'_, Result<ExtensionCommitReceipt, ExtensionError>> {
        Box::pin(async move {
            execute_commit_batch(
                self.runtime,
                self.extensions.task_registry(),
                &self.settings,
                batch,
                None,
            )
            .await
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
            let patch = agent_patch
                .map(|obj| serde_json::from_value::<AgentPatch>(JsonValue::Object(obj)))
                .transpose()
                .map_err(|err| {
                    ExtensionError::invalid_input(format!("invalid agent patch: {err}"))
                })?;
            commands::create_conversation(&session, ConversationOwnership::Task(owner), patch)
                .await
                .map_err(|err| ExtensionError::execution(err.to_string()))
        })
    }

    fn submit(
        &self,
        conversation_id: ConversationId,
        draft: ExtensionSubmitDraft,
    ) -> BoxFuture<'_, Result<SubmissionId, ExtensionError>> {
        let session = self.session.clone();
        let settings = self.settings.clone();
        Box::pin(async move {
            let submit_draft = convert_submit_draft(draft)?;
            let outcome = commands::submit(&session, &settings, conversation_id, submit_draft)
                .await
                .map_err(|err| ExtensionError::execution(err.to_string()))?;
            Ok(outcome.submission_id)
        })
    }

    fn abort_conversation(
        &self,
        conversation_id: ConversationId,
        scope: AbortScope,
    ) -> BoxFuture<'_, Result<(), ExtensionError>> {
        Box::pin(async move {
            let scheduler = self.require_scheduler()?;
            let _res = commands::abort_conversation(&scheduler, conversation_id, scope)
                .await
                .map_err(|err| ExtensionError::execution(err.to_string()))?;
            Ok(())
        })
    }

    fn wait_for_idle(
        &self,
        conversation_id: ConversationId,
    ) -> BoxFuture<'_, Result<(), ExtensionError>> {
        Box::pin(async move {
            self.wait_for_conversation_idle_cancellable(conversation_id)
                .await
        })
    }

    fn configure_agent(
        &self,
        conversation_id: ConversationId,
        patch: JsonObject,
    ) -> BoxFuture<'_, Result<(), ExtensionError>> {
        let session = self.session.clone();
        Box::pin(async move {
            let parsed: AgentPatch =
                serde_json::from_value(JsonValue::Object(patch)).map_err(|err| {
                    ExtensionError::invalid_input(format!("invalid agent patch: {err}"))
                })?;
            commands::configure_agent(&session, conversation_id, parsed)
                .await
                .map_err(|err| ExtensionError::execution(err.to_string()))
        })
    }

    fn conversation_entries<'a>(
        &'a self,
        conversation_id: ConversationId,
        query: &'a EntryPageQuery,
    ) -> BoxFuture<'a, Result<Page<EntryRecord>, ExtensionError>> {
        let entry_query = EntryQuery {
            conversation_id,
            min_entry_id: query.min_entry_id,
            max_entry_id: query.max_entry_id,
            order: query.order,
        };
        let limit = query.limit;
        let cursor = query.cursor;
        Box::pin(async move {
            self.session
                .scan_entries(&entry_query, limit, cursor)
                .await
                .map_err(|err| ExtensionError::execution(err.to_string()))
        })
    }

    fn get_task(
        &self,
        task_id: TaskId,
    ) -> BoxFuture<'_, Result<Option<TaskRecord>, ExtensionError>> {
        Box::pin(async move {
            self.runtime
                .get_task(task_id)
                .await
                .map_err(|err| ExtensionError::execution(err.to_string()))
        })
    }

    fn wait_for_task(&self, task_id: TaskId) -> BoxFuture<'_, Result<TaskOutcome, ExtensionError>> {
        Box::pin(async move { self.wait_for_task_cancellable(task_id).await })
    }

    fn task_outcomes<'a>(
        &'a self,
        ids: &'a [TaskId],
    ) -> BoxFuture<'a, Result<Vec<TaskOutcome>, ExtensionError>> {
        Box::pin(async move {
            self.runtime
                .outcomes(ids)
                .await
                .map_err(|err| ExtensionError::execution(err.to_string()))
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
    fn cancel_token(&self) -> CancelToken {
        self.runtime.cancel_token()
    }

    fn is_cancelled(&self) -> bool {
        self.runtime.is_cancelled()
    }

    fn memo_get<'a>(
        &'a self,
        name: &'a str,
    ) -> BoxFuture<'a, Result<Option<JsonValue>, ExtensionError>> {
        Box::pin(async move {
            self.runtime
                .memo_get(name)
                .await
                .map_err(|err| ExtensionError::execution(err.to_string()))
        })
    }

    fn commit(
        &self,
        batch: ExtensionCommitBatch,
        next_state: Option<ExtensionTaskStep>,
    ) -> BoxFuture<'_, Result<ExtensionCommitReceipt, ExtensionError>> {
        let advances_state = next_state.is_some();
        Box::pin(async move {
            let receipt = execute_commit_batch(
                self.runtime,
                self.extensions.task_registry(),
                &self.settings,
                batch,
                next_state,
            )
            .await?;
            if advances_state {
                self.committed_state.store(true, Ordering::Release);
            }
            Ok(receipt)
        })
    }

    fn outcomes<'a>(
        &'a self,
        ids: &'a [TaskId],
    ) -> BoxFuture<'a, Result<Vec<TaskOutcome>, ExtensionError>> {
        Box::pin(async move {
            self.runtime
                .outcomes(ids)
                .await
                .map_err(|err| ExtensionError::execution(err.to_string()))
        })
    }

    fn abort_owned(&self, task_id: TaskId) -> BoxFuture<'_, Result<(), ExtensionError>> {
        let self_tid = self.runtime.task_id();
        Box::pin(async move {
            let Some(record) = self
                .runtime
                .get_task(task_id)
                .await
                .map_err(|err| ExtensionError::execution(err.to_string()))?
            else {
                return Err(ExtensionError::unavailable(format!(
                    "task {} not found",
                    task_id.get()
                )));
            };
            if record.owner_task_id != Some(self_tid) {
                return Err(ExtensionError::invalid_input(format!(
                    "task {} is not owned by task {}",
                    task_id.get(),
                    self_tid.get()
                )));
            }
            if record.status == TaskStatus::Terminal {
                return Ok(());
            }
            let scheduler = self.require_scheduler()?;
            let _res = scheduler
                .abort_task(task_id)
                .await
                .map_err(|err| ExtensionError::execution(err.to_string()))?;
            Ok(())
        })
    }

    fn get_task(
        &self,
        task_id: TaskId,
    ) -> BoxFuture<'_, Result<Option<TaskRecord>, ExtensionError>> {
        Box::pin(async move {
            self.runtime
                .get_task(task_id)
                .await
                .map_err(|err| ExtensionError::execution(err.to_string()))
        })
    }

    fn wait_for_task(&self, task_id: TaskId) -> BoxFuture<'_, Result<TaskOutcome, ExtensionError>> {
        Box::pin(async move { self.wait_for_task_cancellable(task_id).await })
    }

    fn report_error(&self, message: String) {
        self.reporter.emit_task_error(
            Some(self.runtime.conversation_id()),
            Some(self.runtime.task_id()),
            self.config.extension_name.clone(),
            message,
        );
    }
}
