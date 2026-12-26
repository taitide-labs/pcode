use pcode_delta::{JsonObject, JsonValue};
use pcode_durable_engine::{
    CommitOptions, ConversationId, DocumentAddress, DocumentScope, DocumentScopeKey,
    DocumentScopeKind, DocumentSpec, TaskCreateOptions, TaskId, TaskOutcome, TaskOwnership,
};
use pcode_extension::{
    ExtensionError, NestedToolExecutionResult, NestedToolOutcome, NestedToolRequest, ToolDiagnostic,
};
use pcode_harness_domain::{DOC_NESTED_CALL, TASK_TOOL, ToolCheckpoint, ToolSlot, ToolSlotStatus};
use pcode_harness_domain::{LiveState, live_doc_spec};
use pcode_harness_features::doc_ops::mutate_doc_in_tx;
use serde_json::json;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use super::ScopedTaskContext;

fn nested_call_doc_spec() -> DocumentSpec {
    DocumentSpec {
        kind: DOC_NESTED_CALL.to_owned(),
        version: 1,
        scope_kind: DocumentScopeKind::Task,
        initial: JsonObject::new(),
        checkpoint_when: Arc::new(|_, _, info| info.deltas_since_base >= 8),
    }
}

fn nested_call_addr(parent_tid: TaskId, key: &str) -> Result<DocumentAddress, ExtensionError> {
    DocumentAddress::try_new(
        DOC_NESTED_CALL,
        DocumentScopeKey::Task(parent_tid),
        Some(key.into()),
    )
    .map_err(|err| ExtensionError::invalid_input(err.to_string()))
}

fn fallback_nested_result(child_tid: TaskId, outcome: TaskOutcome) -> NestedToolOutcome {
    let fallback_msg = match outcome {
        TaskOutcome::Completed { result } => {
            if let Ok(parsed) = serde_json::from_value::<NestedToolExecutionResult>(result) {
                return NestedToolOutcome::Completed(Box::new(parsed));
            }
            "nested tool completed without writing nested-call result".to_owned()
        }
        TaskOutcome::Failed { error, result } => {
            if let Some(val) = result
                && let Ok(parsed) = serde_json::from_value::<NestedToolExecutionResult>(val)
            {
                return NestedToolOutcome::Completed(Box::new(parsed));
            }
            error.message
        }
        TaskOutcome::Aborted { reason, result } => {
            if let Some(val) = result
                && let Ok(parsed) = serde_json::from_value::<NestedToolExecutionResult>(val)
            {
                return NestedToolOutcome::Completed(Box::new(parsed));
            }
            reason.unwrap_or_else(|| "nested tool aborted".to_owned())
        }
        TaskOutcome::Orphaned { reason } => reason,
        TaskOutcome::Faulted { error } => error.message,
        _ => "nested tool ended unexpectedly".to_owned(),
    };

    NestedToolOutcome::Completed(Box::new(NestedToolExecutionResult {
        task_id: child_tid,
        structured: false,
        structured_output: None,
        is_error: true,
        error_text: Some(fallback_msg.clone()),
        details: None,
        diagnostics: vec![ToolDiagnostic::error(
            fallback_msg,
            Some("nested_task_failed".to_owned()),
        )],
        usage: None,
        subject: None,
        duration_ms: None,
    }))
}

impl ScopedTaskContext<'_> {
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
        let addr = nested_call_addr(parent_tid, key)?;
        let Some(existing) = self
            .runtime
            .snapshot_doc(&addr)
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
        let addr = nested_call_addr(parent_tid, key)?;
        if let Some(doc) = self
            .runtime
            .snapshot_doc(&addr)
            .await
            .map_err(|err| ExtensionError::execution(err.to_string()))?
            && let Some(res_val) = doc.get("result")
            && let Ok(parsed) = serde_json::from_value::<NestedToolExecutionResult>(res_val.clone())
        {
            return Ok(Some(NestedToolOutcome::Completed(Box::new(parsed))));
        }
        Ok(Some(fallback_nested_result(child_tid, outcome)))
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
                let cp = ToolCheckpoint::call_initial().to_json()?;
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

    pub(super) async fn execute_nested_tool(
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
