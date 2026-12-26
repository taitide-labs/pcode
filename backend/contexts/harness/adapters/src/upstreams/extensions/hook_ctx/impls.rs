use pcode_contracts_core::{AbortScope, EntryPageQuery, Page};
use pcode_delta::JsonValue;
use pcode_durable_engine::{
    BoxFuture, ConversationId, ConversationOwner, ConversationOwnership, EntryRecord, SubmissionId,
    TaskId, TaskOutcome, TaskRecord, TaskStatus,
};
use pcode_extension::{
    ExtensionCommitBatch, ExtensionCommitReceipt, ExtensionError, ExtensionSubmitDraft,
    ExtensionTaskRuntime, ExtensionTaskStep, NestedToolOutcome, NestedToolRequest, OutputRetain,
    OutputSkip, OutputWindow, RetainedOutput, ToolDiagnostic, ToolWrapContext,
};
use pcode_harness_domain::{LiveState, live_doc_spec};
use pcode_harness_features::automations::tool_call::truncate_output;
use pcode_harness_features::commands;
use pcode_harness_features::doc_ops::{mutate_doc_in_tx, scan_visible_entries_page};
use pcode_harness_public::AgentPatch;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use super::super::commit_batch::{convert_submit_draft, execute_commit_batch};
use super::ScopedTaskContext;

const OUTPUT_MIN_INTERVAL_MS: u64 = 100;
const OUTPUT_BYTES_PER_SECOND: usize = 65_536;

impl ToolWrapContext for ScopedTaskContext<'_> {
    fn call_id(&self) -> &str {
        &self.config.call_id
    }

    fn checkpoint(&self) -> Option<&JsonValue> {
        self.config.checkpoint.as_ref()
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
                if self.output_limits.retain == OutputRetain::Tail && !buf.text.is_empty() {
                    buf.dropped_bytes = buf.dropped_bytes.saturating_add(buf.text.len());
                    buf.dropped_lines = buf.dropped_lines.saturating_add(buf.text.lines().count());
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
        let hooks = self.extensions.all_hooks();
        Box::pin(async move {
            execute_commit_batch(
                self.runtime,
                self.extensions.task_registry(),
                hooks,
                &self.settings,
                batch,
                None,
            )
            .await
        })
    }

    fn create_owned_conversation(
        &self,
        agent_patch: Option<AgentPatch>,
    ) -> BoxFuture<'_, Result<ConversationId, ExtensionError>> {
        let session = self.session.clone();
        let hook = Arc::new(self.extensions.clone());
        let owner = ConversationOwner {
            conversation_id: self.runtime.conversation_id(),
            task_id: self.runtime.task_id(),
        };
        Box::pin(async move {
            commands::create_conversation_with_hook(
                &session,
                ConversationOwnership::Task(owner),
                agent_patch,
                Some(hook),
            )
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
        patch: AgentPatch,
    ) -> BoxFuture<'_, Result<(), ExtensionError>> {
        let session = self.session.clone();
        Box::pin(async move {
            commands::configure_agent(&session, conversation_id, patch)
                .await
                .map_err(|err| ExtensionError::execution(err.to_string()))
        })
    }

    fn conversation_entries<'a>(
        &'a self,
        conversation_id: ConversationId,
        query: &'a EntryPageQuery,
    ) -> BoxFuture<'a, Result<Page<EntryRecord>, ExtensionError>> {
        Box::pin(async move {
            scan_visible_entries_page(&self.session, conversation_id, query)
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

    fn abort_owned_task(
        &self,
        task_id: TaskId,
        reason: Option<String>,
    ) -> BoxFuture<'_, Result<(), ExtensionError>> {
        drop(reason);
        ExtensionTaskRuntime::abort_owned(self, task_id)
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
                .map_err(|err| ExtensionError::execution(err.to_string()))
        })
    }

    fn commit(
        &self,
        batch: ExtensionCommitBatch,
        next_state: Option<ExtensionTaskStep>,
    ) -> BoxFuture<'_, Result<ExtensionCommitReceipt, ExtensionError>> {
        let advances_state = next_state.is_some();
        let hooks = self.extensions.all_hooks();
        Box::pin(async move {
            let receipt = execute_commit_batch(
                self.runtime,
                self.extensions.task_registry(),
                hooks,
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
            if record.status() == TaskStatus::Terminal {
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
