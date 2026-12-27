mod impls;
mod nested;

use pcode_contracts_core::{AbortScope, CancelToken, EntryPageQuery, Page};
use pcode_delta::{JsonObject, JsonValue};
use pcode_durable_engine::{
    BoxFuture, ConversationId, DocumentAddress, EntryId, EntryRecord, Session, SignalSpec,
    SignalState, TaskEnvelopeState, TaskId, TaskOutcome, TaskRuntime, TaskScheduler, WakeReason,
    ordinary_conversation_live_tasks,
};
use pcode_extension::{
    AgentSnapshot, ExtensionError, HookContext, RunEndContext, ToolOutputLimits,
};
use pcode_harness_domain::DOC_AGENT;
use pcode_harness_features::Reporter;
use pcode_harness_features::automations::tool_call::ResolvedOutputLimits;
use pcode_harness_features::commands;
use pcode_harness_features::doc_ops::{read_doc_typed, scan_visible_entries_page};
use pcode_harness_public::{AgentState, HarnessSettings};
use pcode_model::ModelRouter;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use super::ExtensionRegistry;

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
        Box::pin(async move {
            scan_visible_entries_page(&self.session, self.conversation_id, query)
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
    pub(crate) is_root_conversation: Option<bool>,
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
            is_root_conversation: None,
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
            if let TaskEnvelopeState::Terminal { outcome } = record.envelope {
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

        self.step_wait_for_task(&scheduler, &cancel, task_id).await
    }

    async fn step_wait_for_task(
        &self,
        scheduler: &TaskScheduler,
        cancel: &CancelToken,
        task_id: TaskId,
    ) -> Result<TaskOutcome, ExtensionError> {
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
                && let TaskEnvelopeState::Terminal { outcome } = record.envelope
            {
                return Ok(outcome);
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

        self.step_wait_for_conversation_idle(&scheduler, &cancel, conversation_id)
            .await
    }

    async fn is_conversation_idle_now(
        &self,
        conversation_id: ConversationId,
    ) -> Result<bool, ExtensionError> {
        let tasks = self
            .session
            .scan_active_tasks()
            .await
            .map_err(|err| ExtensionError::execution(err.to_string()))?;
        let convs = self
            .session
            .scan_all_conversations()
            .await
            .map_err(|err| ExtensionError::execution(err.to_string()))?;
        Ok(ordinary_conversation_live_tasks(conversation_id, false, &tasks, &convs).is_empty())
    }

    async fn step_wait_for_conversation_idle(
        &self,
        scheduler: &TaskScheduler,
        cancel: &CancelToken,
        conversation_id: ConversationId,
    ) -> Result<(), ExtensionError> {
        loop {
            if cancel.is_cancelled() {
                return Err(ExtensionError::execution(
                    "task cancelled while waiting for conversation idle",
                ));
            }
            if self.is_conversation_idle_now(conversation_id).await? {
                return Ok(());
            }
            let progressed = scheduler
                .step_once()
                .await
                .map_err(|err| ExtensionError::execution(err.to_string()))?;
            if !progressed {
                if self.is_conversation_idle_now(conversation_id).await? {
                    return Ok(());
                }
                return Err(ExtensionError::unsupported(
                    "conversation tasks parked while waiting for idle in single-step mode",
                ));
            }
        }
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

    fn cancel_token(&self) -> CancelToken {
        self.runtime.cancel_token()
    }

    fn is_cancelled(&self) -> bool {
        self.runtime.is_cancelled()
    }

    fn wake(&self) -> Option<&WakeReason> {
        self.config.wake.as_ref()
    }

    fn is_root_conversation(&self) -> bool {
        self.config.is_root_conversation.unwrap_or(true)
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
        let cid = self.runtime.conversation_id();
        Box::pin(async move {
            scan_visible_entries_page(&self.session, cid, query)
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
            let ceiling =
                pcode_harness_features::doc_ops::resolve_agent_ceiling_session(&self.session, cid)
                    .await
                    .map_err(|err| ExtensionError::execution(err.to_string()))?;
            let resolved = self
                .extensions
                .resolve_agent_with_ceiling(&agent, ceiling.as_ref());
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
