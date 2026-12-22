//! Context Composition Root assembling `Session`, `TaskScheduler`, `ExtensionRegistry`,
//! built-in tasks, and CQRS entrypoints into one cohesive [`Harness`] facade.

use pcode_backend_core::Clock;
use pcode_delta::JsonValue;
use pcode_extension::{ExtensionBundle, HarnessReport};
use pcode_harness_domain::{HarnessError, TASK_TOOL, UsageState};
use pcode_harness_features::{
    CompactionTaskHandler, ExtensionRegistry, GenerationTaskHandler, HarnessCleanupHook,
    ModelProvider, ToolTaskHandler, commands, queries,
};
use pcode_harness_public::{
    AgentState, CompactionReason, ConversationAbortResult, ConversationView, ConversationWindow,
    HarnessSettings, SubmitDraft, SubmitOutcome, TaskGraph,
};
use pcode_session::{
    ConversationId, ConversationOwnership, DerivedContext, DocumentWatch, EntryId, OnWakeFn,
    ROOT_CONVERSATION_ID, SchedulerOptions, Session, SessionOptions, SignalDeliveryResult,
    SignalSpec, Storage, SubmissionId, SubmissionRecord, SubmissionStatus, TaskId, TaskOutcome,
    TaskRegistry, TaskScheduler, Wake,
};
use std::sync::Arc;

pub use pcode_harness_features::commands::AbortSubmissionResult;

/// Callback invoked for structured 9-category [`HarnessReport`] events.
pub type OnReportFn = Arc<dyn Fn(HarnessReport) + Send + Sync>;

/// Host runtime options passed to [`Harness::open_with_options`].
#[derive(Clone, Default)]
pub struct HarnessHostOptions {
    /// Optional host alarm callback notified whenever [`Wake`] changes.
    pub on_wake: Option<OnWakeFn>,
    /// Optional host report callback for structured fault/extension diagnostics.
    pub on_report: Option<OnReportFn>,
}

impl std::fmt::Debug for HarnessHostOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HarnessHostOptions")
            .field("has_on_wake", &self.on_wake.is_some())
            .field("has_on_report", &self.on_report.is_some())
            .finish()
    }
}

/// Top-level durable Agent Harness facade.
pub struct Harness {
    session: Arc<Session>,
    scheduler: TaskScheduler,
    extensions: ExtensionRegistry,
    settings: HarnessSettings,
    on_report: Option<OnReportFn>,
}

impl std::fmt::Debug for Harness {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Harness")
            .field("settings", &self.settings)
            .field("extensions", &self.extensions)
            .finish_non_exhaustive()
    }
}

fn is_tool_parked_at_gate(task: &pcode_session::TaskRecord, checkpoint: &JsonValue) -> bool {
    task.kind == TASK_TOOL && checkpoint.get("phase").and_then(JsonValue::as_str) == Some("call")
}

impl Harness {
    /// Opens a [`Harness`] over `storage` with default host options.
    pub fn open(
        storage: Arc<dyn Storage>,
        clock: Arc<dyn Clock>,
        provider: Arc<dyn ModelProvider>,
        settings: HarnessSettings,
    ) -> Result<Self, HarnessError> {
        Self::open_with_options(
            storage,
            clock,
            provider,
            settings,
            HarnessHostOptions::default(),
        )
    }

    /// Opens a [`Harness`] over `storage` wiring `read_only`, `document_retention_ms`, `on_wake`,
    /// and `on_report` through to [`Session`] and [`TaskScheduler`].
    pub fn open_with_options(
        storage: Arc<dyn Storage>,
        clock: Arc<dyn Clock>,
        provider: Arc<dyn ModelProvider>,
        settings: HarnessSettings,
        host: HarnessHostOptions,
    ) -> Result<Self, HarnessError> {
        let session = Arc::new(Session::open(
            storage,
            SessionOptions {
                clock,
                read_only: settings.read_only,
                document_retention_ms: settings.document_retention_ms,
                default_persist_within_ms: settings.stream_persist_within_ms,
            },
        )?);
        let task_registry = TaskRegistry::new();
        let extensions = ExtensionRegistry::new(
            Arc::clone(&session),
            task_registry.clone(),
            settings.clone(),
        );

        task_registry.register(Arc::new(GenerationTaskHandler::new(
            Arc::clone(&session),
            Arc::clone(&provider),
            extensions.clone(),
            settings.clone(),
        )));
        task_registry.register(Arc::new(ToolTaskHandler::new(
            Arc::clone(&session),
            extensions.clone(),
            settings.clone(),
        )));
        task_registry.register(Arc::new(CompactionTaskHandler::new(
            Arc::clone(&session),
            provider,
            extensions.clone(),
            settings.clone(),
        )));

        let scheduler = TaskScheduler::new(
            Arc::clone(&session),
            task_registry,
            SchedulerOptions {
                restart_limit: settings.restart_limit,
                on_wake: host.on_wake,
                cleanup_hook: Some(Arc::new(HarnessCleanupHook)),
            },
        );
        Ok(Self {
            session,
            scheduler,
            extensions,
            settings,
            on_report: host.on_report,
        })
    }

    /// Emits a structured report to the host `on_report` callback if registered (swallowing panics).
    pub fn report(&self, report: HarnessReport) {
        if let Some(ref cb) = self.on_report {
            let _ignored = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                cb(report);
            }));
        }
    }

    /// Idempotently returns or creates the root conversation (`ROOT_CONVERSATION_ID = 1`).
    pub async fn root(&self) -> Result<ConversationId, HarnessError> {
        if self
            .session()
            .get_conversation(ROOT_CONVERSATION_ID)
            .await?
            .is_some()
        {
            return Ok(ROOT_CONVERSATION_ID);
        }
        self.create_conversation(ConversationOwnership::Ownerless, None)
            .await
    }

    /// Read-only inspection returning the full live [`TaskGraph`] without triggering scheduling.
    pub async fn inspect(&self) -> Result<TaskGraph, HarnessError> {
        self.task_graph().await
    }

    /// Drives the scheduler until `submission_id` reaches a terminal status (`Done` or `Unanswered`).
    pub async fn wait_submission(
        &self,
        submission_id: SubmissionId,
    ) -> Result<SubmissionRecord, HarnessError> {
        loop {
            let Some(rec) = self.session.get_submission(submission_id).await? else {
                return Err(HarnessError::Session(
                    pcode_session::SessionError::SubmissionNotFound { id: submission_id },
                ));
            };
            if matches!(
                rec.status,
                SubmissionStatus::Done | SubmissionStatus::Unanswered
            ) {
                return Ok(rec);
            }
            if !self.scheduler.step_once().await? {
                return Ok(rec);
            }
        }
    }

    /// Atomically withdraws a queued submission from `pcode.inbox`.
    pub async fn abort_submission(
        &self,
        submission_id: SubmissionId,
    ) -> Result<AbortSubmissionResult, HarnessError> {
        commands::abort_submission(&self.session, submission_id).await
    }

    /// Registers an external [`ExtensionBundle`] (`ADR-0004`).
    pub fn register_extension(&self, bundle: Arc<dyn ExtensionBundle>) {
        self.extensions.register(bundle);
    }

    /// Hot-reloads an [`ExtensionBundle`] and wakes any `pcode.tool` calls parked at `beforeTool` gates
    /// so updated gates re-evaluate immediately.
    pub async fn reload_extension(
        &self,
        bundle: Arc<dyn ExtensionBundle>,
    ) -> Result<usize, HarnessError> {
        self.extensions.register(bundle);
        Ok(self
            .scheduler()
            .wake_sleeping_tasks(is_tool_parked_at_gate)
            .await?)
    }

    /// Unregisters an extension by name and wakes any `pcode.tool` calls parked at `beforeTool` gates.
    pub async fn unregister_extension(&self, name: &str) -> Result<usize, HarnessError> {
        self.extensions.unregister(name);
        Ok(self
            .scheduler()
            .wake_sleeping_tasks(is_tool_parked_at_gate)
            .await?)
    }

    /// Returns the underlying [`Session`].
    #[must_use]
    pub fn session(&self) -> &Arc<Session> {
        &self.session
    }

    /// Returns the underlying [`TaskScheduler`].
    #[must_use]
    pub const fn scheduler(&self) -> &TaskScheduler {
        &self.scheduler
    }

    /// Reconciles surviving running/abandoned tasks after a host crash/reopen and wakes tool calls
    /// parked at `beforeTool` gates.
    pub async fn reconcile_on_open(&self) -> Result<(), HarnessError> {
        self.scheduler.reconcile_on_open().await?;
        let _woken = self
            .scheduler()
            .wake_sleeping_tasks(is_tool_parked_at_gate)
            .await?;
        Ok(())
    }

    /// Creates a new Harness conversation with all built-in documents.
    pub async fn create_conversation(
        &self,
        ownership: ConversationOwnership,
        agent: Option<AgentState>,
    ) -> Result<ConversationId, HarnessError> {
        commands::create_conversation(&self.session, ownership, agent).await
    }

    /// Forks an existing conversation at `at_entry_id`.
    pub async fn fork_conversation(
        &self,
        parent_id: ConversationId,
        at_entry_id: EntryId,
        ownership: ConversationOwnership,
    ) -> Result<ConversationId, HarnessError> {
        commands::fork_conversation(&self.session, parent_id, at_entry_id, ownership).await
    }

    /// Updates `pcode.agent` configuration for `conversation_id`.
    pub async fn configure_agent(
        &self,
        conversation_id: ConversationId,
        agent: AgentState,
    ) -> Result<(), HarnessError> {
        commands::configure_agent(&self.session, conversation_id, agent).await
    }

    /// Admits an Input, Write, or Continue submission into `conversation_id`.
    pub async fn submit(
        &self,
        conversation_id: ConversationId,
        draft: SubmitDraft,
    ) -> Result<SubmitOutcome, HarnessError> {
        commands::submit(&self.session, &self.settings, conversation_id, draft).await
    }

    /// Aborts a conversation, withdrawing non-kept inputs and marking live tasks atomically.
    pub async fn abort_conversation(
        &self,
        conversation_id: ConversationId,
        include_background: bool,
    ) -> Result<ConversationAbortResult, HarnessError> {
        commands::abort_conversation(&self.scheduler, conversation_id, include_background).await
    }

    /// Starts a manual or background compaction task.
    pub async fn compact(
        &self,
        conversation_id: ConversationId,
        reason: CompactionReason,
        instructions: Option<String>,
    ) -> Result<TaskId, HarnessError> {
        commands::start_compaction(&self.session, conversation_id, reason, instructions).await
    }

    /// Appends or queues a `pcode.reset` entry.
    pub async fn reset(
        &self,
        conversation_id: ConversationId,
        handoff: Option<String>,
    ) -> Result<SubmitOutcome, HarnessError> {
        commands::reset_conversation(&self.session, &self.settings, conversation_id, handoff).await
    }

    /// Delivers a structured signal to a live task.
    pub async fn deliver_signal(
        &self,
        task_id: TaskId,
        spec: &SignalSpec,
        key: &str,
        value: JsonValue,
    ) -> Result<SignalDeliveryResult, HarnessError> {
        Ok(self
            .scheduler()
            .deliver_signal(task_id, spec, key, value)
            .await?)
    }

    /// Drives the scheduler until no task can advance at the current clock time.
    pub async fn run_until_idle(&self) -> Result<(), HarnessError> {
        Ok(self.scheduler.run_until_idle().await?)
    }

    /// Drives the scheduler until `task_id` reaches `Terminal`.
    pub async fn wait_for_task(&self, task_id: TaskId) -> Result<TaskOutcome, HarnessError> {
        Ok(self.scheduler.wait_for_task(task_id).await?)
    }

    /// Returns current host [`Wake`] (`{ active, at }`).
    pub async fn wake(&self) -> Result<Wake, HarnessError> {
        Ok(self.scheduler.wake().await?)
    }

    /// Reads the sliding-window [`ConversationView`].
    pub async fn conversation_view(
        &self,
        conversation_id: ConversationId,
        window: ConversationWindow,
    ) -> Result<ConversationView, HarnessError> {
        queries::conversation_view(&self.session, conversation_id, window).await
    }

    /// Subscribes to incremental `pcode-delta` frames on `pcode.live`.
    pub async fn watch_live(
        &self,
        conversation_id: ConversationId,
    ) -> Result<DocumentWatch, HarnessError> {
        queries::watch_live(&self.session, conversation_id).await
    }

    /// Subscribes to incremental `pcode-delta` frames on any conversation document kind.
    pub async fn watch_conversation_doc(
        &self,
        conversation_id: ConversationId,
        kind: &str,
    ) -> Result<DocumentWatch, HarnessError> {
        queries::watch_conversation_doc(&self.session, conversation_id, kind).await
    }

    /// Reads the live [`TaskGraph`] projection.
    pub async fn task_graph(&self) -> Result<TaskGraph, HarnessError> {
        queries::task_graph(&self.session, self.scheduler.registry()).await
    }

    /// Derives model context for `conversation_id`, optionally cut off at `at`.
    pub async fn context(
        &self,
        conversation_id: ConversationId,
        at: Option<EntryId>,
    ) -> Result<DerivedContext, HarnessError> {
        queries::derived_context(&self.session, conversation_id, at).await
    }

    /// Reads `pcode.usage` spend ledger for `conversation_id`.
    pub async fn usage(&self, conversation_id: ConversationId) -> Result<UsageState, HarnessError> {
        queries::conversation_usage(&self.session, conversation_id).await
    }

    /// Gracefully closes scheduler and session.
    pub async fn close(&self) -> Result<(), HarnessError> {
        self.scheduler.close().await?;
        self.session.close().await?;
        Ok(())
    }
}
