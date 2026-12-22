use crate::upstreams::ExtensionRegistry;
use crate::upstreams::model::{ModelPortAdapter, ModelProvider};
use pcode_backend_core::Clock;
use pcode_delta::JsonValue;
use pcode_durable_engine::{
    ConversationId, ConversationOwnership, DocumentWatch, EntryId, ROOT_CONVERSATION_ID, Session,
    SessionOptions, SignalDeliveryResult, SignalSpec, Storage, SubmissionId, SubmissionRecord,
    SubmissionStatus, TaskId, TaskOutcome, TaskRecord, Wake,
};
use pcode_durable_engine::{OnWakeFn, SchedulerOptions, TaskRegistry, TaskScheduler};
use pcode_extension::{ExtensionBundle, HarnessReport};
use pcode_harness_domain::{
    BuiltinTaskKind, DerivedContext, HarnessError, ToolCheckpoint, UsageState,
};
use pcode_harness_features::{
    CompactionExtensionPort, CompactionModelPort, CompactionTaskHandler, GenerationExtensionPort,
    GenerationModelPort, GenerationTaskHandler, ToolExtensionPort, ToolTaskHandler,
    cleanup_scheduler_terminal, commands, is_tool_abandon_exempt, queries, streams,
};
use pcode_harness_public::{
    AgentState, CompactionReason, ConversationAbortResult, ConversationView, ConversationWindow,
    HarnessSettings, SubmitDraft, SubmitOutcome, TaskGraph,
};
use std::sync::Arc;

pub use pcode_harness_features::commands::AbortSubmissionResult;

pub type OnReportFn = Arc<dyn Fn(HarnessReport) + Send + Sync>;

#[derive(Clone, Default)]
pub struct HarnessHostOptions {
    pub on_wake: Option<OnWakeFn>,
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

#[derive(Clone)]
pub struct Harness {
    session: Session,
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

fn is_tool_parked_at_gate(task: &TaskRecord, checkpoint: &JsonValue) -> bool {
    BuiltinTaskKind::parse(&task.kind) == Some(BuiltinTaskKind::Tool)
        && ToolCheckpoint::from_json(checkpoint).is_ok_and(|cp| cp.is_gate_parked())
}

impl Harness {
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

    pub fn open_with_options(
        storage: Arc<dyn Storage>,
        clock: Arc<dyn Clock>,
        provider: Arc<dyn ModelProvider>,
        settings: HarnessSettings,
        host: HarnessHostOptions,
    ) -> Result<Self, HarnessError> {
        let session = Session::open(
            storage,
            SessionOptions {
                clock,
                read_only: settings.read_only,
                document_retention_ms: settings.document_retention_ms,
                default_persist_within_ms: settings.stream_persist_within_ms,
            },
        )?;
        let task_registry = TaskRegistry::new();
        let extensions =
            ExtensionRegistry::new(session.clone(), task_registry.clone(), settings.clone());
        let model_adapter = Arc::new(ModelPortAdapter::new(provider));
        let gen_model: Arc<dyn GenerationModelPort> =
            Arc::<ModelPortAdapter>::clone(&model_adapter);
        let comp_model: Arc<dyn CompactionModelPort> = model_adapter;
        let gen_ext: Arc<dyn GenerationExtensionPort> = Arc::new(extensions.clone());
        let tool_ext: Arc<dyn ToolExtensionPort> = Arc::new(extensions.clone());
        let comp_ext: Arc<dyn CompactionExtensionPort> = Arc::new(extensions.clone());

        task_registry.register(Arc::new(GenerationTaskHandler::new(
            session.clone(),
            gen_model,
            gen_ext,
            settings.clone(),
        )));
        task_registry.register(Arc::new(ToolTaskHandler::new(
            session.clone(),
            tool_ext,
            settings.clone(),
        )));
        task_registry.register(Arc::new(CompactionTaskHandler::new(
            session.clone(),
            comp_model,
            comp_ext,
            settings.clone(),
        )));

        let scheduler = TaskScheduler::new(
            session.clone(),
            task_registry,
            SchedulerOptions {
                restart_limit: settings.restart_limit,
                on_wake: host.on_wake,
                on_terminal_cleanup: Some(Arc::new(cleanup_scheduler_terminal)),
                is_abandon_exempt: Some(Arc::new(is_tool_abandon_exempt)),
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

    pub fn report(&self, report: HarnessReport) {
        if let Some(ref cb) = self.on_report {
            cb(report);
        }
    }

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

    pub async fn inspect(&self) -> Result<TaskGraph, HarnessError> {
        self.task_graph().await
    }

    pub async fn wait_submission(
        &self,
        submission_id: SubmissionId,
    ) -> Result<SubmissionRecord, HarnessError> {
        loop {
            let Some(rec) = self.session.get_submission(submission_id).await? else {
                return Err(HarnessError::Session(
                    pcode_durable_engine::SessionError::SubmissionNotFound { id: submission_id },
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

    pub async fn abort_submission(
        &self,
        submission_id: SubmissionId,
    ) -> Result<AbortSubmissionResult, HarnessError> {
        commands::abort_submission(&self.session, submission_id).await
    }

    pub fn register_extension(&self, bundle: Arc<dyn ExtensionBundle>) -> Result<(), HarnessError> {
        self.extensions.register(bundle)?;
        Ok(())
    }

    pub async fn reload_extension(
        &self,
        bundle: Arc<dyn ExtensionBundle>,
    ) -> Result<usize, HarnessError> {
        self.extensions.register(bundle)?;
        Ok(self
            .scheduler()
            .wake_sleeping_tasks(is_tool_parked_at_gate)
            .await?)
    }

    pub async fn unregister_extension(&self, name: &str) -> Result<usize, HarnessError> {
        self.extensions.unregister(name);
        Ok(self
            .scheduler()
            .wake_sleeping_tasks(is_tool_parked_at_gate)
            .await?)
    }

    #[must_use]
    pub const fn session(&self) -> &Session {
        &self.session
    }

    #[must_use]
    pub const fn scheduler(&self) -> &TaskScheduler {
        &self.scheduler
    }

    pub async fn reconcile_on_open(&self) -> Result<(), HarnessError> {
        self.scheduler.reconcile_on_open().await?;
        let _woken = self
            .scheduler()
            .wake_sleeping_tasks(is_tool_parked_at_gate)
            .await?;
        Ok(())
    }

    pub async fn create_conversation(
        &self,
        ownership: ConversationOwnership,
        agent: Option<AgentState>,
    ) -> Result<ConversationId, HarnessError> {
        commands::create_conversation(&self.session, ownership, agent).await
    }

    pub async fn fork_conversation(
        &self,
        parent_id: ConversationId,
        at_entry_id: EntryId,
        ownership: ConversationOwnership,
    ) -> Result<ConversationId, HarnessError> {
        commands::fork_conversation(&self.session, parent_id, at_entry_id, ownership).await
    }

    pub async fn configure_agent(
        &self,
        conversation_id: ConversationId,
        agent: AgentState,
    ) -> Result<(), HarnessError> {
        commands::configure_agent(&self.session, conversation_id, agent).await
    }

    pub async fn submit(
        &self,
        conversation_id: ConversationId,
        draft: SubmitDraft,
    ) -> Result<SubmitOutcome, HarnessError> {
        commands::submit(&self.session, &self.settings, conversation_id, draft).await
    }

    pub async fn abort_conversation(
        &self,
        conversation_id: ConversationId,
        include_background: bool,
    ) -> Result<ConversationAbortResult, HarnessError> {
        commands::abort_conversation(&self.scheduler, conversation_id, include_background).await
    }

    pub async fn compact(
        &self,
        conversation_id: ConversationId,
        reason: CompactionReason,
        instructions: Option<String>,
    ) -> Result<TaskId, HarnessError> {
        commands::start_compaction(&self.session, conversation_id, reason, instructions).await
    }

    pub async fn reset(
        &self,
        conversation_id: ConversationId,
        handoff: Option<String>,
    ) -> Result<SubmitOutcome, HarnessError> {
        commands::reset_conversation(&self.session, &self.settings, conversation_id, handoff).await
    }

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

    pub async fn run_until_idle(&self) -> Result<(), HarnessError> {
        Ok(self.scheduler.run_until_idle().await?)
    }

    pub async fn wait_for_task(&self, task_id: TaskId) -> Result<TaskOutcome, HarnessError> {
        Ok(self.scheduler.wait_for_task(task_id).await?)
    }

    pub async fn wake(&self) -> Result<Wake, HarnessError> {
        Ok(self.scheduler.wake().await?)
    }

    pub async fn conversation_view(
        &self,
        conversation_id: ConversationId,
        window: ConversationWindow,
    ) -> Result<ConversationView, HarnessError> {
        queries::conversation_view(&self.session, conversation_id, window).await
    }

    pub async fn watch_live(
        &self,
        conversation_id: ConversationId,
    ) -> Result<DocumentWatch, HarnessError> {
        streams::watch_live(&self.session, conversation_id).await
    }

    pub async fn watch_conversation_doc(
        &self,
        conversation_id: ConversationId,
        kind: &str,
    ) -> Result<DocumentWatch, HarnessError> {
        streams::watch_conversation_doc(&self.session, conversation_id, kind).await
    }

    pub async fn task_graph(&self) -> Result<TaskGraph, HarnessError> {
        queries::task_graph(&self.session, self.scheduler.registry()).await
    }

    pub async fn context(
        &self,
        conversation_id: ConversationId,
        at: Option<EntryId>,
    ) -> Result<DerivedContext, HarnessError> {
        queries::derived_context(&self.session, conversation_id, at).await
    }

    pub async fn usage(&self, conversation_id: ConversationId) -> Result<UsageState, HarnessError> {
        queries::conversation_usage(&self.session, conversation_id).await
    }

    pub async fn close(&self) -> Result<(), HarnessError> {
        self.scheduler.close().await?;
        Ok(())
    }
}

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Harness>();
};
