use crate::run_end::{RunEndContextFactory, RunEndDispatcher};
use crate::upstreams::ExtensionRegistry;
use crate::upstreams::model::{IntoModelRouter, ModelPortAdapter, ModelRouter};
use pcode_backend_core::Clock;
use pcode_contracts_core::AbortScope;
use pcode_delta::JsonValue;
use pcode_durable_engine::{
    ConversationId, ConversationOwnership, DocumentWatch, EntryId, OnWakeFn, SchedulerOptions,
    Session, SessionError, SessionOptions, SignalDeliveryResult, SignalSpec, Storage, StorageWrite,
    SubmissionId, SubmissionRecord, SubmissionStatus, TaskFaultedFn, TaskId, TaskOutcome,
    TaskRecord, TaskRegistry, TaskScheduler, TaskStatus, Wake, WatchEnd,
};
use pcode_extension::{ExtensionBundle, HarnessReport};
use pcode_harness_domain::{
    BuiltinTaskKind, DerivedContext, HarnessError, ToolCheckpoint, UsageState,
};
use pcode_harness_features::{
    CompactionExtensionPort, CompactionModelPort, CompactionTaskHandler, ContextCache,
    GenerationExtensionPort, GenerationModelPort, GenerationTaskHandler, Reporter, ResolveHooksFn,
    RunEndPort, ToolExtensionPort, ToolTaskHandler, commands, is_tool_abandon_exempt,
    make_scheduler_terminal_cleanup, queries, scheduler_limits_restarts, streams,
};
use pcode_harness_public::{
    AgentPatch, AgentState, CompactionReason, ConversationAbortResult, ConversationView,
    ConversationWindow, HarnessSettings, SubmitDraft, SubmitOutcome, TaskGraph,
};
use std::sync::Arc;

pub use pcode_harness_features::commands::AbortSubmissionResult;
pub use pcode_harness_features::streams::ConversationViewWatch;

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
    models: ModelRouter,
    settings: HarnessSettings,
    reporter: Reporter,
    context_cache: ContextCache,
    run_end: RunEndDispatcher,
    last_woken_ext_gen: Arc<tokio::sync::Mutex<u64>>,
}

impl std::fmt::Debug for Harness {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Harness")
            .field("settings", &self.settings)
            .field("extensions", &self.extensions)
            .field("models", &self.models)
            .field("reporter", &self.reporter)
            .field("context_cache", &self.context_cache)
            .field("run_end", &self.run_end)
            .finish_non_exhaustive()
    }
}

fn is_tool_parked_at_gate(task: &TaskRecord, checkpoint: &JsonValue) -> bool {
    BuiltinTaskKind::parse(&task.kind) == Some(BuiltinTaskKind::Tool)
        && ToolCheckpoint::from_json(checkpoint).is_ok_and(|cp| cp.is_gate_parked())
}

fn build_task_faulted_callback(reporter: Reporter, run_end: RunEndDispatcher) -> TaskFaultedFn {
    Arc::new(move |task, outcome| {
        let message = match outcome {
            TaskOutcome::Faulted { error } => error.message.clone(),
            TaskOutcome::Orphaned { reason } => reason.clone(),
            TaskOutcome::Completed { .. }
            | TaskOutcome::Failed { .. }
            | TaskOutcome::Aborted { .. }
            | _ => "task faulted".to_owned(),
        };
        reporter.emit_task_faulted(Some(task.conversation_id), Some(task.id), message);
        run_end.spawn_staged(task.id);
    })
}

impl Harness {
    pub fn open(
        storage: Arc<dyn Storage>,
        clock: Arc<dyn Clock>,
        models: impl IntoModelRouter,
        settings: HarnessSettings,
    ) -> Result<Self, HarnessError> {
        Self::open_with_options(
            storage,
            clock,
            models,
            settings,
            HarnessHostOptions::default(),
        )
    }

    pub fn open_with_options(
        storage: Arc<dyn Storage>,
        clock: Arc<dyn Clock>,
        models: impl IntoModelRouter,
        settings: HarnessSettings,
        host: HarnessHostOptions,
    ) -> Result<Self, HarnessError> {
        let model_router = models.into_model_router(settings.default_model.provider())?;
        let reporter = Reporter::new(host.on_report);
        let session = Session::open(
            storage,
            SessionOptions {
                clock,
                read_only: settings.read_only,
                document_retention_ms: settings.document_retention_ms,
                default_persist_within_ms: settings.stream_persist_within_ms,
            },
        )?;
        let context_cache = ContextCache::new(session.clone());
        let task_registry = TaskRegistry::new();
        let extensions = ExtensionRegistry::new(
            session.clone(),
            task_registry.clone(),
            settings.clone(),
            Some(model_router.clone()),
            reporter.clone(),
        );

        let ext_for_ctx = extensions.clone();
        let ctx_factory: RunEndContextFactory =
            Arc::new(move |cid| GenerationExtensionPort::run_end_context(&ext_for_ctx, cid));
        let run_end = RunEndDispatcher::new(session.clone(), reporter.clone(), ctx_factory);

        let model_adapter = Arc::new(ModelPortAdapter::new(model_router.clone()));
        let gen_model: Arc<dyn GenerationModelPort> =
            Arc::<ModelPortAdapter>::clone(&model_adapter);
        let comp_model: Arc<dyn CompactionModelPort> = model_adapter;
        let gen_ext: Arc<dyn GenerationExtensionPort> = Arc::new(extensions.clone());
        let tool_ext: Arc<dyn ToolExtensionPort> = Arc::new(extensions.clone());
        let comp_ext: Arc<dyn CompactionExtensionPort> = Arc::new(extensions.clone());

        let run_end_port: Arc<dyn RunEndPort> = Arc::new(run_end.clone());

        let _gen_gen = task_registry.register(Arc::new(
            GenerationTaskHandler::new(
                session.clone(),
                gen_model,
                gen_ext,
                settings.clone(),
                reporter.clone(),
            )
            .with_context_cache(context_cache.clone())
            .with_run_end(Arc::clone(&run_end_port)),
        ))?;
        let _tool_gen = task_registry.register(Arc::new(ToolTaskHandler::new(
            session.clone(),
            tool_ext,
            settings.clone(),
            reporter.clone(),
        )))?;
        let _comp_gen = task_registry.register(Arc::new(
            CompactionTaskHandler::new(
                session.clone(),
                comp_model,
                comp_ext,
                settings.clone(),
                reporter.clone(),
            )
            .with_context_cache(context_cache.clone()),
        ))?;

        let ext_for_cleanup = extensions.clone();
        let resolve_hooks: ResolveHooksFn =
            Arc::new(move |agent| ext_for_cleanup.resolve_agent(agent).hooks);
        let cleanup_fn =
            make_scheduler_terminal_cleanup(settings.clone(), resolve_hooks, run_end_port);
        let on_task_faulted = build_task_faulted_callback(reporter.clone(), run_end.clone());

        let default_sched_opts = SchedulerOptions::default();
        let scheduler = TaskScheduler::new(
            session.clone(),
            task_registry,
            SchedulerOptions {
                restart_limit: settings.restart_limit,
                limits_restarts: Some(Arc::new(scheduler_limits_restarts)),
                on_wake: host.on_wake,
                on_terminal_cleanup: Some(cleanup_fn),
                is_abandon_exempt: Some(Arc::new(is_tool_abandon_exempt)),
                on_task_faulted: Some(on_task_faulted),
                max_concurrency: default_sched_opts.max_concurrency,
            },
        );
        extensions.attach_scheduler(scheduler.clone());
        let initial_ext_gen = extensions.generation();

        Ok(Self {
            session,
            scheduler,
            extensions,
            models: model_router,
            settings,
            reporter,
            context_cache,
            run_end,
            last_woken_ext_gen: Arc::new(tokio::sync::Mutex::new(initial_ext_gen)),
        })
    }

    fn ensure_writable(&self) -> Result<(), HarnessError> {
        if self.session.is_read_only() {
            return Err(HarnessError::Session(SessionError::ReadOnlySession));
        }
        Ok(())
    }

    async fn flush_pending_gate_wakes(&self) -> Result<usize, HarnessError> {
        if self.session.is_read_only() {
            return Ok(0);
        }
        let mut last_gen = self.last_woken_ext_gen.lock().await;
        let current_gen = self.extensions.generation();
        if *last_gen >= current_gen {
            return Ok(0);
        }
        let has_sleeping = self
            .session
            .scan_active_tasks()
            .await?
            .iter()
            .any(|t| t.status == TaskStatus::Sleeping && !t.abort_requested);
        let woken = if has_sleeping {
            self.scheduler
                .wake_sleeping_tasks(is_tool_parked_at_gate)
                .await?
        } else {
            0
        };
        *last_gen = current_gen;
        Ok(woken)
    }

    #[must_use]
    pub const fn models(&self) -> &ModelRouter {
        &self.models
    }

    pub fn report(&self, report: HarnessReport) {
        self.reporter.emit(report);
    }

    pub async fn root(&self) -> Result<ConversationId, HarnessError> {
        commands::ensure_root_conversation(&self.session).await
    }

    pub async fn inspect(&self) -> Result<TaskGraph, HarnessError> {
        self.task_graph().await
    }

    pub fn resume(&self) -> Result<(), HarnessError> {
        self.ensure_writable()?;
        Ok(self.scheduler.resume()?)
    }

    pub async fn wait_submission(
        &self,
        submission_id: SubmissionId,
    ) -> Result<SubmissionRecord, HarnessError> {
        let _woken = self.flush_pending_gate_wakes().await?;
        let mut commits = self.session.observe_commits()?;
        let Some(rec) = self.session.get_submission(submission_id).await? else {
            return Err(HarnessError::Session(SessionError::SubmissionNotFound {
                id: submission_id,
            }));
        };
        if matches!(
            rec.status,
            SubmissionStatus::Done | SubmissionStatus::Unanswered
        ) {
            return Ok(rec);
        }

        if !self.session.is_read_only() && !self.scheduler.is_running() {
            self.scheduler.resume()?;
        }

        loop {
            match commits.next_commit().await {
                Ok(publication) => {
                    for write in publication.writes {
                        if let StorageWrite::Submission { value } = write
                            && value.id == submission_id
                            && matches!(
                                value.status,
                                SubmissionStatus::Done | SubmissionStatus::Unanswered
                            )
                        {
                            return Ok(value);
                        }
                    }
                }
                Err(WatchEnd::Ended | WatchEnd::Stopped) => {
                    return Err(HarnessError::Session(SessionError::SessionClosed));
                }
                Err(WatchEnd::Failed { .. }) => {
                    return Err(HarnessError::Session(SessionError::SessionFailed));
                }
            }
        }
    }

    pub async fn abort_submission(
        &self,
        submission_id: SubmissionId,
    ) -> Result<AbortSubmissionResult, HarnessError> {
        self.ensure_writable()?;
        commands::abort_submission(&self.session, submission_id).await
    }

    pub fn register_extension(&self, bundle: Arc<dyn ExtensionBundle>) -> Result<(), HarnessError> {
        self.extensions.register(bundle)?;
        if !self.session.is_read_only()
            && let Ok(handle) = tokio::runtime::Handle::try_current()
        {
            let harness = self.clone();
            let _join = handle.spawn(async move {
                let _ignored = harness.flush_pending_gate_wakes().await;
            });
        }
        Ok(())
    }

    pub async fn reload_extension(
        &self,
        bundle: Arc<dyn ExtensionBundle>,
    ) -> Result<usize, HarnessError> {
        self.ensure_writable()?;
        self.extensions.register(bundle)?;
        self.flush_pending_gate_wakes().await
    }

    pub async fn unregister_extension(&self, name: &str) -> Result<usize, HarnessError> {
        self.ensure_writable()?;
        self.extensions.unregister(name);
        self.flush_pending_gate_wakes().await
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
        if self.session.is_read_only() {
            return Ok(());
        }
        self.scheduler.reconcile_on_open().await?;
        let _woken = self
            .scheduler()
            .wake_sleeping_tasks(is_tool_parked_at_gate)
            .await?;
        let mut last_gen = self.last_woken_ext_gen.lock().await;
        *last_gen = self.extensions.generation();
        Ok(())
    }

    pub async fn create_conversation(
        &self,
        ownership: ConversationOwnership,
        agent_patch: Option<AgentPatch>,
    ) -> Result<ConversationId, HarnessError> {
        self.ensure_writable()?;
        commands::create_conversation(&self.session, ownership, agent_patch).await
    }

    pub async fn fork_conversation(
        &self,
        parent_id: ConversationId,
        at_entry_id: EntryId,
        ownership: ConversationOwnership,
    ) -> Result<ConversationId, HarnessError> {
        self.ensure_writable()?;
        commands::fork_conversation(&self.session, parent_id, at_entry_id, ownership).await
    }

    pub async fn configure_agent(
        &self,
        conversation_id: ConversationId,
        patch: AgentPatch,
    ) -> Result<(), HarnessError> {
        self.ensure_writable()?;
        commands::configure_agent(&self.session, conversation_id, patch).await
    }

    pub async fn set_agent_state(
        &self,
        conversation_id: ConversationId,
        agent: AgentState,
    ) -> Result<(), HarnessError> {
        self.ensure_writable()?;
        commands::set_agent_state(&self.session, conversation_id, agent).await
    }

    pub async fn submit(
        &self,
        conversation_id: ConversationId,
        draft: SubmitDraft,
    ) -> Result<SubmitOutcome, HarnessError> {
        self.ensure_writable()?;
        commands::submit(&self.session, &self.settings, conversation_id, draft).await
    }

    pub async fn abort_conversation(
        &self,
        conversation_id: ConversationId,
        scope: AbortScope,
    ) -> Result<ConversationAbortResult, HarnessError> {
        self.ensure_writable()?;
        commands::abort_conversation(&self.scheduler, conversation_id, scope).await
    }

    pub async fn wait_for_idle(&self, conversation_id: ConversationId) -> Result<(), HarnessError> {
        self.wait_for_idle_with_scope(conversation_id, AbortScope::ForegroundOnly)
            .await
    }

    pub async fn wait_for_idle_with_scope(
        &self,
        conversation_id: ConversationId,
        scope: AbortScope,
    ) -> Result<(), HarnessError> {
        let _woken = self.flush_pending_gate_wakes().await?;
        commands::wait_for_conversation_idle(&self.scheduler, conversation_id, scope).await?;
        self.run_end.drain_conversation(conversation_id).await;
        Ok(())
    }

    pub async fn wait_for_session_idle(&self) -> Result<(), HarnessError> {
        self.wait_for_session_idle_with_scope(AbortScope::ForegroundOnly)
            .await
    }

    pub async fn wait_for_session_idle_with_scope(
        &self,
        scope: AbortScope,
    ) -> Result<(), HarnessError> {
        let _woken = self.flush_pending_gate_wakes().await?;
        commands::wait_for_session_idle(&self.scheduler, scope).await?;
        self.run_end.drain_all().await;
        Ok(())
    }

    pub async fn compact(
        &self,
        conversation_id: ConversationId,
        reason: CompactionReason,
        instructions: Option<String>,
    ) -> Result<TaskId, HarnessError> {
        self.ensure_writable()?;
        commands::start_compaction(&self.session, conversation_id, reason, instructions).await
    }

    pub async fn reset(
        &self,
        conversation_id: ConversationId,
        handoff: Option<String>,
    ) -> Result<SubmitOutcome, HarnessError> {
        self.ensure_writable()?;
        commands::reset_conversation(&self.session, &self.settings, conversation_id, handoff).await
    }

    pub async fn deliver_signal(
        &self,
        task_id: TaskId,
        spec: &SignalSpec,
        key: &str,
        value: JsonValue,
    ) -> Result<SignalDeliveryResult, HarnessError> {
        self.ensure_writable()?;
        Ok(self
            .scheduler()
            .deliver_signal(task_id, spec, key, value)
            .await?)
    }

    pub async fn run_until_idle(&self) -> Result<(), HarnessError> {
        self.ensure_writable()?;
        let _woken = self.flush_pending_gate_wakes().await?;
        self.scheduler.run_until_idle().await?;
        self.run_end.drain_all().await;
        Ok(())
    }

    pub async fn wait_for_task(&self, task_id: TaskId) -> Result<TaskOutcome, HarnessError> {
        let _woken = self.flush_pending_gate_wakes().await?;
        Ok(self.scheduler.wait_for_task(task_id).await?)
    }

    pub async fn wake(&self) -> Result<Wake, HarnessError> {
        if self.session.is_read_only() {
            return Ok(Wake {
                active: false,
                at: None,
            });
        }
        let _woken = self.flush_pending_gate_wakes().await?;
        Ok(self.scheduler.wake().await?)
    }

    pub async fn conversation_view(
        &self,
        conversation_id: ConversationId,
        window: ConversationWindow,
    ) -> Result<ConversationView, HarnessError> {
        queries::conversation_view(&self.session, conversation_id, window).await
    }

    pub async fn watch_conversation_view(
        &self,
        conversation_id: ConversationId,
        window: ConversationWindow,
    ) -> Result<ConversationViewWatch, HarnessError> {
        streams::watch_conversation_view(&self.session, conversation_id, window).await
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
        queries::derived_context_cached(&self.context_cache, conversation_id, at).await
    }

    pub async fn usage(&self, conversation_id: ConversationId) -> Result<UsageState, HarnessError> {
        queries::conversation_usage(&self.session, conversation_id).await
    }

    pub async fn session_usage(&self) -> Result<UsageState, HarnessError> {
        queries::session_usage(&self.session).await
    }

    pub async fn close(&self) -> Result<(), HarnessError> {
        self.run_end.drain_all().await;
        self.run_end.cancel();
        let res = self.scheduler.close().await;
        self.run_end.drain_all().await;
        self.extensions.detach_scheduler();
        res?;
        Ok(())
    }
}

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Harness>();
};
