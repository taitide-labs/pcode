use crate::run_end::{RunEndContextFactory, RunEndDispatcher};
use crate::upstreams::ExtensionRegistry;
use crate::upstreams::model::{IntoModelRouter, ModelPortAdapter, ModelRouter};
use pcode_backend_core::Clock;
use pcode_delta::JsonValue;
use pcode_durable_engine::{
    OnWakeFn, SchedulerOptions, Session, SessionError, Storage, TaskEnvelopeState, TaskFaultedFn,
    TaskOutcome, TaskRecord, TaskRegistry, TaskScheduler, TaskStatus,
};
use pcode_extension::{ExtensionBundle, HarnessReport, NAMESPACE_READY_SIGNAL};
use pcode_harness_domain::{
    BuiltinTaskKind, HarnessError, ToolCheckpoint, namespace_ready_signal_spec,
};
use pcode_harness_features::{
    CompactionExtensionPort, CompactionModelPort, CompactionTaskHandler, ContextCache,
    GenerationExtensionPort, GenerationModelPort, GenerationTaskHandler, Reporter,
    ReporterDurableEventSink, ResolveHooksFn, RunEndPort, ToolExtensionPort, ToolTaskHandler,
    is_tool_abandon_exempt, make_scheduler_terminal_cleanup, scheduler_limits_restarts,
};
use pcode_harness_public::HarnessSettings;
use std::sync::Arc;

mod ops;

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
            pcode_durable_engine::SessionOptions {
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
        let event_sink = Arc::new(ReporterDurableEventSink::new(reporter.clone()));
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
                on_fatal_error: default_sched_opts.on_fatal_error,
                max_concurrency: default_sched_opts.max_concurrency,
                event_sink: Some(event_sink),
                fail_closed_on_migration_error: true,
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
        let sleeping_tasks: Vec<TaskRecord> = self
            .session
            .scan_active_tasks()
            .await?
            .into_iter()
            .filter(|t| t.status() == TaskStatus::Sleeping && !t.abort_requested)
            .collect();
        let mut signalled = 0usize;
        let ns_spec = namespace_ready_signal_spec();
        for task in &sleeping_tasks {
            if let TaskEnvelopeState::Sleeping { ref signals, .. } = task.envelope {
                for sig in signals {
                    if sig.signal() == NAMESPACE_READY_SIGNAL
                        && !self.extensions.is_namespace_pending(sig.key())
                    {
                        let _delivered = self
                            .scheduler
                            .deliver_signal(
                                task.id,
                                &ns_spec,
                                sig.key(),
                                serde_json::json!({ "namespace": sig.key() }),
                            )
                            .await?;
                        signalled = signalled.saturating_add(1);
                    }
                }
            }
        }
        let has_other_sleeping = sleeping_tasks.iter().any(|task| {
            if let TaskEnvelopeState::Sleeping { ref signals, .. } = task.envelope {
                !signals.iter().any(|sig| {
                    sig.signal() == NAMESPACE_READY_SIGNAL
                        && self.extensions.is_namespace_pending(sig.key())
                })
            } else {
                false
            }
        });
        let ext_for_filter = self.extensions.clone();
        let woken = if has_other_sleeping {
            self.scheduler
                .wake_sleeping_tasks(move |task, cp| {
                    if !is_tool_parked_at_gate(task, cp) {
                        return false;
                    }
                    if let TaskEnvelopeState::Sleeping { ref signals, .. } = task.envelope {
                        return !signals.iter().any(|sig| {
                            sig.signal() == NAMESPACE_READY_SIGNAL
                                && ext_for_filter.is_namespace_pending(sig.key())
                        });
                    }
                    true
                })
                .await?
        } else {
            0
        };
        *last_gen = current_gen;
        Ok(signalled.saturating_add(woken))
    }

    #[must_use]
    pub const fn models(&self) -> &ModelRouter {
        &self.models
    }

    pub fn report(&self, report: HarnessReport) {
        self.reporter.emit(report);
    }

    #[must_use]
    pub const fn session(&self) -> &Session {
        &self.session
    }

    #[must_use]
    pub const fn scheduler(&self) -> &TaskScheduler {
        &self.scheduler
    }

    pub fn resume(&self) -> Result<(), HarnessError> {
        self.ensure_writable()?;
        Ok(self.scheduler.resume()?)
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
