use super::{ScriptedProvider, StrictReporter, router_with};
use crate::support::{FaultInjectingStorage, SqliteStorage, input_draft};
use pcode_backend_core::SimClock;
use pcode_contracts_core::{AbortScope, BoxFuture, TaskOutcome, WakeReason};
use pcode_delta::JsonValue;
use pcode_durable_core::{ConversationOwnership, Storage, TaskCreateOptions, TaskOwnership};
use pcode_durable_engine::{CommitOptions, Persistence};
use pcode_extension::{
    ExtensionBundle, ExtensionError, ExtensionMetadata, ExtensionTaskHandler, ExtensionTaskRuntime,
    ExtensionTaskStep, ReportKind,
};
use pcode_harness_adapters::{Harness, HarnessHostOptions, ModelRouter};
use pcode_harness_domain::{AssistantMessage, AssistantStopReason, DeferredHandle, ModelUsage};
use pcode_harness_public::{HarnessSettings, OnAbortPolicy, WhenBusy};
use pcode_model::{
    DeferredPollOutcome, ModelCallOptions, ModelInfo, ModelInputModality, ModelProvider,
    ModelProviderError, ModelRequest, ModelResponse, ModelStreamSink,
};
use serde_json::json;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

struct ReportingTask;

impl ExtensionTaskHandler for ReportingTask {
    fn kind(&self) -> &'static str {
        "ext.report.error"
    }

    fn version(&self) -> u32 {
        1
    }

    fn initial_checkpoint(&self, _input: &JsonValue) -> Result<JsonValue, ExtensionError> {
        Ok(json!({}))
    }

    fn run_phase<'a>(
        &'a self,
        _input: &'a JsonValue,
        _checkpoint: &'a JsonValue,
        _wake: Option<&'a WakeReason>,
        runtime: &'a dyn ExtensionTaskRuntime,
    ) -> BoxFuture<'a, Result<ExtensionTaskStep, ExtensionError>> {
        Box::pin(async move {
            runtime.report_error("ext task boom".to_owned());
            Ok(ExtensionTaskStep::Terminal {
                outcome: TaskOutcome::Completed {
                    result: json!({ "reported": true }),
                },
            })
        })
    }
}

struct ReportingExt;

impl ExtensionBundle for ReportingExt {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: "ext.reporter".to_owned(),
            version: 1,
            mandatory: false,
        }
    }

    fn tasks(&self) -> Vec<Arc<dyn ExtensionTaskHandler>> {
        vec![Arc::new(ReportingTask)]
    }
}

struct VersionedTask {
    version: u32,
    fail_migrate: bool,
}

impl ExtensionTaskHandler for VersionedTask {
    fn kind(&self) -> &'static str {
        "ext.versioned.job"
    }

    fn version(&self) -> u32 {
        self.version
    }

    fn initial_checkpoint(&self, _input: &JsonValue) -> Result<JsonValue, ExtensionError> {
        Ok(json!({ "v": self.version }))
    }

    fn migrate(
        &self,
        _input: JsonValue,
        _checkpoint: JsonValue,
        from_version: u32,
    ) -> Result<(JsonValue, JsonValue), ExtensionError> {
        if self.fail_migrate {
            return Err(ExtensionError::unsupported(format!(
                "migration rejected from v{from_version}"
            )));
        }
        Ok((json!({}), json!({ "migratedFrom": from_version })))
    }

    fn run_phase<'a>(
        &'a self,
        _input: &'a JsonValue,
        _checkpoint: &'a JsonValue,
        _wake: Option<&'a WakeReason>,
        _runtime: &'a dyn ExtensionTaskRuntime,
    ) -> BoxFuture<'a, Result<ExtensionTaskStep, ExtensionError>> {
        Box::pin(async {
            Ok(ExtensionTaskStep::Terminal {
                outcome: TaskOutcome::Completed {
                    result: json!({ "ok": true }),
                },
            })
        })
    }
}

struct VersionedExt {
    version: u32,
    fail_migrate: bool,
}

impl ExtensionBundle for VersionedExt {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: "ext.versioned".to_owned(),
            version: self.version,
            mandatory: false,
        }
    }

    fn tasks(&self) -> Vec<Arc<dyn ExtensionTaskHandler>> {
        vec![Arc::new(VersionedTask {
            version: self.version,
            fail_migrate: self.fail_migrate,
        })]
    }
}

struct CancelFailingDeferredProvider {
    cancel_called: Arc<AtomicBool>,
}

impl ModelProvider for CancelFailingDeferredProvider {
    fn model_info(&self, model_id: &str) -> Option<ModelInfo> {
        Some(ModelInfo {
            api: "fake-api".to_owned(),
            provider: "default".to_owned(),
            model_id: model_id.to_owned(),
            context_window: 128_000,
            max_output_tokens: 4_096,
            supports_reasoning: false,
            input_modalities: vec![ModelInputModality::Text],
        })
    }

    fn complete<'a>(
        &'a self,
        _request: &'a ModelRequest,
        _options: &'a ModelCallOptions,
    ) -> BoxFuture<'a, Result<ModelResponse, ModelProviderError>> {
        Box::pin(async {
            Ok(ModelResponse {
                message: AssistantMessage {
                    api: "fake-api".to_owned(),
                    provider: "default".to_owned(),
                    model: "model".to_owned(),
                    content: Vec::new(),
                    usage: ModelUsage::default(),
                    stop_reason: AssistantStopReason::Deferred,
                    thinking_level: None,
                    deferred: Some(DeferredHandle {
                        provider: "default".to_owned(),
                        model_id: "model".to_owned(),
                        api: "fake-api".to_owned(),
                        id: "deferred-fail-cancel".to_owned(),
                        expires_at: None,
                        poll_after_ms: Some(1_000),
                        data: None,
                    }),
                    error_message: None,
                    duration_ms: None,
                },
            })
        })
    }

    fn complete_streaming<'a>(
        &'a self,
        request: &'a ModelRequest,
        options: &'a ModelCallOptions,
        _sink: ModelStreamSink,
    ) -> BoxFuture<'a, Result<ModelResponse, ModelProviderError>> {
        self.complete(request, options)
    }

    fn fetch_deferred<'a>(
        &'a self,
        _handle: &'a DeferredHandle,
        _options: &'a ModelCallOptions,
    ) -> BoxFuture<'a, Result<DeferredPollOutcome, ModelProviderError>> {
        Box::pin(async {
            Ok(DeferredPollOutcome::Pending {
                next_poll_ms: 1_000,
            })
        })
    }

    fn cancel_deferred<'a>(
        &'a self,
        _handle: &'a DeferredHandle,
        _options: &'a ModelCallOptions,
    ) -> BoxFuture<'a, Result<(), ModelProviderError>> {
        self.cancel_called.store(true, Ordering::SeqCst);
        Box::pin(async { Err(ModelProviderError::retryable("cancel remote failed")) })
    }
}

fn temp_db(label: &str) -> std::path::PathBuf {
    static SEQ: AtomicUsize = AtomicUsize::new(0);
    let n = SEQ.fetch_add(1, Ordering::SeqCst);
    std::env::temp_dir().join(format!(
        "pcode-report-kind-{label}-{}-{n}.sqlite",
        std::process::id()
    ))
}

fn cleanup_db(path: &Path) {
    let _db = std::fs::remove_file(path);
    let _wal = std::fs::remove_file(path.with_extension("sqlite-wal"));
    let _shm = std::fs::remove_file(path.with_extension("sqlite-shm"));
}

#[tokio::test]
async fn extension_task_report_error_emits_task_error_report_kind() {
    let storage: Arc<dyn Storage> = Arc::new(SqliteStorage::open_in_memory().expect("open sqlite"));
    let clock = Arc::new(SimClock::new(3_000));
    let provider = ScriptedProvider::new(128_000);
    let reporter = StrictReporter::allowing(|r| r.kind == ReportKind::TaskError);
    let harness = Harness::open_with_options(
        storage,
        clock,
        router_with(provider),
        HarnessSettings::default(),
        HarnessHostOptions {
            on_wake: None,
            on_report: Some(reporter.callback()),
        },
    )
    .expect("open harness");
    harness
        .register_extension(Arc::new(ReportingExt))
        .expect("register ext");
    let cid = harness.root().await.expect("root");
    let tid = harness
        .session()
        .commit(
            CommitOptions {
                persistence: Persistence::Immediate,
            },
            move |tx| {
                tx.write(move |w| {
                    w.create_task(
                        "ext.report.error",
                        1,
                        json!({}),
                        json!({}),
                        &TaskCreateOptions {
                            ownership: TaskOwnership::Conversation,
                            conversation_id: cid,
                            background: false,
                            abandon_on_restart: false,
                        },
                    )
                })
            },
        )
        .await
        .expect("create task");
    harness.run_until_idle().await.expect("run until idle");

    let reports = reporter.snapshot();
    assert!(
        reports.iter().any(|r| {
            r.kind == ReportKind::TaskError
                && r.conversation_id == Some(cid)
                && r.task_id == Some(tid)
                && r.extension.as_deref() == Some("ext.reporter")
                && r.message.contains("ext task boom")
        }),
        "expected ReportKind::TaskError matching extension task, got {reports:?}"
    );
    harness.close().await.expect("close");
}

#[tokio::test]
async fn deferred_cancel_failure_on_abort_emits_host_error_report_kind() {
    let storage: Arc<dyn Storage> = Arc::new(SqliteStorage::open_in_memory().expect("open sqlite"));
    let clock = Arc::new(SimClock::new(4_000));
    let cancel_called = Arc::new(AtomicBool::new(false));
    let router = ModelRouter::new();
    let _prev = router
        .register(
            "default",
            Arc::new(CancelFailingDeferredProvider {
                cancel_called: Arc::clone(&cancel_called),
            }),
        )
        .expect("register provider");
    let reporter = StrictReporter::allowing(|r| r.kind == ReportKind::HostError);
    let harness = Harness::open_with_options(
        storage,
        clock,
        router,
        HarnessSettings::default(),
        HarnessHostOptions {
            on_wake: None,
            on_report: Some(reporter.callback()),
        },
    )
    .expect("open harness");
    let cid = harness.root().await.expect("root");
    let _sub = harness
        .submit(
            cid,
            input_draft(
                "start deferred",
                None,
                WhenBusy::FollowUp,
                OnAbortPolicy::Withdraw,
            ),
        )
        .await
        .expect("submit");
    harness.run_until_idle().await.expect("park deferred");
    let _aborted = harness
        .abort_conversation(cid, AbortScope::ForegroundOnly)
        .await
        .expect("abort deferred");
    tokio::time::timeout(Duration::from_secs(5), harness.run_until_idle())
        .await
        .expect("run_until_idle timeout")
        .expect("drain abort");

    assert!(
        cancel_called.load(Ordering::SeqCst),
        "provider cancel_deferred must be invoked on abort"
    );
    let reports = reporter.snapshot();
    assert!(
        reports
            .iter()
            .any(|r| r.kind == ReportKind::HostError && r.message.contains("cancel deferred")),
        "expected ReportKind::HostError on cancel_deferred failure, got {reports:?}"
    );
    harness.close().await.expect("close");
}

#[tokio::test]
async fn task_migration_failed_and_task_outdated_emit_expected_report_kinds() {
    for (seed_ver, reopen_ver, fail_migrate, expected) in [
        (1u32, 2u32, true, ReportKind::MigrationFailed),
        (2u32, 1u32, false, ReportKind::TaskOutdated),
    ] {
        let db = temp_db(if fail_migrate { "mig-fail" } else { "outdated" });
        cleanup_db(&db);
        let clock = Arc::new(SimClock::new(5_000));
        let tid = {
            let storage: Arc<dyn Storage> =
                Arc::new(SqliteStorage::open_file(&db).expect("open seed sqlite"));
            let harness = Harness::open(
                storage,
                Arc::<SimClock>::clone(&clock),
                router_with(ScriptedProvider::new(128_000)),
                HarnessSettings::default(),
            )
            .expect("open seed harness");
            let cid = harness
                .create_conversation(ConversationOwnership::Ownerless, None)
                .await
                .expect("conv");
            let tid = harness
                .session()
                .commit(
                    CommitOptions {
                        persistence: Persistence::Immediate,
                    },
                    move |tx| {
                        tx.write(move |w| {
                            w.create_task(
                                "ext.versioned.job",
                                seed_ver,
                                json!({}),
                                json!({}),
                                &TaskCreateOptions {
                                    ownership: TaskOwnership::Conversation,
                                    conversation_id: cid,
                                    background: false,
                                    abandon_on_restart: false,
                                },
                            )
                        })
                    },
                )
                .await
                .expect("create seeded task");
            harness.close().await.expect("close seed");
            tid
        };

        let reporter = StrictReporter::allowing(move |r| {
            r.kind == expected || r.kind == ReportKind::TaskFaulted
        });
        let storage: Arc<dyn Storage> =
            Arc::new(SqliteStorage::open_file(&db).expect("reopen sqlite"));
        let harness = Harness::open_with_options(
            storage,
            clock,
            router_with(ScriptedProvider::new(128_000)),
            HarnessSettings::default(),
            HarnessHostOptions {
                on_wake: None,
                on_report: Some(reporter.callback()),
            },
        )
        .expect("reopen harness");
        harness
            .register_extension(Arc::new(VersionedExt {
                version: reopen_ver,
                fail_migrate,
            }))
            .expect("register versioned ext");
        harness.run_until_idle().await.expect("run reopen");

        let reports = reporter.snapshot();
        assert!(
            reports
                .iter()
                .any(|r| r.kind == expected && r.task_id == Some(tid)),
            "expected {expected:?} for task {tid:?}, got {reports:?}"
        );
        harness.close().await.expect("close reopen");
        cleanup_db(&db);
    }
}

#[tokio::test]
async fn storage_failure_on_commit_emits_storage_failed_report_kind() {
    let inner = Arc::new(SqliteStorage::open_in_memory().expect("open sqlite"));
    let faulty = Arc::new(FaultInjectingStorage::new(inner));
    let faulty_storage: Arc<dyn Storage> = Arc::<FaultInjectingStorage>::clone(&faulty);
    let clock = Arc::new(SimClock::new(6_000));
    let reporter = StrictReporter::allowing(|r| r.kind == ReportKind::StorageFailed);
    let harness = Harness::open_with_options(
        faulty_storage,
        clock,
        router_with(ScriptedProvider::new(128_000)),
        HarnessSettings::default(),
        HarnessHostOptions {
            on_wake: None,
            on_report: Some(reporter.callback()),
        },
    )
    .expect("open harness");

    let cid = harness.root().await.expect("root");
    faulty.fail_next_commits_fatally(1);
    let err = harness
        .submit(
            cid,
            input_draft("boom", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
        )
        .await;
    assert!(err.is_err(), "submit must fail when storage rejects commit");

    let reports = reporter.snapshot();
    assert!(
        reports.iter().any(|r| r.kind == ReportKind::StorageFailed),
        "expected ReportKind::StorageFailed on commit failure, got {reports:?}"
    );
    let _close = harness.close().await;
}
