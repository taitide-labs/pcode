#![expect(
    clippy::expect_used,
    clippy::too_many_lines,
    reason = "red-team durable scheduler tests fail loudly on unexpected state or missing events"
)]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use pcode_backend_core::SimClock;
use pcode_delta::JsonValue;
use pcode_durable_engine::{
    BoxFuture, CommitOptions, ConversationOwnership, DurableEvent, DurableEventSink, NextTaskState,
    SchedulerOptions, Session, SessionError, SessionOptions, Storage, TaskCreateOptions,
    TaskEnvelopeState, TaskHandler, TaskOutcome, TaskOwnership, TaskRecord, TaskRegistry,
    TaskRuntime, TaskScheduler, TaskStatus, WakeReason,
};
use pcode_durable_sqlite::{FaultInjectingStorage, SqliteStorage};
use serde_json::json;

fn bind_matrix_case(id: &str) {
    assert_ne!(id, "", "matrix case ID must be non-empty");
}

#[derive(Debug, Default)]
struct StrictEventSink {
    events: Mutex<Vec<DurableEvent>>,
}

impl StrictEventSink {
    fn snapshot(&self) -> Vec<DurableEvent> {
        self.events.lock().map_or_default(|g| g.clone())
    }
}

impl DurableEventSink for StrictEventSink {
    fn emit(&self, event: DurableEvent) {
        if let Ok(mut guard) = self.events.lock() {
            guard.push(event);
        }
    }
}

struct MigratingTask {
    kind: &'static str,
    version: u32,
    fail_detail: Option<&'static str>,
    migrate_calls: Arc<AtomicUsize>,
}

impl TaskHandler for MigratingTask {
    fn kind(&self) -> &str {
        self.kind
    }

    fn version(&self) -> u32 {
        self.version
    }

    fn initial_checkpoint(&self, _input: &JsonValue) -> Result<JsonValue, SessionError> {
        Ok(json!({ "s": 0 }))
    }

    fn migrate(
        &self,
        _input: JsonValue,
        _checkpoint: JsonValue,
        from_version: u32,
    ) -> Result<(JsonValue, JsonValue), SessionError> {
        self.migrate_calls.fetch_add(1, Ordering::SeqCst);
        if let Some(detail) = self.fail_detail {
            return Err(SessionError::InvalidTaskState {
                detail: format!("{detail}:v{from_version}"),
            });
        }
        Ok((json!({}), json!({ "s": 1 })))
    }

    fn run_phase<'a>(
        &'a self,
        _task: &'a TaskRecord,
        _checkpoint: &'a JsonValue,
        _wake: Option<&'a WakeReason>,
        runtime: &'a TaskRuntime,
    ) -> BoxFuture<'a, Result<(), SessionError>> {
        Box::pin(async move {
            runtime
                .commit(CommitOptions::default(), |_w, _cur| {
                    Ok(Some(NextTaskState::Terminal {
                        outcome: TaskOutcome::Completed {
                            result: json!({ "ok": true }),
                        },
                    }))
                })
                .await
        })
    }

    fn run_abort<'a>(
        &'a self,
        _task: &'a TaskRecord,
        _checkpoint: &'a JsonValue,
        runtime: &'a TaskRuntime,
    ) -> BoxFuture<'a, Result<(), SessionError>> {
        Box::pin(async move {
            runtime
                .commit(CommitOptions::default(), |_w, _cur| {
                    Ok(Some(NextTaskState::Terminal {
                        outcome: TaskOutcome::Aborted {
                            reason: Some("aborted".to_owned()),
                            result: None,
                        },
                    }))
                })
                .await
        })
    }
}

fn open_faultable_session(clock: Arc<SimClock>) -> (Session, Arc<FaultInjectingStorage>) {
    let base: Arc<dyn Storage> = Arc::new(SqliteStorage::open_in_memory().expect("open sqlite"));
    let faultable = Arc::new(FaultInjectingStorage::new(base));
    let storage: Arc<dyn Storage> = Arc::<FaultInjectingStorage>::clone(&faultable);
    let session = Session::open(
        storage,
        SessionOptions {
            clock,
            read_only: false,
            document_retention_ms: 600_000,
            default_persist_within_ms: 100,
        },
    )
    .expect("open session");
    (session, faultable)
}

#[tokio::test]
async fn scheduler_reports_migration_failed_outdated_and_storage_failed_fail_closed() {
    bind_matrix_case("DURABLE-L4-MIGRATION-AND-STORAGE-REPORTS");

    let clock = Arc::new(SimClock::new(5_000));
    let (session, faultable) = open_faultable_session(clock);
    let sink = Arc::new(StrictEventSink::default());

    let (t_fail, t_old, _t_storage) = session
        .commit(CommitOptions::default(), |tx| {
            tx.write(|w| {
                let cid = w.create_conversation(ConversationOwnership::Ownerless)?;
                let opts = TaskCreateOptions {
                    ownership: TaskOwnership::Conversation,
                    conversation_id: cid,
                    background: false,
                    abandon_on_restart: false,
                };
                let t_fail =
                    w.create_task("rt.mig_fail", 1, json!({}), json!({ "s": 0 }), &opts)?;
                let t_old = w.create_task("rt.too_old", 9, json!({}), json!({ "s": 0 }), &opts)?;
                let t_storage =
                    w.create_task("rt.storage", 1, json!({}), json!({ "s": 0 }), &opts)?;
                Ok((t_fail, t_old, t_storage))
            })
        })
        .await
        .expect("seed tasks");

    let migrate_calls = Arc::new(AtomicUsize::new(0));
    let registry = TaskRegistry::new();
    let _g1 = registry
        .register(Arc::new(MigratingTask {
            kind: "rt.mig_fail",
            version: 2,
            fail_detail: Some("incompatible_payload"),
            migrate_calls: Arc::clone(&migrate_calls),
        }))
        .expect("register mig_fail");
    let _g2 = registry
        .register(Arc::new(MigratingTask {
            kind: "rt.too_old",
            version: 2,
            fail_detail: None,
            migrate_calls: Arc::new(AtomicUsize::new(0)),
        }))
        .expect("register too_old");

    let sink_dyn: Arc<dyn DurableEventSink> = Arc::<StrictEventSink>::clone(&sink);
    let scheduler = TaskScheduler::new(
        session.clone(),
        registry.clone(),
        SchedulerOptions {
            event_sink: Some(sink_dyn),
            fail_closed_on_migration_error: true,
            ..SchedulerOptions::default()
        },
    );

    scheduler.run_until_idle().await.expect("first idle pass");
    assert_eq!(
        migrate_calls.load(Ordering::SeqCst),
        1,
        "migrate() must be invoked exactly once when migration fails"
    );

    let fail_rec = session
        .get_task_published(t_fail)
        .await
        .expect("get failed task")
        .expect("failed task exists");
    assert_eq!(
        fail_rec.status(),
        TaskStatus::Terminal,
        "fail-closed migration error must terminate task instead of wedging Blocked"
    );
    assert!(
        matches!(
            fail_rec.envelope,
            TaskEnvelopeState::Terminal {
                outcome: TaskOutcome::Faulted { .. }
            }
        ),
        "fail-closed migration error must settle task as Faulted"
    );

    let _g3 = registry
        .register(Arc::new(MigratingTask {
            kind: "rt.storage",
            version: 1,
            fail_detail: None,
            migrate_calls: Arc::new(AtomicUsize::new(0)),
        }))
        .expect("register storage task");

    faultable.fail_next_commits_fatally(1);
    let _woken = scheduler.wake().await.expect("wake scheduler");
    let _run_res = scheduler.run_until_idle().await;

    let events = sink.snapshot();
    assert!(
        events.iter().any(|ev| matches!(
            ev,
            DurableEvent::MigrationFailed { task_id, from_version: 1, to_version: 2, detail, .. }
                if *task_id == t_fail && detail.contains("incompatible_payload")
        )),
        "expected MigrationFailed event for t_fail, got: {events:?}"
    );
    assert!(
        events.iter().any(|ev| matches!(
            ev,
            DurableEvent::TaskOutdated { task_id, task_version: 9, handler_version: 2, .. }
                if *task_id == t_old
        )),
        "expected TaskOutdated event for t_old, got: {events:?}"
    );
    assert!(
        events
            .iter()
            .any(|ev| matches!(ev, DurableEvent::StorageFailed { .. })),
        "expected StorageFailed event after fatal storage injection, got: {events:?}"
    );

    let _close_res = scheduler.close().await;
}
