use crate::support::bind_matrix_case;
use pcode_backend_core::{Clock, SimClock};
use pcode_delta::JsonValue;
use pcode_durable_core::{
    NextTaskState, SessionError, Storage, TaskCreateOptions, TaskOutcome, TaskOwnership,
    TaskRecord, WakeReason,
};
use pcode_durable_engine::{
    BoxFuture, CommitOptions, SchedulerOptions, Session, SessionOptions, TaskHandler, TaskRegistry,
    TaskRuntime, TaskScheduler,
};
use pcode_durable_sqlite::SqliteStorage;
use serde_json::json;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

fn temp_db_path(label: &str) -> PathBuf {
    let seq = TMP_SEQ.fetch_add(1, Ordering::SeqCst);
    std::env::temp_dir().join(format!(
        "pcode-durable-engine-{label}-{}-{seq}.sqlite",
        std::process::id()
    ))
}

fn cleanup_db(path: &Path) {
    let _db = std::fs::remove_file(path);
    let _wal = std::fs::remove_file(path.with_extension("sqlite-wal"));
    let _shm = std::fs::remove_file(path.with_extension("sqlite-shm"));
}

fn session_opts(clock: Arc<dyn Clock>) -> SessionOptions {
    SessionOptions {
        clock,
        read_only: false,
        document_retention_ms: 60_000,
        default_persist_within_ms: 250,
    }
}

struct MigratingTaskHandler {
    version: u32,
    migrate_calls: Arc<AtomicUsize>,
    saw_v2_on_run: Arc<AtomicBool>,
}

impl TaskHandler for MigratingTaskHandler {
    fn kind(&self) -> &'static str {
        "app.mig_disk"
    }

    fn version(&self) -> u32 {
        self.version
    }

    fn initial_checkpoint(&self, _input: &JsonValue) -> Result<JsonValue, SessionError> {
        Ok(json!({ "step": 0 }))
    }

    fn migrate(
        &self,
        input: JsonValue,
        checkpoint: JsonValue,
        from_version: u32,
    ) -> Result<(JsonValue, JsonValue), SessionError> {
        self.migrate_calls.fetch_add(1, Ordering::SeqCst);
        if from_version != 1 {
            return Err(SessionError::InvalidTaskState {
                detail: format!("expected migration from v1, got v{from_version}"),
            });
        }
        let seed = input
            .get("seed")
            .and_then(JsonValue::as_str)
            .unwrap_or("missing");
        let step = checkpoint
            .get("step")
            .and_then(JsonValue::as_i64)
            .unwrap_or(0);
        Ok((
            json!({ "seedV2": format!("{seed}-v2") }),
            json!({ "stepV2": step + 10 }),
        ))
    }

    fn run_phase<'a>(
        &'a self,
        task: &'a TaskRecord,
        checkpoint: &'a JsonValue,
        _wake: Option<&'a WakeReason>,
        runtime: &'a TaskRuntime,
    ) -> BoxFuture<'a, Result<(), SessionError>> {
        Box::pin(async move {
            let seed_v2 = task.input.get("seedV2").and_then(JsonValue::as_str);
            let step_v2 = checkpoint.get("stepV2").and_then(JsonValue::as_i64);
            assert_eq!(
                seed_v2,
                Some("alpha-v2"),
                "run_phase must observe migrated v2 input"
            );
            assert_eq!(
                step_v2,
                Some(11),
                "run_phase must observe migrated v2 checkpoint"
            );
            assert_eq!(task.version, 2, "run_phase must observe version 2");
            self.saw_v2_on_run.store(true, Ordering::SeqCst);
            runtime
                .commit_with_read(
                    CommitOptions::default(),
                    |_tx, _rec| Ok(()),
                    |_w, _rec, ()| {
                        Ok((
                            (),
                            Some(NextTaskState::Terminal {
                                outcome: TaskOutcome::Completed {
                                    result: json!({ "ok": true }),
                                },
                            }),
                        ))
                    },
                )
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

#[tokio::test]
async fn disk_sqlite_task_migration_persists_version_and_input_across_reopen() {
    bind_matrix_case("DURABLE-L4-DISK-MIGRATION-PERSISTENCE");
    let db_path = temp_db_path("task-migration-disk");
    cleanup_db(&db_path);
    let clock: Arc<dyn Clock> = Arc::new(SimClock::new(1_000));

    let tid = {
        let storage = Arc::new(SqliteStorage::open_file(&db_path).expect("open sqlite"));
        let session = Session::open(storage, session_opts(Arc::clone(&clock))).expect("open");
        let tid = session
            .commit(CommitOptions::default(), |tx| {
                tx.write(|w| {
                    let cid = w.create_root_conversation()?.id;
                    let opts = TaskCreateOptions {
                        conversation_id: cid,
                        ownership: TaskOwnership::Conversation,
                        background: false,
                        abandon_on_restart: false,
                    };
                    w.create_task(
                        "app.mig_disk",
                        1,
                        json!({ "seed": "alpha" }),
                        json!({ "step": 1 }),
                        &opts,
                    )
                })
            })
            .await
            .expect("create v1 task");
        session.close().await.expect("close session 1");
        tid
    };

    {
        let storage = Arc::new(SqliteStorage::open_file(&db_path).expect("reopen sqlite #1"));
        let session = Session::open(
            Arc::<SqliteStorage>::clone(&storage),
            session_opts(Arc::clone(&clock)),
        )
        .expect("reopen session #1");
        let registry = TaskRegistry::new();
        let migrate_calls = Arc::new(AtomicUsize::new(0));
        let saw_v2 = Arc::new(AtomicBool::new(false));
        let _gen = registry
            .register(Arc::new(MigratingTaskHandler {
                version: 2,
                migrate_calls: Arc::clone(&migrate_calls),
                saw_v2_on_run: Arc::clone(&saw_v2),
            }))
            .expect("register v2 handler");
        let sched = TaskScheduler::new(session.clone(), registry, SchedulerOptions::default());
        sched.run_until_idle().await.expect("run until idle #1");
        assert_eq!(migrate_calls.load(Ordering::SeqCst), 1, "migrate runs once");
        assert!(saw_v2.load(Ordering::SeqCst), "handler saw v2 state");
        sched.close().await.expect("close scheduler #1");
        session.close().await.expect("close session #1");
    }

    let storage2 = Arc::new(SqliteStorage::open_file(&db_path).expect("reopen sqlite #2"));
    let persisted = storage2
        .get_task(tid)
        .expect("load task from disk")
        .expect("task exists");
    assert_eq!(persisted.version, 2, "persisted task version must be 2");
    assert_eq!(
        persisted.input,
        json!({ "seedV2": "alpha-v2" }),
        "persisted task input must be migrated v2 payload"
    );

    let session2 = Session::open(storage2, session_opts(clock)).expect("reopen session #2");
    let registry2 = TaskRegistry::new();
    let migrate_calls_after = Arc::new(AtomicUsize::new(0));
    let _gen2 = registry2
        .register(Arc::new(MigratingTaskHandler {
            version: 2,
            migrate_calls: Arc::clone(&migrate_calls_after),
            saw_v2_on_run: Arc::new(AtomicBool::new(false)),
        }))
        .expect("register v2 handler on reopen");
    let sched2 = TaskScheduler::new(session2.clone(), registry2, SchedulerOptions::default());
    sched2.run_until_idle().await.expect("run until idle #2");
    assert_eq!(
        migrate_calls_after.load(Ordering::SeqCst),
        0,
        "migrate must NOT be re-invoked after reopen"
    );
    sched2.close().await.expect("close scheduler #2");
    session2.close().await.expect("close session #2");
    cleanup_db(&db_path);
}
