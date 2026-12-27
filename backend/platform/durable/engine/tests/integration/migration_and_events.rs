#![expect(
    clippy::expect_used,
    reason = "integration tests assert loudly on setup and invariant violations"
)]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use pcode_backend_core::SimClock;
use pcode_delta::{JsonObject, JsonValue, NonEmptyPath, Op, Segment};
use pcode_durable_engine::{
    BoxFuture, CommitOptions, ConversationDocPolicy, ConversationOwnership, DocumentAddress,
    DocumentScope, DocumentScopeKind, DocumentSpec, DurableEvent, DurableEventSink,
    LatestForkPolicy, NextTaskState, Session, SessionError, SessionOptions, TaskCreateOptions,
    TaskEnvelopeState, TaskHandler, TaskOutcome, TaskOwnership, TaskRecord, TaskRegistry,
    TaskRuntime, TaskScheduler, TaskStatus, WakeReason,
};
use pcode_durable_sqlite::SqliteStorage;
use serde_json::json;

#[derive(Debug, Default)]
struct RecordingSink {
    events: Mutex<Vec<DurableEvent>>,
}

impl RecordingSink {
    fn snapshot(&self) -> Vec<DurableEvent> {
        self.events.lock().map_or_default(|g| g.clone())
    }
}

impl DurableEventSink for RecordingSink {
    fn emit(&self, event: DurableEvent) {
        if let Ok(mut guard) = self.events.lock() {
            guard.push(event);
        }
    }
}

struct CountingMigratingHandler {
    kind: &'static str,
    version: u32,
    fail_with: Option<&'static str>,
    migrate_calls: Arc<AtomicUsize>,
}

impl TaskHandler for CountingMigratingHandler {
    fn kind(&self) -> &str {
        self.kind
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
        if let Some(msg) = self.fail_with {
            return Err(SessionError::InvalidTaskState {
                detail: format!("{msg} (from v{from_version})"),
            });
        }
        Ok((input, checkpoint))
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
                .commit_with_read(
                    CommitOptions::default(),
                    |_tx, _rec| Ok(()),
                    |_w, _rec, ()| {
                        Ok((
                            (),
                            Some(NextTaskState::Terminal {
                                outcome: TaskOutcome::Aborted {
                                    reason: None,
                                    result: None,
                                },
                            }),
                        ))
                    },
                )
                .await
        })
    }
}

fn open_session(clock: Arc<SimClock>) -> Session {
    let storage = Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    Session::open(
        storage,
        SessionOptions {
            clock,
            read_only: false,
            document_retention_ms: 600_000,
            default_persist_within_ms: 100,
        },
    )
    .expect("open session")
}

#[tokio::test]
async fn migrate_runs_at_most_once_per_reservation_and_emits_outdated_once() {
    let clock = Arc::new(SimClock::new(1_000));
    let session = open_session(clock);
    let sink = Arc::new(RecordingSink::default());

    let (t_ok, t_outdated) = session
        .commit(CommitOptions::default(), |tx| {
            tx.write(|w| {
                let cid = w.create_conversation(ConversationOwnership::Ownerless)?;
                let opts = TaskCreateOptions {
                    ownership: TaskOwnership::Conversation,
                    conversation_id: cid,
                    background: false,
                    abandon_on_restart: false,
                };
                let t_ok =
                    w.create_task("app.migrate_ok", 1, json!({}), json!({ "s": 0 }), &opts)?;
                let t_outdated =
                    w.create_task("app.outdated", 3, json!({}), json!({ "s": 0 }), &opts)?;
                Ok((t_ok, t_outdated))
            })
        })
        .await
        .expect("seed tasks");

    let migrate_calls = Arc::new(AtomicUsize::new(0));
    let registry = TaskRegistry::new();
    let _gen1 = registry
        .register(Arc::new(CountingMigratingHandler {
            kind: "app.migrate_ok",
            version: 2,
            fail_with: None,
            migrate_calls: Arc::clone(&migrate_calls),
        }))
        .expect("register migrate_ok");
    let _gen2 = registry
        .register(Arc::new(CountingMigratingHandler {
            kind: "app.outdated",
            version: 2,
            fail_with: None,
            migrate_calls: Arc::new(AtomicUsize::new(0)),
        }))
        .expect("register outdated");

    let event_sink_ref = Arc::clone(&sink);
    let event_sink: Arc<dyn DurableEventSink> = event_sink_ref;
    let scheduler = TaskScheduler::new(
        session.clone(),
        registry,
        pcode_durable_engine::SchedulerOptions {
            event_sink: Some(event_sink),
            ..pcode_durable_engine::SchedulerOptions::default()
        },
    );

    scheduler.run_until_idle().await.expect("run until idle");
    assert_eq!(
        migrate_calls.load(Ordering::SeqCst),
        1,
        "handler.migrate must run at most once per reservation cycle"
    );
    let rec = session
        .get_task_published(t_ok)
        .await
        .expect("get task")
        .expect("task exists");
    assert_eq!(rec.status(), TaskStatus::Terminal);

    let _w = scheduler.wake().await.expect("wake");
    scheduler.run_until_idle().await.expect("second pass");
    let events = sink.snapshot();
    assert_eq!(
        events,
        vec![DurableEvent::TaskOutdated {
            task_id: t_outdated,
            task_kind: "app.outdated".to_owned(),
            task_version: 3,
            handler_version: 2,
        }],
        "TaskOutdated must be emitted once per (task_id, task_version, def_gen)"
    );
    scheduler.close().await.expect("close");
}

#[tokio::test]
async fn migration_failure_emits_detail_and_fail_closed_settles_terminal() {
    let clock = Arc::new(SimClock::new(2_000));
    let session = open_session(clock);
    let sink = Arc::new(RecordingSink::default());

    let task_id = session
        .commit(CommitOptions::default(), |tx| {
            tx.write(|w| {
                let cid = w.create_conversation(ConversationOwnership::Ownerless)?;
                w.create_task(
                    "app.migrate_fail",
                    1,
                    json!({}),
                    json!({ "s": 0 }),
                    &TaskCreateOptions {
                        ownership: TaskOwnership::Conversation,
                        conversation_id: cid,
                        background: false,
                        abandon_on_restart: false,
                    },
                )
            })
        })
        .await
        .expect("seed failing task");

    let migrate_calls = Arc::new(AtomicUsize::new(0));
    let registry = TaskRegistry::new();
    let _gen = registry
        .register(Arc::new(CountingMigratingHandler {
            kind: "app.migrate_fail",
            version: 2,
            fail_with: Some("schema incompatible"),
            migrate_calls: Arc::clone(&migrate_calls),
        }))
        .expect("register migrate_fail");

    let event_sink_ref = Arc::clone(&sink);
    let event_sink: Arc<dyn DurableEventSink> = event_sink_ref;
    let scheduler = TaskScheduler::new(
        session.clone(),
        registry,
        pcode_durable_engine::SchedulerOptions {
            event_sink: Some(event_sink),
            fail_closed_on_migration_error: true,
            ..pcode_durable_engine::SchedulerOptions::default()
        },
    );

    scheduler.run_until_idle().await.expect("run until idle");
    assert_eq!(migrate_calls.load(Ordering::SeqCst), 1);

    let events = sink.snapshot();
    assert_eq!(events.len(), 1);
    assert!(matches!(
        events.first(),
        Some(DurableEvent::MigrationFailed {
            task_id: id,
            task_kind,
            from_version: 1,
            to_version: 2,
            detail,
        }) if *id == task_id && task_kind == "app.migrate_fail" && detail.contains("schema incompatible")
    ));

    let rec = session
        .get_task_published(task_id)
        .await
        .expect("get task")
        .expect("task exists");
    assert_eq!(rec.status(), TaskStatus::Terminal);
    assert!(matches!(
        rec.envelope,
        TaskEnvelopeState::Terminal {
            outcome: TaskOutcome::Faulted { ref error }
        } if error
            .detail
            .as_ref()
            .and_then(|d| d.get("reason"))
            .and_then(JsonValue::as_str)
            == Some("migration_failed")
    ));
    scheduler.close().await.expect("close");
}

#[tokio::test]
async fn doc_change_apply_ops_supports_ryow_and_emits_delta_ops() {
    let clock = Arc::new(SimClock::new(3_000));
    let session = open_session(clock);
    let mut initial = JsonObject::new();
    initial.insert("text".to_owned(), json!("hi"));
    initial.insert("count".to_owned(), json!(0));
    let spec = DocumentSpec {
        kind: "app.stream".to_owned(),
        version: 1,
        scope_kind: DocumentScopeKind::Conversation(ConversationDocPolicy::Latest {
            fork: LatestForkPolicy::Initial,
        }),
        initial,
        checkpoint_when: Arc::new(|_, _, _| false),
    };

    let (cid, doc_id) = session
        .commit(CommitOptions::default(), {
            let spec_c = spec.clone();
            move |tx| {
                tx.write(move |w| {
                    let cid = w.create_conversation(ConversationOwnership::Ownerless)?;
                    let did = w.create_doc(
                        &spec_c,
                        DocumentScope::Conversation {
                            conversation_id: cid,
                            policy: ConversationDocPolicy::Latest {
                                fork: LatestForkPolicy::Initial,
                            },
                        },
                        None,
                    )?;
                    Ok((cid, did))
                })
            }
        })
        .await
        .expect("create doc");

    let addr = DocumentAddress::try_new(
        "app.stream",
        pcode_durable_engine::DocumentScopeKey::Conversation(cid),
        None,
    )
    .expect("address");
    let mut watch = session
        .watch_doc(&addr)
        .await
        .expect("watch")
        .expect("watch exists");

    let text_path = NonEmptyPath::single(Segment::key("text").expect("seg"));
    let count_path = NonEmptyPath::single(Segment::key("count").expect("seg"));
    let status_path = NonEmptyPath::single(Segment::key("status").expect("seg"));

    session
        .commit(CommitOptions::default(), move |tx| {
            tx.write(move |w| {
                w.change_doc(doc_id, &spec, |c| {
                    c.apply_ops(&[
                        Op::AppendString {
                            path: text_path.clone(),
                            text: "!".to_owned(),
                        },
                        Op::Set {
                            path: count_path.clone(),
                            value: json!(7),
                        },
                        Op::Set {
                            path: status_path.clone(),
                            value: json!("active"),
                        },
                    ])?;
                    assert_eq!(
                        c.state().get("text").and_then(JsonValue::as_str),
                        Some("hi!")
                    );
                    assert_eq!(c.state().get("count").and_then(JsonValue::as_i64), Some(7));
                    assert_eq!(
                        c.state().get("status").and_then(JsonValue::as_str),
                        Some("active")
                    );
                    Ok(())
                })
            })
        })
        .await
        .expect("apply_ops commit");

    let frame = watch.next_frame().await.expect("frame");
    assert_eq!(
        frame.ops.len(),
        3,
        "must preserve exact ops without full diff"
    );
    assert_eq!(
        frame.value.get("text").map(JsonValue::as_str),
        Some(Some("hi!"))
    );
    assert_eq!(
        frame.value.get("count").and_then(JsonValue::as_i64),
        Some(7)
    );
    session.close().await.expect("close");
}
