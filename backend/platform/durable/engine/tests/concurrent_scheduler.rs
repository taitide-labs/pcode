use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use pcode_backend_core::SimClock;
use pcode_delta::{JsonObject, JsonValue, NonEmptyPath, Segment};
use pcode_durable_engine::{
    AbortReason, AbortScope, BoxFuture, CommitOptions, ConversationDocPolicy, ConversationId,
    ConversationOwnership, DocumentAddress, DocumentId, DocumentPoint, DocumentScope,
    DocumentScopeKey, DocumentScopeKind, DocumentSpec, EntryDraft, EntryHead, LatestForkPolicy,
    NextTaskState, Persistence, SchedulerOptions, Session, SessionError, SessionOptions, Storage,
    TaskCreateOptions, TaskEnvelopeData, TaskHandler, TaskId, TaskOutcome, TaskOwnership,
    TaskRecord, TaskRegistry, TaskRuntime, TaskScheduler, TaskStatus, Wake, WakeReason,
};
use pcode_durable_sqlite::SqliteStorage;
use serde_json::json;
use tokio::sync::{Barrier, Notify};

fn session_opts(clock: Arc<SimClock>, read_only: bool) -> SessionOptions {
    SessionOptions {
        clock,
        read_only,
        document_retention_ms: 600_000,
        default_persist_within_ms: 1_000,
    }
}

struct BarrierHandler {
    barrier: Arc<Barrier>,
}

impl TaskHandler for BarrierHandler {
    fn kind(&self) -> &'static str {
        "app.barrier"
    }

    fn version(&self) -> u32 {
        1
    }

    fn initial_checkpoint(&self, _input: &JsonValue) -> Result<JsonValue, SessionError> {
        Ok(json!({"phase": "wait"}))
    }

    fn run_phase<'a>(
        &'a self,
        task: &'a TaskRecord,
        _checkpoint: &'a JsonValue,
        _wake: Option<&'a WakeReason>,
        runtime: &'a TaskRuntime,
    ) -> BoxFuture<'a, Result<(), SessionError>> {
        let barrier = Arc::clone(&self.barrier);
        let label = task
            .input
            .get("label")
            .and_then(JsonValue::as_str)
            .unwrap_or("unknown")
            .to_owned();
        Box::pin(async move {
            let _ = barrier.wait().await;
            runtime
                .commit(CommitOptions::default(), move |_tx, _cur| {
                    Ok(Some(NextTaskState::Terminal {
                        outcome: TaskOutcome::Completed {
                            result: json!({"label": label}),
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
                .commit(CommitOptions::default(), |_tx, _cur| {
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
async fn concurrent_join_set_executes_multiple_tasks_in_parallel_across_barrier() {
    let storage = Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    let clock = Arc::new(SimClock::new(1_000));
    let session = Session::open(storage, session_opts(clock, false)).expect("open session");

    let barrier = Arc::new(Barrier::new(2));
    let registry = TaskRegistry::new();
    let _gen = registry
        .register(Arc::new(BarrierHandler { barrier }))
        .expect("register barrier handler");

    let scheduler = TaskScheduler::new(session.clone(), registry, SchedulerOptions::default());

    let (t1, t2) = session
        .commit(CommitOptions::default(), async move |tx| {
            tx.write(|w| {
                let cid = w.create_conversation(ConversationOwnership::Ownerless)?;
                let opts = TaskCreateOptions {
                    ownership: TaskOwnership::Conversation,
                    conversation_id: cid,
                    background: false,
                    abandon_on_restart: false,
                };
                let t1 = w.create_task(
                    "app.barrier",
                    1,
                    json!({"label": "first"}),
                    json!({"phase": "wait"}),
                    &opts,
                )?;
                let t2 = w.create_task(
                    "app.barrier",
                    1,
                    json!({"label": "second"}),
                    json!({"phase": "wait"}),
                    &opts,
                )?;
                Ok((t1, t2))
            })
        })
        .await
        .expect("create barrier tasks");

    scheduler.resume().expect("resume concurrent driver");
    assert!(
        scheduler.is_running(),
        "scheduler must report running after resume"
    );

    let step_conflict = scheduler.step_once().await;
    assert!(
        matches!(
            step_conflict,
            Err(SessionError::SchedulerModeConflict { .. })
        ),
        "step_once must reject calls while concurrent driver is active"
    );

    let (r1, r2) = tokio::time::timeout(Duration::from_secs(2), async {
        tokio::join!(scheduler.wait_for_task(t1), scheduler.wait_for_task(t2))
    })
    .await
    .expect("two tasks must pass barrier concurrently without deadlocking");

    assert_eq!(
        r1,
        Ok(TaskOutcome::Completed {
            result: json!({"label": "first"}),
        }),
        "first task must complete"
    );
    assert_eq!(
        r2,
        Ok(TaskOutcome::Completed {
            result: json!({"label": "second"}),
        }),
        "second task must complete"
    );

    scheduler.close().await.expect("close scheduler");
}

struct CancelWaitHandler {
    started_fg: Arc<Notify>,
    started_bg: Arc<Notify>,
    woke_fg: Arc<AtomicBool>,
    woke_bg: Arc<AtomicBool>,
}

impl TaskHandler for CancelWaitHandler {
    fn kind(&self) -> &'static str {
        "app.cancel_wait"
    }

    fn version(&self) -> u32 {
        1
    }

    fn initial_checkpoint(&self, _input: &JsonValue) -> Result<JsonValue, SessionError> {
        Ok(json!({"phase": "block"}))
    }

    fn run_phase<'a>(
        &'a self,
        task: &'a TaskRecord,
        _checkpoint: &'a JsonValue,
        _wake: Option<&'a WakeReason>,
        runtime: &'a TaskRuntime,
    ) -> BoxFuture<'a, Result<(), SessionError>> {
        let is_bg = task.background;
        let started = if is_bg {
            Arc::clone(&self.started_bg)
        } else {
            Arc::clone(&self.started_fg)
        };
        let woke = if is_bg {
            Arc::clone(&self.woke_bg)
        } else {
            Arc::clone(&self.woke_fg)
        };
        Box::pin(async move {
            let token = runtime.cancel_token();
            started.notify_waiters();
            token.cancelled().await;
            woke.store(runtime.is_cancelled(), Ordering::SeqCst);
            Ok(())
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
                .commit(CommitOptions::default(), |_tx, _cur| {
                    Ok(Some(NextTaskState::Terminal {
                        outcome: TaskOutcome::Aborted {
                            reason: Some("cancelled_live".to_owned()),
                            result: None,
                        },
                    }))
                })
                .await
        })
    }
}

async fn seed_fg_and_bg_cancel_tasks(
    session: &Session,
) -> Result<(ConversationId, TaskId, TaskId), SessionError> {
    session
        .commit(CommitOptions::default(), async move |tx| {
            tx.write(|w| {
                let cid = w.create_conversation(ConversationOwnership::Ownerless)?;
                let t_fg = w.create_task(
                    "app.cancel_wait",
                    1,
                    json!({}),
                    json!({"phase": "block"}),
                    &TaskCreateOptions {
                        ownership: TaskOwnership::Conversation,
                        conversation_id: cid,
                        background: false,
                        abandon_on_restart: false,
                    },
                )?;
                let t_bg = w.create_task(
                    "app.cancel_wait",
                    1,
                    json!({}),
                    json!({"phase": "block"}),
                    &TaskCreateOptions {
                        ownership: TaskOwnership::Conversation,
                        conversation_id: cid,
                        background: true,
                        abandon_on_restart: false,
                    },
                )?;
                Ok((cid, t_fg, t_bg))
            })
        })
        .await
}

#[tokio::test]
async fn abort_conversation_wakes_cancel_token_immediately_and_respects_scope() {
    let storage = Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    let clock = Arc::new(SimClock::new(2_000));
    let session = Session::open(storage, session_opts(clock, false)).expect("open session");

    let started_fg = Arc::new(Notify::new());
    let started_bg = Arc::new(Notify::new());
    let woke_fg = Arc::new(AtomicBool::new(false));
    let woke_bg = Arc::new(AtomicBool::new(false));

    let registry = TaskRegistry::new();
    let _gen = registry
        .register(Arc::new(CancelWaitHandler {
            started_fg: Arc::clone(&started_fg),
            started_bg: Arc::clone(&started_bg),
            woke_fg: Arc::clone(&woke_fg),
            woke_bg: Arc::clone(&woke_bg),
        }))
        .expect("register cancel handler");
    let scheduler = TaskScheduler::new(session.clone(), registry, SchedulerOptions::default());

    let (cid, t_fg, t_bg) = seed_fg_and_bg_cancel_tasks(&session)
        .await
        .expect("create tasks");

    let fg_notified = started_fg.notified();
    let bg_notified = started_bg.notified();
    tokio::pin!(fg_notified);
    tokio::pin!(bg_notified);
    fg_notified.as_mut().enable();
    bg_notified.as_mut().enable();

    scheduler.resume().expect("resume driver");
    tokio::time::timeout(Duration::from_secs(2), async {
        fg_notified.await;
        bg_notified.await;
    })
    .await
    .expect("both tasks must enter run_phase concurrently");

    let marked_fg = scheduler
        .abort_conversation(cid, AbortScope::ForegroundOnly)
        .await
        .expect("abort foreground tasks");
    assert_eq!(marked_fg, vec![t_fg], "only foreground task marked");

    let fg_outcome = tokio::time::timeout(Duration::from_secs(2), scheduler.wait_for_task(t_fg))
        .await
        .expect("foreground task must settle after live cancel")
        .expect("wait foreground");
    assert_eq!(
        fg_outcome,
        TaskOutcome::Aborted {
            reason: Some("cancelled_live".to_owned()),
            result: None,
        },
        "foreground task must commit aborted outcome"
    );
    assert!(woke_fg.load(Ordering::SeqCst), "fg CancelToken woke live");
    assert!(
        !woke_bg.load(Ordering::SeqCst),
        "bg task uncancelled under ForegroundOnly"
    );

    let marked_bg = scheduler
        .abort_conversation(cid, AbortScope::IncludeBackground)
        .await
        .expect("abort including background");
    assert_eq!(marked_bg, vec![t_bg], "background task marked");

    let bg_outcome = tokio::time::timeout(Duration::from_secs(2), scheduler.wait_for_task(t_bg))
        .await
        .expect("background task must settle after live cancel")
        .expect("wait background");
    assert_eq!(
        bg_outcome,
        TaskOutcome::Aborted {
            reason: Some("cancelled_live".to_owned()),
            result: None,
        },
        "background task must commit aborted outcome"
    );
    assert!(woke_bg.load(Ordering::SeqCst), "bg CancelToken woke live");
    scheduler.close().await.expect("close scheduler");
}

#[tokio::test]
async fn close_drains_in_flight_via_cancel_token_and_preserves_zero_restarts() {
    let storage: Arc<dyn Storage> =
        Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    let clock = Arc::new(SimClock::new(3_000));
    let session = Session::open(
        Arc::clone(&storage),
        session_opts(Arc::clone(&clock), false),
    )
    .expect("open session");

    let started = Arc::new(Notify::new());
    let unused_bg = Arc::new(Notify::new());
    let saw_cancel = Arc::new(AtomicBool::new(false));
    let unused_woke_bg = Arc::new(AtomicBool::new(false));

    let registry = TaskRegistry::new();
    let _gen = registry
        .register(Arc::new(CancelWaitHandler {
            started_fg: Arc::clone(&started),
            started_bg: unused_bg,
            woke_fg: Arc::clone(&saw_cancel),
            woke_bg: unused_woke_bg,
        }))
        .expect("register handler");

    let scheduler = TaskScheduler::new(session.clone(), registry, SchedulerOptions::default());

    let t1 = session
        .commit(CommitOptions::default(), async move |tx| {
            tx.write(|w| {
                let cid = w.create_conversation(ConversationOwnership::Ownerless)?;
                w.create_task(
                    "app.cancel_wait",
                    1,
                    json!({}),
                    json!({"phase": "block"}),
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
        .expect("create task");

    let started_notified = started.notified();
    tokio::pin!(started_notified);
    started_notified.as_mut().enable();

    let wait_sched = scheduler.clone();
    let waiter = tokio::spawn(async move { wait_sched.wait_for_task(t1).await });

    tokio::time::timeout(Duration::from_secs(2), started_notified)
        .await
        .expect("wait_for_task must auto-resume driver and start task");

    tokio::time::timeout(Duration::from_secs(2), scheduler.close())
        .await
        .expect("close must drain in-flight task without deadlock")
        .expect("close succeeds");

    assert!(
        saw_cancel.load(Ordering::SeqCst),
        "close must trigger live CancelToken"
    );
    let waiter_res = tokio::time::timeout(Duration::from_secs(2), waiter)
        .await
        .expect("wait_for_task must unblock on close")
        .expect("waiter task joins");
    assert_eq!(
        waiter_res,
        Err(SessionError::SessionClosed),
        "wait_for_task must return SessionClosed when session closes"
    );

    let reopened = Session::open(storage, session_opts(clock, false)).expect("reopen session");
    let rec = reopened
        .get_task_published(t1)
        .await
        .expect("get task")
        .expect("task persists");
    assert_eq!(
        rec.status,
        TaskStatus::Pending,
        "clean close must revert running task to Pending"
    );
    assert_eq!(
        rec.restarts, 0,
        "clean close must NOT increment restarts counter"
    );
    assert!(
        !rec.abort_requested,
        "clean close must NOT mark task as abort_requested"
    );
    reopened.close().await.expect("close reopened");
}

struct SimpleCompleteHandler {
    kind: &'static str,
    runs: Arc<AtomicUsize>,
}

impl TaskHandler for SimpleCompleteHandler {
    fn kind(&self) -> &str {
        self.kind
    }

    fn version(&self) -> u32 {
        1
    }

    fn initial_checkpoint(&self, _input: &JsonValue) -> Result<JsonValue, SessionError> {
        Ok(json!({"phase": "run"}))
    }

    fn run_phase<'a>(
        &'a self,
        task: &'a TaskRecord,
        _checkpoint: &'a JsonValue,
        _wake: Option<&'a WakeReason>,
        runtime: &'a TaskRuntime,
    ) -> BoxFuture<'a, Result<(), SessionError>> {
        let runs = Arc::clone(&self.runs);
        let restarts = task.restarts;
        Box::pin(async move {
            runs.fetch_add(1, Ordering::SeqCst);
            runtime
                .commit(CommitOptions::default(), move |_tx, _cur| {
                    Ok(Some(NextTaskState::Terminal {
                        outcome: TaskOutcome::Completed {
                            result: json!({"restarts": restarts}),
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
                .commit(CommitOptions::default(), |_tx, _cur| {
                    Ok(Some(NextTaskState::Terminal {
                        outcome: TaskOutcome::Aborted {
                            reason: Some("abandoned".to_owned()),
                            result: None,
                        },
                    }))
                })
                .await
        })
    }
}

async fn seed_abandon_task(
    storage: &Arc<dyn Storage>,
    clock: &Arc<SimClock>,
) -> Result<(ConversationId, TaskId), SessionError> {
    let s1 = Session::open(Arc::clone(storage), session_opts(Arc::clone(clock), false))?;
    let created = s1
        .commit(CommitOptions::default(), async move |tx| {
            tx.write(|w| {
                let cid = w.create_conversation(ConversationOwnership::Ownerless)?;
                let t_old = w.create_task(
                    "app.ephemeral",
                    1,
                    json!({}),
                    json!({"phase": "run"}),
                    &TaskCreateOptions {
                        ownership: TaskOwnership::Conversation,
                        conversation_id: cid,
                        background: false,
                        abandon_on_restart: true,
                    },
                )?;
                Ok((cid, t_old))
            })
        })
        .await?;
    s1.close().await?;
    Ok(created)
}

#[tokio::test]
async fn read_only_session_skips_recovery_and_blocks_mutations() {
    let storage: Arc<dyn Storage> =
        Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    let clock = Arc::new(SimClock::new(4_000));
    let (cid, _t_old) = seed_abandon_task(&storage, &clock)
        .await
        .expect("seed pre-restart task");

    let ro_session = Session::open(Arc::clone(&storage), session_opts(clock, true))
        .expect("open read-only session");
    let ro_sched = TaskScheduler::new(ro_session, TaskRegistry::new(), SchedulerOptions::default());
    ro_sched
        .reconcile_on_open()
        .await
        .expect("read-only reconcile_on_open is no-op");
    assert_eq!(
        ro_sched.wake().await,
        Ok(Wake {
            active: false,
            at: None
        }),
        "read-only wake must report inactive"
    );
    assert_eq!(
        ro_sched.resume(),
        Err(SessionError::ReadOnlySession),
        "read-only resume rejected"
    );
    assert_eq!(
        ro_sched
            .abort_conversation(cid, AbortScope::ForegroundOnly)
            .await,
        Err(SessionError::ReadOnlySession),
        "read-only abort rejected"
    );
    ro_sched.close().await.expect("close read-only scheduler");
}

#[tokio::test]
async fn abandon_on_restart_watermark_protects_post_open_tasks() {
    let storage: Arc<dyn Storage> =
        Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    let clock = Arc::new(SimClock::new(4_000));
    let (cid, t_old) = seed_abandon_task(&storage, &clock)
        .await
        .expect("seed pre-restart task");

    let s2 = Session::open(
        Arc::clone(&storage),
        session_opts(Arc::clone(&clock), false),
    )
    .expect("open session 2");
    let registry = TaskRegistry::new();
    let _gen = registry
        .register(Arc::new(SimpleCompleteHandler {
            kind: "app.ephemeral",
            runs: Arc::new(AtomicUsize::new(0)),
        }))
        .expect("register handler");
    let sched2 = TaskScheduler::new(s2.clone(), registry, SchedulerOptions::default());
    sched2.reconcile_on_open().await.expect("reconcile on open");
    assert!(
        sched2.wake().await.expect("wake").active,
        "wake must be active while abandon_pass_pending has pre-open candidates"
    );

    let t_new = s2
        .commit(CommitOptions::default(), async move |tx| {
            tx.write(move |w| {
                w.create_task(
                    "app.ephemeral",
                    1,
                    json!({}),
                    json!({"phase": "run"}),
                    &TaskCreateOptions {
                        ownership: TaskOwnership::Conversation,
                        conversation_id: cid,
                        background: false,
                        abandon_on_restart: true,
                    },
                )
            })
        })
        .await
        .expect("create post-open task");

    assert_eq!(sched2.step_once().await, Ok(true), "run abandon pass");

    let old_after = s2
        .get_task_published(t_old)
        .await
        .expect("read old")
        .expect("old exists");
    let old_env = TaskEnvelopeData::from_record(&old_after).expect("decode old env");
    assert!(
        old_after.abort_requested && old_env.abort_reason == Some(AbortReason::Restart),
        "pre-open task must be marked AbortReason::Restart"
    );
    let new_after = s2
        .get_task_published(t_new)
        .await
        .expect("read new")
        .expect("new exists");
    assert!(
        !new_after.abort_requested,
        "post-open task must NOT be aborted by open watermark pass"
    );

    sched2.run_until_idle().await.expect("run remaining steps");
    assert_eq!(
        sched2.wait_for_task(t_old).await,
        Ok(TaskOutcome::Aborted {
            reason: Some("abandoned".to_owned()),
            result: None,
        }),
        "pre-open task settles as Aborted"
    );
    assert_eq!(
        sched2.wait_for_task(t_new).await,
        Ok(TaskOutcome::Completed {
            result: json!({"restarts": 0}),
        }),
        "post-open task runs to Completed"
    );
    sched2.close().await.expect("close scheduler 2");
}

fn live_doc_spec() -> DocumentSpec {
    let mut initial = JsonObject::new();
    initial.insert("text".to_owned(), json!(""));
    DocumentSpec {
        kind: "sys.live".to_owned(),
        version: 1,
        scope_kind: DocumentScopeKind::Conversation(ConversationDocPolicy::Latest {
            fork: LatestForkPolicy::Initial,
        }),
        initial,
        checkpoint_when: Arc::new(|_, _, _| false),
    }
}

async fn setup_live_doc(
    session: &Session,
    spec: &DocumentSpec,
) -> Result<(ConversationId, DocumentId), SessionError> {
    let setup_spec = spec.clone();
    session
        .commit(CommitOptions::default(), async move |tx| {
            tx.write(move |w| {
                let cid = w.create_conversation(ConversationOwnership::Ownerless)?;
                let doc_id = w.create_doc(
                    &setup_spec,
                    DocumentScope::Conversation {
                        conversation_id: cid,
                        policy: ConversationDocPolicy::Latest {
                            fork: LatestForkPolicy::Initial,
                        },
                    },
                    None,
                )?;
                Ok((cid, doc_id))
            })
        })
        .await
}

#[tokio::test]
async fn deferred_doc_deadline_flushes_deterministically_on_sim_clock_advance() {
    let storage = Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    let clock = Arc::new(SimClock::new(10_000));
    let session = Session::open(
        Arc::<SqliteStorage>::clone(&storage),
        session_opts(Arc::clone(&clock), false),
    )
    .expect("open session");

    let spec = live_doc_spec();
    let (cid, doc_id) = setup_live_doc(&session, &spec).await.expect("setup doc");
    let mut obs = session.observe_commits().expect("observe commits");
    let text_path = Segment::key("text")
        .map(NonEmptyPath::single)
        .expect("valid path");

    session
        .commit(
            CommitOptions {
                persistence: Persistence::Deferred { within_ms: 500 },
            },
            async move |tx| {
                tx.write(move |w| {
                    w.change_doc(doc_id, &spec, |c| {
                        c.append_text(&text_path, "streamed")?;
                        Ok(())
                    })
                })
            },
        )
        .await
        .expect("deferred append");

    let addr = DocumentAddress {
        kind: "sys.live".to_owned(),
        scope: DocumentScopeKey::Conversation(cid),
        key: None,
    };
    let mem_snap = session
        .snapshot_doc(&addr)
        .await
        .expect("snapshot")
        .expect("doc exists");
    assert_eq!(mem_snap.get("text"), Some(&json!("streamed")), "in-mem ok");

    clock.advance_ms(499);
    tokio::task::yield_now().await;
    let disk_almost = storage
        .get_document(doc_id, DocumentPoint::Current)
        .expect("disk read")
        .expect("disk doc");
    assert_eq!(
        disk_almost.value.get("text"),
        Some(&json!("")),
        "storage must remain unflushed 1ms before deadline"
    );

    clock.advance_ms(1);
    let flushed_pub = tokio::time::timeout(Duration::from_secs(2), obs.next_commit())
        .await
        .expect("deadline advance must trigger background deferred flush")
        .expect("commit published");
    assert!(!flushed_pub.writes.is_empty(), "flush emits writes");

    let disk_after = storage
        .get_document(doc_id, DocumentPoint::Current)
        .expect("disk read")
        .expect("disk doc");
    assert_eq!(
        disk_after.value.get("text"),
        Some(&json!("streamed")),
        "deferred document must persist after deadline expires"
    );
    session.close().await.expect("close session");
}

struct TwoPhaseReadWriteHandler;

impl TaskHandler for TwoPhaseReadWriteHandler {
    fn kind(&self) -> &'static str {
        "app.two_phase"
    }

    fn version(&self) -> u32 {
        1
    }

    fn initial_checkpoint(&self, _input: &JsonValue) -> Result<JsonValue, SessionError> {
        Ok(json!({"phase": "read_then_write"}))
    }

    fn run_phase<'a>(
        &'a self,
        task: &'a TaskRecord,
        _checkpoint: &'a JsonValue,
        _wake: Option<&'a WakeReason>,
        runtime: &'a TaskRuntime,
    ) -> BoxFuture<'a, Result<(), SessionError>> {
        let cid = task.conversation_id;
        let tid = task.id;
        Box::pin(async move {
            let written_entry_id = runtime
                .commit_with_read(
                    CommitOptions::default(),
                    async move |read_tx, cur| {
                        let head = read_tx.latest_active_head(cid).await?;
                        let entry = match head {
                            Some(eid) => read_tx.entry(eid).await?,
                            None => None,
                        };
                        Ok((cur.id, head, entry.and_then(|e| e.data)))
                    },
                    move |write_tx, _cur, (read_tid, head_id, head_data)| {
                        let new_eid = write_tx.append_entry(
                            cid,
                            EntryDraft {
                                kind: "app.derived".to_owned(),
                                model: None,
                                data: Some(json!({
                                    "fromTask": read_tid.get(),
                                    "seenHead": head_id.map(pcode_durable_engine::EntryId::get),
                                    "seenData": head_data,
                                })),
                                head: Some(EntryHead::SelfEntry),
                                edits: Vec::new(),
                                by_task_id: Some(tid),
                            },
                        )?;
                        Ok((
                            new_eid,
                            Some(NextTaskState::Terminal {
                                outcome: TaskOutcome::Completed {
                                    result: json!({
                                        "derivedEntryId": new_eid.get(),
                                        "seenData": head_data,
                                    }),
                                },
                            }),
                        ))
                    },
                )
                .await?;
            assert!(written_entry_id.get() > 0, "returned entry id must be set");
            Ok(())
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
                .commit(CommitOptions::default(), |_tx, _cur| {
                    Ok(Some(NextTaskState::Terminal {
                        outcome: TaskOutcome::Aborted {
                            reason: None,
                            result: None,
                        },
                    }))
                })
                .await
        })
    }
}

#[tokio::test]
async fn task_runtime_commit_with_read_executes_two_phase_read_then_write() {
    let storage = Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    let clock = Arc::new(SimClock::new(5_000));
    let session = Session::open(storage, session_opts(clock, false)).expect("open session");

    let registry = TaskRegistry::new();
    let _gen = registry
        .register(Arc::new(TwoPhaseReadWriteHandler))
        .expect("register two-phase handler");
    let scheduler = TaskScheduler::new(session.clone(), registry, SchedulerOptions::default());

    let (tid, seed_eid) = session
        .commit(CommitOptions::default(), async move |tx| {
            tx.write(|w| {
                let cid = w.create_conversation(ConversationOwnership::Ownerless)?;
                let seed_eid = w.append_entry(
                    cid,
                    EntryDraft {
                        kind: "app.seed".to_owned(),
                        model: None,
                        data: Some(json!({"seed": "alpha"})),
                        head: Some(EntryHead::SelfEntry),
                        edits: Vec::new(),
                        by_task_id: None,
                    },
                )?;
                let tid = w.create_task(
                    "app.two_phase",
                    1,
                    json!({}),
                    json!({"phase": "read_then_write"}),
                    &TaskCreateOptions {
                        ownership: TaskOwnership::Conversation,
                        conversation_id: cid,
                        background: false,
                        abandon_on_restart: false,
                    },
                )?;
                Ok((tid, seed_eid))
            })
        })
        .await
        .expect("seed entry and task");

    let outcome = scheduler
        .wait_for_task(tid)
        .await
        .expect("wait two-phase task");
    let TaskOutcome::Completed { result } = outcome else {
        panic!("expected Completed outcome, got {outcome:?}");
    };
    assert_eq!(
        result.get("seenData"),
        Some(&json!({"seed": "alpha"})),
        "write phase must receive data fetched during ReadTx phase"
    );
    let derived_raw = result
        .get("derivedEntryId")
        .and_then(JsonValue::as_u64)
        .expect("derivedEntryId present");
    let derived_id = pcode_durable_engine::EntryId::new(derived_raw).expect("non-zero entry id");
    let derived_entry = session
        .get_entry(derived_id)
        .await
        .expect("read derived entry")
        .expect("derived entry stored");
    assert_eq!(
        derived_entry
            .data
            .as_ref()
            .and_then(|d| d.get("seenHead"))
            .and_then(JsonValue::as_u64),
        Some(seed_eid.get()),
        "derived entry must record head observed in ReadTx"
    );

    scheduler.close().await.expect("close scheduler");
}

async fn seed_restart_limit_tasks(session: &Session) -> Result<(TaskId, TaskId), SessionError> {
    session
        .commit(CommitOptions::default(), async move |tx| {
            tx.write(|w| {
                let cid = w.create_conversation(ConversationOwnership::Ownerless)?;
                let opts = TaskCreateOptions {
                    ownership: TaskOwnership::Conversation,
                    conversation_id: cid,
                    background: false,
                    abandon_on_restart: false,
                };
                let t_managed =
                    w.create_task("app.managed", 1, json!({}), json!({"phase": "run"}), &opts)?;
                let t_self = w.create_task(
                    "app.self_managed",
                    1,
                    json!({}),
                    json!({"phase": "run"}),
                    &opts,
                )?;
                for tid in [t_managed, t_self] {
                    if let Some(mut rec) = w.candidate_task(tid)? {
                        rec.restarts = 3;
                        w.upsert_task(rec)?;
                    }
                }
                Ok((t_managed, t_self))
            })
        })
        .await
}

#[tokio::test]
async fn limits_restarts_delegates_selected_task_kinds_to_handler() {
    let storage = Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    let clock = Arc::new(SimClock::new(6_000));
    let session = Session::open(storage, session_opts(clock, false)).expect("open session");

    let managed_runs = Arc::new(AtomicUsize::new(0));
    let self_runs = Arc::new(AtomicUsize::new(0));
    let registry = TaskRegistry::new();
    let _gen1 = registry
        .register(Arc::new(SimpleCompleteHandler {
            kind: "app.managed",
            runs: Arc::clone(&managed_runs),
        }))
        .expect("register managed handler");
    let _gen2 = registry
        .register(Arc::new(SimpleCompleteHandler {
            kind: "app.self_managed",
            runs: Arc::clone(&self_runs),
        }))
        .expect("register self-managed handler");

    let wake_log = Arc::new(Mutex::new(Vec::<Wake>::new()));
    let wake_idle = Arc::new(Notify::new());
    let wake_log_cb = Arc::clone(&wake_log);
    let wake_idle_cb = Arc::clone(&wake_idle);

    let scheduler = TaskScheduler::new(
        session.clone(),
        registry,
        SchedulerOptions {
            restart_limit: Some(3),
            limits_restarts: Some(Arc::new(|kind| kind != "app.self_managed")),
            on_wake: Some(Arc::new(move |w| {
                if let Ok(mut log) = wake_log_cb.lock() {
                    log.push(w);
                }
                if !w.active && w.at.is_none() {
                    wake_idle_cb.notify_waiters();
                }
            })),
            ..SchedulerOptions::default()
        },
    );

    let (t_managed, t_self) = seed_restart_limit_tasks(&session)
        .await
        .expect("seed tasks at restart limit");

    let (out_managed, out_self) = tokio::join!(
        scheduler.wait_for_task(t_managed),
        scheduler.wait_for_task(t_self)
    );

    assert!(
        matches!(
            out_managed,
            Ok(TaskOutcome::Faulted { ref error })
                if error.detail == Some(json!({"reason": "restart_limit"}))
        ),
        "scheduler-enforced task must fault at restart_limit"
    );
    assert_eq!(
        managed_runs.load(Ordering::SeqCst),
        0,
        "scheduler-enforced task must not run past restart_limit"
    );
    assert_eq!(
        out_self,
        Ok(TaskOutcome::Completed {
            result: json!({"restarts": 3}),
        }),
        "self-managed task delegated to handler"
    );
    assert_eq!(
        self_runs.load(Ordering::SeqCst),
        1,
        "self-managed handler runs once"
    );

    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let notified = wake_idle.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if wake_log.lock().expect("lock wake log").last()
                == Some(&Wake {
                    active: false,
                    at: None,
                })
            {
                break;
            }
            notified.await;
        }
    })
    .await
    .expect("concurrent driver must emit inactive wake after all tasks settle");

    scheduler.close().await.expect("close scheduler");
    let wakes = wake_log.lock().expect("lock wake log");
    assert!(!wakes.is_empty(), "on_wake delivered transitions");
    assert_eq!(
        wakes.last(),
        Some(&Wake {
            active: false,
            at: None
        }),
        "final wake must be inactive"
    );
}

struct PanicRunAbortCleanHandler {
    started: Arc<Notify>,
    abort_runs: Arc<AtomicUsize>,
}

impl TaskHandler for PanicRunAbortCleanHandler {
    fn kind(&self) -> &'static str {
        "app.panic_run"
    }

    fn version(&self) -> u32 {
        1
    }

    fn initial_checkpoint(&self, _input: &JsonValue) -> Result<JsonValue, SessionError> {
        Ok(json!({"phase": "start"}))
    }

    fn run_phase<'a>(
        &'a self,
        _task: &'a TaskRecord,
        _checkpoint: &'a JsonValue,
        _wake: Option<&'a WakeReason>,
        _runtime: &'a TaskRuntime,
    ) -> BoxFuture<'a, Result<(), SessionError>> {
        let started = Arc::clone(&self.started);
        Box::pin(async move {
            started.notify_waiters();
            #[expect(
                clippy::panic,
                reason = "intentional handler panic to verify InFlightGuard"
            )]
            {
                panic!("simulated handler panic");
            }
        })
    }

    fn run_abort<'a>(
        &'a self,
        _task: &'a TaskRecord,
        _checkpoint: &'a JsonValue,
        runtime: &'a TaskRuntime,
    ) -> BoxFuture<'a, Result<(), SessionError>> {
        let abort_runs = Arc::clone(&self.abort_runs);
        Box::pin(async move {
            abort_runs.fetch_add(1, Ordering::SeqCst);
            runtime
                .commit(CommitOptions::default(), |_tx, _cur| {
                    Ok(Some(NextTaskState::Terminal {
                        outcome: TaskOutcome::Aborted {
                            reason: Some("cleaned_after_panic".to_owned()),
                            result: None,
                        },
                    }))
                })
                .await
        })
    }
}

#[tokio::test]
async fn panicking_handler_clears_in_flight_so_abort_and_wake_recover() {
    let storage = Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    let clock = Arc::new(SimClock::new(7_000));
    let session = Session::open(storage, session_opts(clock, false)).expect("open session");

    let started = Arc::new(Notify::new());
    let abort_runs = Arc::new(AtomicUsize::new(0));
    let registry = TaskRegistry::new();
    let _gen = registry
        .register(Arc::new(PanicRunAbortCleanHandler {
            started: Arc::clone(&started),
            abort_runs: Arc::clone(&abort_runs),
        }))
        .expect("register panic handler");

    let scheduler = TaskScheduler::new(session.clone(), registry, SchedulerOptions::default());

    let tid = session
        .commit(CommitOptions::default(), async move |tx| {
            tx.write(|w| {
                let cid = w.create_conversation(ConversationOwnership::Ownerless)?;
                let opts = TaskCreateOptions {
                    ownership: TaskOwnership::Conversation,
                    conversation_id: cid,
                    background: false,
                    abandon_on_restart: false,
                };
                w.create_task(
                    "app.panic_run",
                    1,
                    json!({}),
                    json!({"phase": "start"}),
                    &opts,
                )
            })
        })
        .await
        .expect("create panicking task");

    let notified = started.notified();
    tokio::pin!(notified);
    notified.as_mut().enable();
    scheduler.resume().expect("resume scheduler");
    tokio::time::timeout(Duration::from_secs(2), notified)
        .await
        .expect("panicking handler starts");

    tokio::time::sleep(Duration::from_millis(30)).await;
    let abort_res = scheduler
        .abort_task(tid)
        .await
        .expect("abort panicked task");
    assert_eq!(
        abort_res,
        pcode_durable_engine::AbortTaskResult::Marked,
        "panicked task can be marked aborted"
    );

    let outcome = tokio::time::timeout(Duration::from_secs(2), scheduler.wait_for_task(tid))
        .await
        .expect("abort handler must not hang due to leaked in_flight entry")
        .expect("wait_for_task succeeds");
    assert_eq!(
        outcome,
        TaskOutcome::Aborted {
            reason: Some("cleaned_after_panic".to_owned()),
            result: None,
        },
        "abort handler settles panicked task cleanly"
    );
    assert_eq!(
        abort_runs.load(Ordering::SeqCst),
        1,
        "abort handler ran once"
    );

    scheduler.close().await.expect("close scheduler");
}

async fn seed_interrupted_abandon_tasks(
    storage: &Arc<SqliteStorage>,
    clock: &Arc<SimClock>,
) -> Result<(TaskId, TaskId), SessionError> {
    let s1 = Session::open(
        Arc::<SqliteStorage>::clone(storage),
        session_opts(Arc::clone(clock), false),
    )?;

    let pair = s1
        .commit(CommitOptions::default(), async move |tx| {
            tx.write(|w| {
                let cid = w.create_conversation(ConversationOwnership::Ownerless)?;
                let opts = TaskCreateOptions {
                    ownership: TaskOwnership::Conversation,
                    conversation_id: cid,
                    background: false,
                    abandon_on_restart: true,
                };
                let t_exempt =
                    w.create_task("app.exempt", 1, json!({}), json!({"phase": "run"}), &opts)?;
                let t_abandoned = w.create_task(
                    "app.abandoned",
                    1,
                    json!({}),
                    json!({"phase": "run"}),
                    &opts,
                )?;
                for tid in [t_exempt, t_abandoned] {
                    if let Some(mut rec) = w.candidate_task(tid)? {
                        let mut env = TaskEnvelopeData::from_record(&rec)?;
                        env.state = pcode_durable_engine::TaskEnvelopeState::Running {
                            checkpoint: json!({"phase": "run"}),
                            wake: None,
                        };
                        rec.restarts = 1;
                        env.write_into(&mut rec)?;
                        w.upsert_task(rec)?;
                    }
                }
                Ok((t_exempt, t_abandoned))
            })
        })
        .await?;
    s1.close().await?;
    Ok(pair)
}

#[tokio::test]
async fn abandon_on_restart_counts_restarts_for_exempt_tasks_and_resets_when_abandoned() {
    let storage = Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    let clock = Arc::new(SimClock::new(8_000));
    let (t_exempt, t_abandoned) = seed_interrupted_abandon_tasks(&storage, &clock)
        .await
        .expect("seed interrupted abandon_on_restart tasks");

    let s2 = Session::open(storage, session_opts(clock, false)).expect("open s2");
    let exempt_runs = Arc::new(AtomicUsize::new(0));
    let registry = TaskRegistry::new();
    let _g1 = registry
        .register(Arc::new(SimpleCompleteHandler {
            kind: "app.exempt",
            runs: Arc::clone(&exempt_runs),
        }))
        .expect("register exempt handler");
    let _g2 = registry
        .register(Arc::new(SimpleCompleteHandler {
            kind: "app.abandoned",
            runs: Arc::new(AtomicUsize::new(0)),
        }))
        .expect("register abandoned handler");

    let scheduler = TaskScheduler::new(
        s2.clone(),
        registry,
        SchedulerOptions {
            restart_limit: Some(2),
            is_abandon_exempt: Some(Arc::new(move |rec, _| rec.id == t_exempt)),
            ..SchedulerOptions::default()
        },
    );

    scheduler
        .reconcile_on_open()
        .await
        .expect("reconcile_on_open increments restarts for all interrupted running tasks");

    let exempt_after_open = s2
        .get_task_published(t_exempt)
        .await
        .expect("get exempt task")
        .expect("exempt exists");
    assert_eq!(
        exempt_after_open.restarts, 2,
        "interrupted abandon_on_restart task must increment restarts on open"
    );

    scheduler
        .run_until_idle()
        .await
        .expect("run_until_idle resolves both tasks");

    let exempt_final = s2
        .get_task_published(t_exempt)
        .await
        .expect("get final exempt")
        .expect("exempt exists");
    let exempt_env = TaskEnvelopeData::from_record(&exempt_final).expect("decode exempt env");
    assert!(
        matches!(
            exempt_env.state,
            pcode_durable_engine::TaskEnvelopeState::Terminal {
                outcome: TaskOutcome::Faulted { ref error }
            } if error.detail == Some(json!({"reason": "restart_limit"}))
        ),
        "exempt abandon_on_restart task must hit restart_limit instead of crash-looping"
    );
    assert_eq!(
        exempt_runs.load(Ordering::SeqCst),
        0,
        "exempt task at restart_limit must not run again"
    );

    let abandoned_final = s2
        .get_task_published(t_abandoned)
        .await
        .expect("get final abandoned")
        .expect("abandoned exists");
    let abandoned_env =
        TaskEnvelopeData::from_record(&abandoned_final).expect("decode abandoned env");
    assert!(
        matches!(
            abandoned_env.state,
            pcode_durable_engine::TaskEnvelopeState::Terminal {
                outcome: TaskOutcome::Aborted { .. }
            }
        ),
        "non-exempt abandon_on_restart task must reset restarts to 0 and run its abort handler"
    );

    scheduler.close().await.expect("close s2");
}
