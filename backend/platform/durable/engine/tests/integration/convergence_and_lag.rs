#![expect(
    clippy::expect_used,
    reason = "durable integration tests fail loudly on unexpected setup or runtime errors"
)]

use pcode_backend_core::SimClock;
use pcode_delta::{JsonObject, JsonValue};
use pcode_durable_engine::{
    BoxFuture, CommitOptions, CommitOutcome, ConversationDocPolicy, ConversationId,
    ConversationOwnership, ConversationQuery, ConversationRecord, Cursor, DocumentAddress,
    DocumentId, DocumentPoint, DocumentQuery, DocumentScope, DocumentScopeKey, DocumentScopeKind,
    DocumentSpec, EntryDraft, EntryHead, EntryId, EntryQuery, EntryRecord, LatestForkPolicy,
    ModelMessage, NextTaskState, Page, Persistence, SchedulerOptions, Seq, Session, SessionError,
    SessionOptions, Storage, StorageCounters, StorageError, StorageRefusal, StorageWrite,
    StoredDocument, SubmissionId, SubmissionQuery, SubmissionRecord, TaskCreateOptions,
    TaskHandler, TaskId, TaskOutcome, TaskOwnership, TaskQuery, TaskRecord, TaskRegistry,
    TaskRuntime, TaskScheduler, WakeReason, WatchEnd,
};
use pcode_durable_sqlite::SqliteStorage;
use serde_json::json;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;
use tokio::sync::Notify;

fn bind_matrix_case(id: &str) {
    assert_ne!(id, "", "matrix case id must be non-empty");
}

fn session_opts(clock: Arc<SimClock>, retention_ms: u64) -> SessionOptions {
    SessionOptions {
        clock,
        read_only: false,
        document_retention_ms: retention_ms,
        default_persist_within_ms: 60_000,
    }
}

fn latest_spec(kind: &str) -> DocumentSpec {
    DocumentSpec {
        kind: kind.to_owned(),
        version: 1,
        scope_kind: DocumentScopeKind::Conversation(ConversationDocPolicy::Latest {
            fork: LatestForkPolicy::Initial,
        }),
        initial: JsonObject::new(),
        checkpoint_when: Arc::new(|_, _, info| info.deltas_since_base >= 16),
    }
}

fn conv_addr(kind: &str, cid: ConversationId) -> DocumentAddress {
    DocumentAddress::try_new(kind, DocumentScopeKey::Conversation(cid), None)
        .expect("valid conversation document address")
}

#[derive(Clone, Copy)]
enum FaultPlan {
    None,
    FailNextCommit,
    RefuseAfterFirstBatch,
    FatalAfterFirstReceipt,
}

struct GateState {
    target_call: Option<usize>,
    entered: Option<mpsc::Sender<()>>,
    release: Option<mpsc::Receiver<()>>,
}

struct ControllableStorage {
    inner: Arc<SqliteStorage>,
    fault: Mutex<FaultPlan>,
    fault_on_call: Mutex<Option<(usize, FaultPlan)>>,
    gate: Mutex<GateState>,
    commit_calls: AtomicUsize,
    max_batch_seen: AtomicUsize,
    read_calls: AtomicUsize,
}

impl ControllableStorage {
    fn new() -> Self {
        Self {
            inner: Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite")),
            fault: Mutex::new(FaultPlan::None),
            fault_on_call: Mutex::new(None),
            gate: Mutex::new(GateState {
                target_call: None,
                entered: None,
                release: None,
            }),
            commit_calls: AtomicUsize::new(0),
            max_batch_seen: AtomicUsize::new(0),
            read_calls: AtomicUsize::new(0),
        }
    }

    fn inner_arc(&self) -> Arc<SqliteStorage> {
        Arc::clone(&self.inner)
    }

    fn set_fault(&self, plan: FaultPlan) {
        let mut guard = self.fault.lock().expect("lock fault plan");
        *guard = plan;
    }

    fn set_fault_on_call(&self, call_index: usize, plan: FaultPlan) {
        let mut guard = self.fault_on_call.lock().expect("lock fault_on_call");
        *guard = Some((call_index, plan));
    }

    fn arm_gate_on_call(&self, call_index: usize) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let mut guard = self.gate.lock().expect("lock gate");
        guard.target_call = Some(call_index);
        guard.entered = Some(entered_tx);
        guard.release = Some(release_rx);
        (entered_rx, release_tx)
    }

    fn commit_calls(&self) -> usize {
        self.commit_calls.load(Ordering::SeqCst)
    }

    fn max_batch_seen(&self) -> usize {
        self.max_batch_seen.load(Ordering::SeqCst)
    }

    fn read_calls(&self) -> usize {
        self.read_calls.load(Ordering::SeqCst)
    }

    fn take_fault_for_call(&self, call_no: usize) -> FaultPlan {
        if let Ok(mut guard) = self.fault_on_call.lock()
            && let Some((target, plan)) = *guard
            && target == call_no
        {
            *guard = None;
            return plan;
        }
        let mut guard = self.fault.lock().expect("lock fault plan");
        let current = *guard;
        if matches!(current, FaultPlan::FailNextCommit) {
            *guard = FaultPlan::None;
        }
        current
    }

    fn wait_gate_if_armed(&self, call_no: usize) {
        let maybe_gate = {
            let mut guard = self.gate.lock().expect("lock gate");
            if guard.target_call == Some(call_no) {
                guard.target_call = None;
                Some((guard.entered.take(), guard.release.take()))
            } else {
                None
            }
        };
        if let Some((entered_opt, release_opt)) = maybe_gate {
            if let Some(tx) = entered_opt {
                let _sent = tx.send(());
            }
            if let Some(rx) = release_opt {
                let _waited = rx.recv();
            }
        }
    }

    fn run_commit(
        &self,
        batches: &[&[StorageWrite]],
        receive: &mut dyn FnMut(usize, Seq),
        validated: bool,
    ) -> Result<CommitOutcome, StorageError> {
        let call_no = self.commit_calls.fetch_add(1, Ordering::SeqCst);
        self.max_batch_seen
            .fetch_max(batches.len(), Ordering::SeqCst);
        let plan = self.take_fault_for_call(call_no);
        self.wait_gate_if_armed(call_no);

        let forward = |target: &[&[StorageWrite]], recv: &mut dyn FnMut(usize, Seq)| {
            if validated {
                self.inner.commit_validated(target, recv)
            } else {
                self.inner.commit(target, recv)
            }
        };

        match plan {
            FaultPlan::None => forward(batches, receive),
            FaultPlan::FailNextCommit => Err(StorageError::Backend {
                detail: "injected controllable storage failure".to_owned(),
            }),
            FaultPlan::RefuseAfterFirstBatch => {
                let Some(&first) = batches.first() else {
                    return Ok(CommitOutcome::Stored { stored: 0 });
                };
                let first_res = forward(std::slice::from_ref(&first), receive)?;
                if !matches!(first_res, CommitOutcome::Stored { stored: 1 }) {
                    return Err(StorageError::Backend {
                        detail: format!(
                            "expected stored=1 prefix before refusal, got {first_res:?}"
                        ),
                    });
                }
                Ok(CommitOutcome::Refused {
                    stored: 1,
                    refused: StorageRefusal::EmptyBatch,
                })
            }
            FaultPlan::FatalAfterFirstReceipt => {
                if let Some(&first) = batches.first() {
                    let first_res = forward(std::slice::from_ref(&first), receive)?;
                    if !matches!(first_res, CommitOutcome::Stored { stored: 1 }) {
                        return Err(StorageError::Backend {
                            detail: format!(
                                "expected stored=1 prefix before fatal error, got {first_res:?}"
                            ),
                        });
                    }
                }
                Err(StorageError::Backend {
                    detail: "injected fatal error after prefix receipt".to_owned(),
                })
            }
        }
    }
}

impl Storage for ControllableStorage {
    fn commit(
        &self,
        batches: &[&[StorageWrite]],
        receive: &mut dyn FnMut(usize, Seq),
    ) -> Result<CommitOutcome, StorageError> {
        self.run_commit(batches, receive, false)
    }

    fn commit_validated(
        &self,
        batches: &[&[StorageWrite]],
        receive: &mut dyn FnMut(usize, Seq),
    ) -> Result<CommitOutcome, StorageError> {
        self.run_commit(batches, receive, true)
    }

    fn get_conversation(
        &self,
        id: ConversationId,
    ) -> Result<Option<ConversationRecord>, StorageError> {
        self.read_calls.fetch_add(1, Ordering::SeqCst);
        self.inner.get_conversation(id)
    }

    fn scan_conversations(
        &self,
        query: &ConversationQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Result<Page<ConversationRecord>, StorageError> {
        self.read_calls.fetch_add(1, Ordering::SeqCst);
        self.inner.scan_conversations(query, limit, cursor)
    }

    fn get_entry(&self, id: EntryId) -> Result<Option<EntryRecord>, StorageError> {
        self.read_calls.fetch_add(1, Ordering::SeqCst);
        self.inner.get_entry(id)
    }

    fn get_entry_seq(&self, id: EntryId) -> Result<Option<Seq>, StorageError> {
        self.read_calls.fetch_add(1, Ordering::SeqCst);
        self.inner.get_entry_seq(id)
    }

    fn scan_entries(
        &self,
        query: &EntryQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Result<Page<EntryRecord>, StorageError> {
        self.read_calls.fetch_add(1, Ordering::SeqCst);
        self.inner.scan_entries(query, limit, cursor)
    }

    fn get_task(&self, id: TaskId) -> Result<Option<TaskRecord>, StorageError> {
        self.read_calls.fetch_add(1, Ordering::SeqCst);
        self.inner.get_task(id)
    }

    fn scan_tasks(
        &self,
        query: &TaskQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Result<Page<TaskRecord>, StorageError> {
        self.read_calls.fetch_add(1, Ordering::SeqCst);
        self.inner.scan_tasks(query, limit, cursor)
    }

    fn get_submission(&self, id: SubmissionId) -> Result<Option<SubmissionRecord>, StorageError> {
        self.read_calls.fetch_add(1, Ordering::SeqCst);
        self.inner.get_submission(id)
    }

    fn get_submission_by_request_id(
        &self,
        conversation_id: ConversationId,
        request_id: &str,
    ) -> Result<Option<SubmissionRecord>, StorageError> {
        self.read_calls.fetch_add(1, Ordering::SeqCst);
        self.inner
            .get_submission_by_request_id(conversation_id, request_id)
    }

    fn scan_submissions(
        &self,
        query: &SubmissionQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Result<Page<SubmissionRecord>, StorageError> {
        self.read_calls.fetch_add(1, Ordering::SeqCst);
        self.inner.scan_submissions(query, limit, cursor)
    }

    fn get_document(
        &self,
        id: DocumentId,
        at: DocumentPoint,
    ) -> Result<Option<StoredDocument>, StorageError> {
        self.read_calls.fetch_add(1, Ordering::SeqCst);
        self.inner.get_document(id, at)
    }

    fn find_document_by_address(
        &self,
        address: &DocumentAddress,
        at: DocumentPoint,
    ) -> Result<Option<StoredDocument>, StorageError> {
        self.read_calls.fetch_add(1, Ordering::SeqCst);
        self.inner.find_document_by_address(address, at)
    }

    fn query_documents(&self, query: &DocumentQuery) -> Result<Vec<StoredDocument>, StorageError> {
        self.read_calls.fetch_add(1, Ordering::SeqCst);
        self.inner.query_documents(query)
    }

    fn next_counters(&self) -> Result<StorageCounters, StorageError> {
        self.inner.next_counters()
    }
}

struct QuickCompleteHandler;

impl TaskHandler for QuickCompleteHandler {
    fn kind(&self) -> &'static str {
        "app.quick"
    }

    fn version(&self) -> u32 {
        1
    }

    fn initial_checkpoint(&self, _input: &JsonValue) -> Result<JsonValue, SessionError> {
        Ok(json!({ "ready": true }))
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
                .commit(CommitOptions::default(), |_tx, _cur| {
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

async fn seed_conv_and_doc(session: &Session, kind: &str) -> (ConversationId, DocumentId) {
    let spec = latest_spec(kind);
    session
        .commit(CommitOptions::default(), move |tx| {
            tx.write(move |w| {
                let cid = w.create_conversation(ConversationOwnership::Ownerless)?;
                let did = w.create_doc(
                    &spec,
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
        })
        .await
        .expect("seed conversation and doc")
}

async fn drain_until_lagged(
    observer: &mut pcode_durable_engine::CommitObservation,
    max_polls: u64,
) -> bool {
    for _ in 0..=max_polls {
        let step = tokio::time::timeout(Duration::from_secs(2), observer.next_commit())
            .await
            .expect("observer poll must complete promptly");
        match step {
            Ok(_publication) => {}
            Err(WatchEnd::Lagged) => return true,
            Err(other) => {
                assert_eq!(
                    other,
                    WatchEnd::Lagged,
                    "observer must terminate with WatchEnd::Lagged"
                );
            }
        }
    }
    false
}

#[tokio::test]
async fn slow_observer_lags_beyond_bounded_capacity_and_resyncs_from_published_snapshot() {
    bind_matrix_case("DURABLE-L2-OBSERVER-LAG-RESYNC-BOUNDED");
    let storage = Arc::new(ControllableStorage::new());
    let session = Session::open(
        Arc::<ControllableStorage>::clone(&storage),
        session_opts(Arc::new(SimClock::new(1_000)), 600_000),
    )
    .expect("open session");

    let spec = latest_spec("app.counter");
    let (cid, doc_id) = seed_conv_and_doc(&session, "app.counter").await;
    let addr = conv_addr("app.counter", cid);
    let mut lagging_observer = session.observe_commits().expect("subscribe slow observer");

    let total_batches: u64 = 320;
    let mut last_entry_id = None;
    for step in 1..=total_batches {
        let s = spec.clone();
        let eid = session
            .commit(CommitOptions::default(), move |tx| {
                tx.write(move |w| {
                    let eid = w.append_entry(
                        cid,
                        EntryDraft {
                            kind: "sys.user".to_owned(),
                            model: Some(vec![ModelMessage::user_text(format!("m-{step}"))]),
                            data: None,
                            head: Some(EntryHead::SelfEntry),
                            edits: Vec::new(),
                            by_task_id: None,
                        },
                    )?;
                    w.change_doc(doc_id, &s, |draft| {
                        if let Some(obj) = draft.state_mut().as_object_mut() {
                            obj.insert("step".to_owned(), json!(step));
                        }
                        Ok(())
                    })?;
                    Ok(eid)
                })
            })
            .await
            .expect("commit counter batch");
        last_entry_id = Some(eid);
    }

    assert!(
        drain_until_lagged(&mut lagging_observer, total_batches).await,
        "observer that skipped > 256 commits must terminate with WatchEnd::Lagged"
    );
    verify_lag_resync(
        &session,
        &storage,
        cid,
        doc_id,
        &addr,
        total_batches,
        last_entry_id,
        &spec,
    )
    .await;
    session.close().await.expect("close session");
}

#[expect(
    clippy::too_many_arguments,
    reason = "cohesive helper checking resync invariants across session, storage, and baseline"
)]
async fn verify_lag_resync(
    session: &Session,
    storage: &ControllableStorage,
    cid: ConversationId,
    doc_id: DocumentId,
    addr: &DocumentAddress,
    total_batches: u64,
    last_entry_id: Option<EntryId>,
    spec: &DocumentSpec,
) {
    let reads_before = storage.read_calls();
    let snap = session
        .snapshot_doc(addr)
        .await
        .expect("snapshot doc after lag")
        .expect("counter doc exists");
    assert_eq!(
        snap.get("step"),
        Some(&json!(total_batches)),
        "PublishedSnapshot must retain latest counter with zero lost updates"
    );
    assert_eq!(
        session
            .latest_active_head_published(cid)
            .await
            .expect("latest active head"),
        last_entry_id,
        "latest active entry head must match final committed entry"
    );
    assert_eq!(
        storage.read_calls(),
        reads_before,
        "resync reads from PublishedSnapshot must incur zero storage reads"
    );

    let ((resync_step, resync_head), mut fresh_observer) = session
        .read_and_observe_commits(move |tx| {
            let doc = tx.doc(doc_id)?;
            Ok((
                doc.and_then(|d| d.value.get("step").cloned()),
                tx.latest_active_head(cid)?,
            ))
        })
        .await
        .expect("resync via read_and_observe_commits");
    assert_eq!(
        resync_step,
        Some(json!(total_batches)),
        "read_and_observe_commits baseline must match latest step"
    );
    assert_eq!(
        resync_head, last_entry_id,
        "read_and_observe_commits baseline must match latest head"
    );

    let next_step = total_batches + 1;
    let s_next = spec.clone();
    session
        .commit(CommitOptions::default(), move |tx| {
            tx.write(move |w| {
                w.change_doc(doc_id, &s_next, |draft| {
                    if let Some(obj) = draft.state_mut().as_object_mut() {
                        obj.insert("step".to_owned(), json!(next_step));
                    }
                    Ok(())
                })
            })
        })
        .await
        .expect("commit post-resync update");

    let live_pub = tokio::time::timeout(Duration::from_secs(2), fresh_observer.next_commit())
        .await
        .expect("post-resync commit arrives promptly")
        .expect("fresh observer receives commit");
    assert!(
        live_pub.seq.get() > total_batches,
        "post-resync commit sequence must advance monotonically"
    );
}

struct FatalTracker {
    scheduler: TaskScheduler,
    slot: Arc<Mutex<Option<SessionError>>>,
    count: Arc<AtomicUsize>,
    notify: Arc<Notify>,
    saw_last_inside_cb: Arc<AtomicBool>,
}

fn build_fatal_tracking_scheduler(session: Session, registry: TaskRegistry) -> FatalTracker {
    let slot = Arc::new(Mutex::new(None::<SessionError>));
    let count = Arc::new(AtomicUsize::new(0));
    let notify = Arc::new(Notify::new());
    let saw_last_inside_cb = Arc::new(AtomicBool::new(false));
    let scheduler_slot: Arc<Mutex<Option<TaskScheduler>>> = Arc::new(Mutex::new(None));

    let slot_cb = Arc::clone(&slot);
    let count_cb = Arc::clone(&count);
    let notify_cb = Arc::clone(&notify);
    let inside_cb = Arc::clone(&saw_last_inside_cb);
    let sched_cb = Arc::clone(&scheduler_slot);
    let scheduler = TaskScheduler::new(
        session,
        registry,
        SchedulerOptions {
            on_fatal_error: Some(Arc::new(move |err| {
                count_cb.fetch_add(1, Ordering::SeqCst);
                if let Ok(mut guard) = slot_cb.lock() {
                    *guard = Some(err);
                }
                if let Ok(guard) = sched_cb.lock()
                    && let Some(ref sched) = *guard
                {
                    inside_cb.store(sched.last_fatal_error().is_some(), Ordering::SeqCst);
                }
                notify_cb.notify_waiters();
            })),
            ..SchedulerOptions::default()
        },
    );
    let mut guard = scheduler_slot.lock().expect("store scheduler handle");
    *guard = Some(scheduler.clone());
    FatalTracker {
        scheduler,
        slot,
        count,
        notify,
        saw_last_inside_cb,
    }
}

#[tokio::test]
async fn scheduler_driver_reports_fatal_storage_error_via_callback_and_last_fatal_error() {
    bind_matrix_case("DURABLE-L4-CLOSE-CONVERGENCE-AND-DRIVER-FATAL");
    let storage = Arc::new(ControllableStorage::new());
    let session = Session::open(
        Arc::<ControllableStorage>::clone(&storage),
        session_opts(Arc::new(SimClock::new(1_000)), 600_000),
    )
    .expect("open session");

    let _tid = session
        .commit(CommitOptions::default(), move |tx| {
            tx.write(|w| {
                let cid = w.create_conversation(ConversationOwnership::Ownerless)?;
                w.create_task(
                    "app.quick",
                    1,
                    json!({}),
                    json!({ "ready": true }),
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
        .expect("create pending task");

    let registry = TaskRegistry::new();
    let _reg_id = registry
        .register(Arc::new(QuickCompleteHandler))
        .expect("register quick handler");
    let tracker = build_fatal_tracking_scheduler(session, registry);

    storage.set_fault(FaultPlan::FailNextCommit);
    tracker
        .scheduler
        .resume()
        .expect("resume background driver");

    tokio::time::timeout(Duration::from_secs(3), tracker.notify.notified())
        .await
        .expect("on_fatal_error must fire instead of silent driver exit");

    assert_eq!(
        tracker.count.load(Ordering::SeqCst),
        1,
        "on_fatal_error must fire exactly once"
    );
    let recorded_cb = tracker
        .slot
        .lock()
        .expect("lock fatal slot")
        .clone()
        .expect("callback recorded error");
    assert!(
        matches!(
            recorded_cb,
            SessionError::Storage(_) | SessionError::SessionFailed
        ),
        "fatal callback must carry storage or session-failed error, got {recorded_cb:?}"
    );
    assert_eq!(
        tracker.scheduler.last_fatal_error(),
        Some(recorded_cb),
        "last_fatal_error must match error delivered to on_fatal_error"
    );
    assert!(
        tracker.saw_last_inside_cb.load(Ordering::SeqCst),
        "last_fatal_error must already be visible when on_fatal_error runs"
    );
    assert!(
        !tracker.scheduler.is_running(),
        "driver must stop running after fatal error"
    );
    tracker
        .scheduler
        .close()
        .await
        .expect("close failed scheduler");
    assert!(
        tracker.scheduler.last_fatal_error().is_some(),
        "last_fatal_error must remain readable after scheduler close"
    );
}

#[tokio::test]
async fn close_with_failed_deferred_flush_converges_state_fires_listeners_once_and_stops_timer() {
    bind_matrix_case("DURABLE-L4-CLOSE-CONVERGENCE-AND-DRIVER-FATAL");
    let clock = Arc::new(SimClock::new(1_000));
    let storage = Arc::new(ControllableStorage::new());
    let session = Session::open(
        Arc::<ControllableStorage>::clone(&storage),
        session_opts(Arc::clone(&clock), 600_000),
    )
    .expect("open session");

    let spec = latest_spec("app.deferred_close");
    let (cid, doc_id) = seed_conv_and_doc(&session, "app.deferred_close").await;
    let addr = conv_addr("app.deferred_close", cid);
    let mut watch = session
        .watch_doc(&addr)
        .await
        .expect("watch doc")
        .expect("doc exists");
    let mut observer = session.observe_commits().expect("observe commits");
    let close_fires = Arc::new(AtomicUsize::new(0));
    let close_fires_cb = Arc::clone(&close_fires);
    let _close_sub = session
        .subscribe_close(Arc::new(move || {
            close_fires_cb.fetch_add(1, Ordering::SeqCst);
        }))
        .expect("subscribe close listener");

    session
        .commit(
            CommitOptions {
                persistence: Persistence::Deferred { within_ms: 5_000 },
            },
            move |tx| {
                tx.write(move |w| {
                    w.change_doc(doc_id, &spec, |draft| {
                        if let Some(obj) = draft.state_mut().as_object_mut() {
                            obj.insert("buffered".to_owned(), json!("yes"));
                        }
                        Ok(())
                    })
                })
            },
        )
        .await
        .expect("stage deferred write");

    let staged_frame = watch
        .try_next_frame()
        .expect("staged deferred frame available")
        .expect("staged frame ok");
    assert_eq!(
        staged_frame.value.get("buffered"),
        Some(&json!("yes")),
        "deferred update must appear in watch before close"
    );

    storage.set_fault(FaultPlan::FailNextCommit);
    let close_err = session.close().await;
    assert!(
        matches!(close_err, Err(SessionError::Storage(_))),
        "close must return storage error when deferred flush fails, got {close_err:?}"
    );
    assert_failed_close_converged(
        &session,
        &storage,
        &clock,
        &close_fires,
        &mut watch,
        &mut observer,
    )
    .await;
}

async fn assert_failed_close_converged(
    session: &Session,
    storage: &ControllableStorage,
    clock: &SimClock,
    close_fires: &AtomicUsize,
    watch: &mut pcode_durable_engine::DocumentWatch,
    observer: &mut pcode_durable_engine::CommitObservation,
) {
    let commits_at_close = storage.commit_calls();
    assert_eq!(
        session.close().await,
        Ok(()),
        "repeated close after convergence must be idempotent"
    );
    assert_eq!(
        close_fires.load(Ordering::SeqCst),
        1,
        "close listeners must fire exactly once across failed close and poison convergence"
    );
    let after_commit = session
        .commit(CommitOptions::default(), move |tx| {
            tx.write(|w| w.create_conversation(ConversationOwnership::Ownerless))
        })
        .await;
    assert!(
        matches!(
            after_commit,
            Err(SessionError::SessionClosed | SessionError::SessionFailed)
        ),
        "subsequent commit after failed close must fail cleanly, got {after_commit:?}"
    );
    assert!(
        matches!(
            tokio::time::timeout(Duration::from_secs(2), watch.next_frame())
                .await
                .expect("watch must terminate promptly after failed close"),
            Err(WatchEnd::Failed { .. })
        ),
        "watch must terminate with WatchEnd::Failed"
    );
    assert!(
        matches!(
            tokio::time::timeout(Duration::from_secs(2), observer.next_commit())
                .await
                .expect("observer must terminate promptly after failed close"),
            Err(WatchEnd::Failed { .. })
        ),
        "observer must terminate with WatchEnd::Failed"
    );
    clock.advance_ms(60_000);
    for _ in 0..10 {
        tokio::task::yield_now().await;
    }
    assert_eq!(
        storage.commit_calls(),
        commits_at_close,
        "deferred timer must not linger or fire commits after failed close"
    );
}

#[tokio::test]
async fn evict_idle_docs_returns_err_on_closed_and_poisoned_sessions() {
    bind_matrix_case("DURABLE-L4-CLOSE-CONVERGENCE-AND-DRIVER-FATAL");
    let closed_session = Session::open(
        Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite")),
        session_opts(Arc::new(SimClock::new(1_000)), 1_000),
    )
    .expect("open session for close check");
    closed_session.close().await.expect("close session");
    assert_eq!(
        closed_session.evict_idle_docs(),
        Err(SessionError::SessionClosed),
        "evict_idle_docs on closed session must return Err(SessionClosed)"
    );

    let storage = Arc::new(ControllableStorage::new());
    let poisoned_session = Session::open(
        Arc::<ControllableStorage>::clone(&storage),
        session_opts(Arc::new(SimClock::new(1_000)), 1_000),
    )
    .expect("open session for poison check");
    storage.set_fault(FaultPlan::FailNextCommit);
    let commit_err = poisoned_session
        .commit(CommitOptions::default(), move |tx| {
            tx.write(|w| w.create_conversation(ConversationOwnership::Ownerless))
        })
        .await;
    assert!(
        matches!(commit_err, Err(SessionError::Storage(_))),
        "commit must fail on injected storage error"
    );
    assert!(
        poisoned_session.is_failed(),
        "session must be poisoned after fatal storage error"
    );
    assert_eq!(
        poisoned_session.evict_idle_docs(),
        Err(SessionError::SessionFailed),
        "evict_idle_docs on poisoned session must return Err(SessionFailed)"
    );
}

async fn verify_prefix_streams_and_reopen(
    session: &Session,
    storage: &ControllableStorage,
    addr: &DocumentAddress,
    prefix_task_id: TaskId,
    watch: &mut pcode_durable_engine::DocumentWatch,
    observer: &mut pcode_durable_engine::CommitObservation,
) {
    let mut saw_prefix_pub = false;
    let mut saw_failed_end = false;
    for _ in 0..4 {
        let item = tokio::time::timeout(Duration::from_secs(2), observer.next_commit())
            .await
            .expect("observer item must arrive promptly after prefix failure");
        match item {
            Ok(publication) => {
                if publication.writes.iter().any(
                    |w| matches!(w, StorageWrite::Task { value } if value.id == prefix_task_id),
                ) {
                    saw_prefix_pub = true;
                }
            }
            Err(WatchEnd::Failed { .. }) => {
                saw_failed_end = true;
                break;
            }
            Err(other) => {
                assert_eq!(
                    other,
                    WatchEnd::Failed {
                        detail: String::new()
                    },
                    "observer must end with WatchEnd::Failed, got {other:?}"
                );
            }
        }
    }
    assert!(
        saw_prefix_pub,
        "observer must receive batch0 prefix before WatchEnd::Failed"
    );
    assert!(
        saw_failed_end,
        "observer must terminate with WatchEnd::Failed"
    );

    let frame = tokio::time::timeout(Duration::from_secs(2), watch.next_frame())
        .await
        .expect("watch frame promptly available")
        .expect("watch must receive batch0 prefix frame");
    assert_eq!(
        frame.value.get("batch"),
        Some(&json!("prefix-0")),
        "watch must observe batch0 doc update"
    );
    assert!(
        matches!(
            tokio::time::timeout(Duration::from_secs(2), watch.next_frame())
                .await
                .expect("watch end promptly available"),
            Err(WatchEnd::Failed { .. })
        ),
        "watch must terminate with WatchEnd::Failed after prefix frame"
    );

    assert_eq!(
        session.snapshot_doc(addr).await,
        Err(SessionError::SessionFailed),
        "poisoned session fails closed on snapshot_doc"
    );
    assert_eq!(
        session.get_task_published(prefix_task_id).await,
        Err(SessionError::SessionFailed),
        "poisoned session fails closed on get_task_published"
    );

    let reopened = Session::open(
        storage.inner_arc(),
        session_opts(Arc::new(SimClock::new(2_000)), 600_000),
    )
    .expect("reopen session over same storage");
    let doc_after = reopened
        .snapshot_doc(addr)
        .await
        .expect("snapshot reopened doc")
        .expect("doc exists");
    assert_eq!(
        doc_after.get("batch"),
        Some(&json!("prefix-0")),
        "reopened snapshot must contain batch0 doc update"
    );
    let task_after = reopened
        .get_task_published(prefix_task_id)
        .await
        .expect("get reopened task")
        .expect("batch0 task exists");
    assert_eq!(
        task_after.input,
        json!({ "origin": "batch-0" }),
        "reopened snapshot must contain batch0 task"
    );
    let all_tasks = reopened.scan_all_tasks().await.expect("scan all tasks");
    assert_eq!(
        all_tasks.len(),
        1,
        "batch1 tail task must NOT be visible in reopened storage"
    );
    reopened.close().await.expect("close reopened session");
}

type TaskJoin = tokio::task::JoinHandle<Result<TaskId, SessionError>>;

fn spawn_prefix_and_tail(
    session: &Session,
    cid: ConversationId,
    doc_id: DocumentId,
    spec: DocumentSpec,
) -> (TaskJoin, TaskJoin) {
    let s_prefix = session.clone();
    let batch0 = tokio::spawn(async move {
        s_prefix
            .commit(CommitOptions::default(), move |tx| {
                tx.write(move |w| {
                    w.change_doc(doc_id, &spec, |draft| {
                        if let Some(obj) = draft.state_mut().as_object_mut() {
                            obj.insert("batch".to_owned(), json!("prefix-0"));
                        }
                        Ok(())
                    })?;
                    w.create_task(
                        "app.prefix_task",
                        1,
                        json!({ "origin": "batch-0" }),
                        json!({}),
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
    });
    let s_tail = session.clone();
    let batch1 = tokio::spawn(async move {
        s_tail
            .commit(CommitOptions::default(), move |tx| {
                tx.write(|w| {
                    w.create_task(
                        "app.tail_task",
                        1,
                        json!({ "origin": "batch-1" }),
                        json!({}),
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
    });
    (batch0, batch1)
}

async fn run_multi_batch_prefix_visibility_case(plan: FaultPlan, expect_refused: bool) {
    let storage = Arc::new(ControllableStorage::new());
    let session = Session::open(
        Arc::<ControllableStorage>::clone(&storage),
        session_opts(Arc::new(SimClock::new(1_000)), 600_000),
    )
    .expect("open session");

    let spec = latest_spec("app.prefix");
    let (cid, doc_id) = seed_conv_and_doc(&session, "app.prefix").await;
    let addr = conv_addr("app.prefix", cid);
    let mut watch = session
        .watch_doc(&addr)
        .await
        .expect("watch doc")
        .expect("doc exists");
    let mut observer = session.observe_commits().expect("observe commits");

    let (entered_rx, release_tx) = storage.arm_gate_on_call(1);
    storage.set_fault_on_call(2, plan);
    let s_blocker = session.clone();
    let blocker = tokio::spawn(async move {
        s_blocker
            .commit(CommitOptions::default(), move |tx| {
                tx.write(|w| w.create_conversation(ConversationOwnership::Ownerless))
            })
            .await
    });
    tokio::task::spawn_blocking(move || entered_rx.recv_timeout(Duration::from_secs(3)))
        .await
        .expect("spawn_blocking join")
        .expect("commit actor entered gated commit 1");

    let (batch0, batch1) = spawn_prefix_and_tail(&session, cid, doc_id, spec);
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    release_tx.send(()).expect("release gated commit");

    assert!(
        blocker.await.expect("join blocker").is_ok(),
        "gated seed commit must succeed before next group"
    );
    let prefix_task_id = batch0
        .await
        .expect("join batch0")
        .expect("batch0 prefix must resolve Ok");
    let batch1_res = batch1.await.expect("join batch1");
    assert!(
        if expect_refused {
            matches!(batch1_res, Err(SessionError::Refused(_)))
        } else {
            matches!(batch1_res, Err(SessionError::Storage(_)))
        },
        "batch1 must fail with expected error, got {batch1_res:?}"
    );
    assert!(
        storage.max_batch_seen() >= 2,
        "batch0 and batch1 must be submitted together in a single group commit"
    );
    assert!(
        session.is_failed(),
        "session must transition to poisoned after refused/fatal group"
    );
    verify_prefix_streams_and_reopen(
        &session,
        &storage,
        &addr,
        prefix_task_id,
        &mut watch,
        &mut observer,
    )
    .await;
}

#[tokio::test]
async fn refused_group_prefix_remains_visible_before_and_after_reopen() {
    bind_matrix_case("DURABLE-L4-CLOSE-CONVERGENCE-AND-DRIVER-FATAL");
    run_multi_batch_prefix_visibility_case(FaultPlan::RefuseAfterFirstBatch, true).await;
}

#[tokio::test]
async fn fatal_group_prefix_remains_visible_before_and_after_reopen() {
    bind_matrix_case("DURABLE-L4-CLOSE-CONVERGENCE-AND-DRIVER-FATAL");
    run_multi_batch_prefix_visibility_case(FaultPlan::FatalAfterFirstReceipt, false).await;
}

fn spawn_append_entry(
    session: &Session,
    cid: ConversationId,
    text: &'static str,
) -> tokio::task::JoinHandle<Result<EntryId, SessionError>> {
    let s = session.clone();
    tokio::spawn(async move {
        s.commit(CommitOptions::default(), move |tx| {
            tx.write(move |w| {
                w.append_entry(
                    cid,
                    EntryDraft {
                        kind: "sys.user".to_owned(),
                        model: Some(vec![ModelMessage::user_text(text)]),
                        data: None,
                        head: Some(EntryHead::SelfEntry),
                        edits: Vec::new(),
                        by_task_id: None,
                    },
                )
            })
        })
        .await
    })
}

async fn seed_idle_and_watched_docs(session: &Session) -> (ConversationId, DocumentId) {
    let idle_spec = latest_spec("app.idle");
    let watch_spec = latest_spec("app.watch");
    let (cid, _idle_id, watch_doc_id) = session
        .commit(CommitOptions::default(), move |tx| {
            tx.write(move |w| {
                let cid = w.create_conversation(ConversationOwnership::Ownerless)?;
                let scope = DocumentScope::Conversation {
                    conversation_id: cid,
                    policy: ConversationDocPolicy::Latest {
                        fork: LatestForkPolicy::Initial,
                    },
                };
                let d_idle = w.create_doc(&idle_spec, scope.clone(), None)?;
                let d_watch = w.create_doc(&watch_spec, scope, None)?;
                Ok((cid, d_idle, d_watch))
            })
        })
        .await
        .expect("seed idle and watched docs");
    (cid, watch_doc_id)
}

#[tokio::test]
async fn interleaved_evict_and_watch_preserve_group_commit_batching_and_correctness() {
    bind_matrix_case("DURABLE-L4-CLOSE-CONVERGENCE-AND-DRIVER-FATAL");
    let clock = Arc::new(SimClock::new(1_000));
    let storage = Arc::new(ControllableStorage::new());
    let session = Session::open(
        Arc::<ControllableStorage>::clone(&storage),
        session_opts(Arc::clone(&clock), 5_000),
    )
    .expect("open session");

    let (cid, watch_doc_id) = seed_idle_and_watched_docs(&session).await;
    let watch_addr = conv_addr("app.watch", cid);
    let _pinned_watch = session
        .watch_doc(&watch_addr)
        .await
        .expect("pin watched doc")
        .expect("watched doc exists");
    clock.advance_ms(10_000);

    let (entered_rx, release_tx) = storage.arm_gate_on_call(1);
    let s_blocker = session.clone();
    let blocker = tokio::spawn(async move {
        s_blocker
            .commit(CommitOptions::default(), move |tx| {
                tx.write(|w| w.create_conversation(ConversationOwnership::Ownerless))
            })
            .await
    });
    tokio::task::spawn_blocking(move || entered_rx.recv_timeout(Duration::from_secs(3)))
        .await
        .expect("join gate waiter")
        .expect("entered gated commit");

    let c1 = spawn_append_entry(&session, cid, "interleaved-1");
    let s_watch = session.clone();
    let watch_addr_clone = watch_addr.clone();
    let watch_handle = tokio::spawn(async move { s_watch.watch_doc(&watch_addr_clone).await });
    let s_evict = session.clone();
    let evict_handle = tokio::task::spawn_blocking(move || s_evict.evict_idle_docs());
    let c2 = spawn_append_entry(&session, cid, "interleaved-2");
    let s_c3 = session.clone();
    let w_spec_update = latest_spec("app.watch");
    let c3 = tokio::spawn(async move {
        s_c3.commit(CommitOptions::default(), move |tx| {
            let _prefetched = tx.doc(watch_doc_id)?;
            tx.write(move |w| {
                w.change_doc(watch_doc_id, &w_spec_update, |draft| {
                    if let Some(obj) = draft.state_mut().as_object_mut() {
                        obj.insert("v".to_owned(), json!(42));
                    }
                    Ok(())
                })
            })
        })
        .await
    });

    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    release_tx.send(()).expect("release gate");

    let _ = blocker.await.expect("join blocker").expect("blocker ok");
    let _ = c1.await.expect("join c1").expect("c1 ok");
    let _ = c2.await.expect("join c2").expect("c2 ok");
    c3.await.expect("join c3").expect("c3 ok");
    let mut watch = watch_handle
        .await
        .expect("join watch")
        .expect("watch ok")
        .expect("doc exists");
    let evicted = evict_handle
        .await
        .expect("join evict")
        .expect("evict returns Ok");

    assert!(
        storage.max_batch_seen() >= 2,
        "interleaved EvictIdleDocs and WatchDoc must preserve group commit batching"
    );
    assert!(
        evicted <= 1,
        "at most the single idle doc may be evicted by the interleaved call, got {evicted}"
    );
    assert_eq!(
        session.cached_doc_count(),
        1,
        "only the watched doc must remain resident after idle eviction"
    );
    assert!(
        watch.value().get("v") == Some(&json!(42))
            || matches!(watch.try_next_frame(), Some(Ok(ref f)) if f.value.get("v") == Some(&json!(42))),
        "watch must reflect update committed across interleaved admin ops"
    );
    session.close().await.expect("close session");
}

#[tokio::test]
async fn hot_path_commits_creating_entries_and_updating_docs_execute_zero_storage_reads() {
    let storage = Arc::new(ControllableStorage::new());
    let session = Session::open(
        Arc::<ControllableStorage>::clone(&storage),
        session_opts(Arc::new(SimClock::new(1_000)), 600_000),
    )
    .expect("open session");

    let spec = latest_spec("app.hot");
    let (cid, doc_id) = seed_conv_and_doc(&session, "app.hot").await;
    let addr = conv_addr("app.hot", cid);
    let _warm = session
        .snapshot_doc(&addr)
        .await
        .expect("warm doc snapshot");
    let reads_before = storage.read_calls();

    for step in 0..10u64 {
        let s = spec.clone();
        session
            .commit(CommitOptions::default(), move |tx| {
                tx.write(move |w| {
                    let _eid = w.append_entry(
                        cid,
                        EntryDraft {
                            kind: "sys.user".to_owned(),
                            model: Some(vec![ModelMessage::user_text(format!("hot-{step}"))]),
                            data: None,
                            head: Some(EntryHead::SelfEntry),
                            edits: Vec::new(),
                            by_task_id: None,
                        },
                    )?;
                    w.change_doc(doc_id, &s, |draft| {
                        if let Some(obj) = draft.state_mut().as_object_mut() {
                            obj.insert("step".to_owned(), json!(step));
                        }
                        Ok(())
                    })?;
                    let _tid = w.create_task(
                        "app.hot_task",
                        1,
                        json!({ "step": step }),
                        json!({}),
                        &TaskCreateOptions {
                            ownership: TaskOwnership::Conversation,
                            conversation_id: cid,
                            background: false,
                            abandon_on_restart: false,
                        },
                    )?;
                    Ok(())
                })
            })
            .await
            .expect("hot-path immediate commit");
    }

    assert_eq!(
        storage.read_calls(),
        reads_before,
        "hot-path immediate commits creating entries, tasks, and updating warm docs must execute zero storage reads"
    );

    let snap = session
        .snapshot_doc(&addr)
        .await
        .expect("snapshot warm doc")
        .expect("doc exists");
    assert_eq!(
        snap.get("step"),
        Some(&json!(9)),
        "latest doc value matches"
    );
    assert_eq!(
        storage.read_calls(),
        reads_before,
        "snapshot after hot-path writes must also execute zero storage reads"
    );
    session.close().await.expect("close session");
}
