#![expect(
    clippy::expect_used,
    reason = "durable acceptance tests fail loudly on unexpected setup or runtime errors"
)]

use pcode_backend_core::SimClock;
use pcode_delta::{JsonObject, JsonValue};
use pcode_durable_core::{
    CommitOutcome, ConversationDocPolicy, ConversationId, ConversationOwnership, ConversationQuery,
    ConversationRecord, Cursor, DocumentAddress, DocumentId, DocumentPoint, DocumentQuery,
    DocumentScope, DocumentScopeKey, DocumentScopeKind, DocumentSpec, EntryDraft, EntryId,
    EntryQuery, EntryRecord, JoinPolicy, LatestForkPolicy, NextTaskState, Page, Seq, SessionError,
    SignalDeliveryResult, SignalSpec, Storage, StorageCounters, StorageError, StorageWrite,
    StoredDocument, SubmissionId, SubmissionQuery, SubmissionRecord, TaskCreateOptions, TaskId,
    TaskOutcome, TaskOwnership, TaskQuery, TaskRecord, TaskStatus, Wake, WakeReason,
};
use pcode_durable_engine::{
    BoxFuture, CommitOptions, Persistence, SchedulerOptions, Session, SessionOptions, TaskHandler,
    TaskRegistry, TaskRuntime, TaskScheduler,
};
use pcode_durable_sqlite::SqliteStorage;
use proptest::prelude::*;
use serde_json::json;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::task::{Context, Poll, Wake as TaskWake, Waker};
use std::time::Duration;
use tokio::sync::Barrier;

fn bind_matrix_case(id: &str) {
    assert_ne!(id, "", "matrix case id must be non-empty");
}

static TEMP_SEQ: AtomicU64 = AtomicU64::new(0);

fn temp_db_path(label: &str) -> PathBuf {
    let n = TEMP_SEQ.fetch_add(1, Ordering::SeqCst);
    std::env::temp_dir().join(format!(
        "pcode-durable-engine-matrix-{label}-{}-{n}.sqlite",
        std::process::id()
    ))
}

fn cleanup_db(path: &Path) {
    let _db = std::fs::remove_file(path);
    let _wal = std::fs::remove_file(path.with_extension("sqlite-wal"));
    let _shm = std::fs::remove_file(path.with_extension("sqlite-shm"));
}

fn session_opts(clock: Arc<SimClock>) -> SessionOptions {
    SessionOptions {
        clock,
        read_only: false,
        document_retention_ms: 600_000,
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

struct CountingStorage {
    inner: SqliteStorage,
    read_calls: Arc<AtomicUsize>,
    commit_delay: Duration,
    delay_next_only: Arc<AtomicBool>,
}

impl CountingStorage {
    fn in_memory() -> (Self, Arc<AtomicUsize>) {
        let reads = Arc::new(AtomicUsize::new(0));
        (
            Self {
                inner: SqliteStorage::open_in_memory().expect("open in-memory sqlite"),
                read_calls: Arc::clone(&reads),
                commit_delay: Duration::ZERO,
                delay_next_only: Arc::new(AtomicBool::new(false)),
            },
            reads,
        )
    }

    fn slow_in_memory(delay: Duration) -> (Self, Arc<AtomicBool>) {
        let armed = Arc::new(AtomicBool::new(true));
        (
            Self {
                inner: SqliteStorage::open_in_memory().expect("open in-memory sqlite"),
                read_calls: Arc::new(AtomicUsize::new(0)),
                commit_delay: delay,
                delay_next_only: Arc::clone(&armed),
            },
            armed,
        )
    }
}

impl Storage for CountingStorage {
    fn commit(
        &self,
        batches: &[&[StorageWrite]],
        receive: &mut dyn FnMut(usize, Seq),
    ) -> Result<CommitOutcome, StorageError> {
        if !self.commit_delay.is_zero() && self.delay_next_only.swap(false, Ordering::SeqCst) {
            std::thread::sleep(self.commit_delay);
        }
        self.inner.commit(batches, receive)
    }

    fn commit_validated(
        &self,
        batches: &[&[StorageWrite]],
        receive: &mut dyn FnMut(usize, Seq),
    ) -> Result<CommitOutcome, StorageError> {
        if !self.commit_delay.is_zero() && self.delay_next_only.swap(false, Ordering::SeqCst) {
            std::thread::sleep(self.commit_delay);
        }
        self.inner.commit_validated(batches, receive)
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

struct FaultInjectingStorage {
    inner: SqliteStorage,
    countdown: AtomicI64,
    commits_seen: AtomicUsize,
}

impl FaultInjectingStorage {
    fn open(path: &Path, fail_at_commit: Option<usize>) -> Self {
        let initial = match fail_at_commit {
            Some(idx) => i64::try_from(idx).expect("countdown fits i64"),
            None => -1,
        };
        Self {
            inner: SqliteStorage::open_file(path).expect("open fault sqlite"),
            countdown: AtomicI64::new(initial),
            commits_seen: AtomicUsize::new(0),
        }
    }

    fn commits_seen(&self) -> usize {
        self.commits_seen.load(Ordering::SeqCst)
    }

    fn run_commit(
        &self,
        batches: &[&[StorageWrite]],
        receive: &mut dyn FnMut(usize, Seq),
        validated: bool,
    ) -> Result<CommitOutcome, StorageError> {
        self.commits_seen.fetch_add(1, Ordering::SeqCst);
        let prev = self.countdown.load(Ordering::SeqCst);
        if prev == 0 {
            self.countdown.store(-1, Ordering::SeqCst);
            return Err(StorageError::Backend {
                detail: "injected crash at commit boundary".to_owned(),
            });
        }
        if prev > 0 {
            self.countdown.store(prev - 1, Ordering::SeqCst);
        }
        if validated {
            self.inner.commit_validated(batches, receive)
        } else {
            self.inner.commit(batches, receive)
        }
    }
}

impl Storage for FaultInjectingStorage {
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
        self.inner.get_conversation(id)
    }

    fn scan_conversations(
        &self,
        query: &ConversationQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Result<Page<ConversationRecord>, StorageError> {
        self.inner.scan_conversations(query, limit, cursor)
    }

    fn get_entry(&self, id: EntryId) -> Result<Option<EntryRecord>, StorageError> {
        self.inner.get_entry(id)
    }

    fn get_entry_seq(&self, id: EntryId) -> Result<Option<Seq>, StorageError> {
        self.inner.get_entry_seq(id)
    }

    fn scan_entries(
        &self,
        query: &EntryQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Result<Page<EntryRecord>, StorageError> {
        self.inner.scan_entries(query, limit, cursor)
    }

    fn get_task(&self, id: TaskId) -> Result<Option<TaskRecord>, StorageError> {
        self.inner.get_task(id)
    }

    fn scan_tasks(
        &self,
        query: &TaskQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Result<Page<TaskRecord>, StorageError> {
        self.inner.scan_tasks(query, limit, cursor)
    }

    fn get_submission(&self, id: SubmissionId) -> Result<Option<SubmissionRecord>, StorageError> {
        self.inner.get_submission(id)
    }

    fn get_submission_by_request_id(
        &self,
        conversation_id: ConversationId,
        request_id: &str,
    ) -> Result<Option<SubmissionRecord>, StorageError> {
        self.inner
            .get_submission_by_request_id(conversation_id, request_id)
    }

    fn scan_submissions(
        &self,
        query: &SubmissionQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Result<Page<SubmissionRecord>, StorageError> {
        self.inner.scan_submissions(query, limit, cursor)
    }

    fn get_document(
        &self,
        id: DocumentId,
        at: DocumentPoint,
    ) -> Result<Option<StoredDocument>, StorageError> {
        self.inner.get_document(id, at)
    }

    fn find_document_by_address(
        &self,
        address: &DocumentAddress,
        at: DocumentPoint,
    ) -> Result<Option<StoredDocument>, StorageError> {
        self.inner.find_document_by_address(address, at)
    }

    fn query_documents(&self, query: &DocumentQuery) -> Result<Vec<StoredDocument>, StorageError> {
        self.inner.query_documents(query)
    }

    fn next_counters(&self) -> Result<StorageCounters, StorageError> {
        self.inner.next_counters()
    }
}

struct CountingWaker {
    wakes: Arc<AtomicUsize>,
}

impl TaskWake for CountingWaker {
    fn wake(self: Arc<Self>) {
        self.wakes.fetch_add(1, Ordering::SeqCst);
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.wakes.fetch_add(1, Ordering::SeqCst);
    }
}

struct SleepTaskHandler;

impl TaskHandler for SleepTaskHandler {
    fn kind(&self) -> &'static str {
        "app.sleep"
    }

    fn version(&self) -> u32 {
        1
    }

    fn initial_checkpoint(&self, _input: &JsonValue) -> Result<JsonValue, SessionError> {
        Ok(json!({ "phase": "sleep" }))
    }

    fn run_phase<'a>(
        &'a self,
        _task: &'a TaskRecord,
        _checkpoint: &'a JsonValue,
        wake: Option<&'a WakeReason>,
        runtime: &'a TaskRuntime,
    ) -> BoxFuture<'a, Result<(), SessionError>> {
        let has_wake = wake.is_some();
        Box::pin(async move {
            runtime
                .commit(CommitOptions::default(), move |_tx, _cur| {
                    if has_wake {
                        Ok(Some(NextTaskState::Terminal {
                            outcome: TaskOutcome::Completed {
                                result: json!({ "woke": true }),
                            },
                        }))
                    } else {
                        Ok(Some(NextTaskState::Sleeping {
                            checkpoint: json!({ "phase": "waiting" }),
                            until: Some(999_999),
                            signals: Vec::new(),
                        }))
                    }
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

struct PanicHandler;

impl TaskHandler for PanicHandler {
    fn kind(&self) -> &'static str {
        "app.panic"
    }

    fn version(&self) -> u32 {
        1
    }

    fn initial_checkpoint(&self, _input: &JsonValue) -> Result<JsonValue, SessionError> {
        Ok(json!({}))
    }

    fn run_phase<'a>(
        &'a self,
        _task: &'a TaskRecord,
        _checkpoint: &'a JsonValue,
        _wake: Option<&'a WakeReason>,
        _runtime: &'a TaskRuntime,
    ) -> BoxFuture<'a, Result<(), SessionError>> {
        Box::pin(async move {
            #[expect(clippy::panic, reason = "intentional panic to verify self-healing")]
            {
                panic!("intentional handler panic");
            }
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

struct WaitParentHandler;

impl TaskHandler for WaitParentHandler {
    fn kind(&self) -> &'static str {
        "app.wait_parent"
    }

    fn version(&self) -> u32 {
        1
    }

    fn initial_checkpoint(&self, _input: &JsonValue) -> Result<JsonValue, SessionError> {
        Ok(json!({ "phase": "wait" }))
    }

    fn run_phase<'a>(
        &'a self,
        task: &'a TaskRecord,
        _checkpoint: &'a JsonValue,
        wake: Option<&'a WakeReason>,
        runtime: &'a TaskRuntime,
    ) -> BoxFuture<'a, Result<(), SessionError>> {
        let target_raw = task
            .input
            .get("target")
            .and_then(JsonValue::as_u64)
            .unwrap_or(0);
        let woke = wake.is_some();
        Box::pin(async move {
            runtime
                .commit(CommitOptions::default(), move |_tx, _cur| {
                    if woke {
                        Ok(Some(NextTaskState::Terminal {
                            outcome: TaskOutcome::Completed {
                                result: json!({ "parent_woke": true }),
                            },
                        }))
                    } else {
                        let target = TaskId::new(target_raw).expect("valid target task id");
                        Ok(Some(NextTaskState::Waiting {
                            checkpoint: json!({ "phase": "waiting" }),
                            on: vec![target],
                            policy: JoinPolicy::AllSettled,
                        }))
                    }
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

struct InstantChildHandler;

impl TaskHandler for InstantChildHandler {
    fn kind(&self) -> &'static str {
        "app.child"
    }

    fn version(&self) -> u32 {
        1
    }

    fn initial_checkpoint(&self, _input: &JsonValue) -> Result<JsonValue, SessionError> {
        Ok(json!({}))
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
                        outcome: TaskOutcome::Completed { result: json!(1) },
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
                            reason: None,
                            result: None,
                        },
                    }))
                })
                .await
        })
    }
}

struct ParentSpawnsChildHandler;

impl TaskHandler for ParentSpawnsChildHandler {
    fn kind(&self) -> &'static str {
        "app.parent"
    }

    fn version(&self) -> u32 {
        1
    }

    fn initial_checkpoint(&self, _input: &JsonValue) -> Result<JsonValue, SessionError> {
        Ok(json!({}))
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
            runtime
                .commit(CommitOptions::default(), move |tx, _cur| {
                    let _child = tx.create_task(
                        "app.child",
                        1,
                        json!({}),
                        json!({}),
                        &TaskCreateOptions {
                            ownership: TaskOwnership::Task(tid),
                            conversation_id: cid,
                            background: false,
                            abandon_on_restart: false,
                        },
                    )?;
                    Ok(Some(NextTaskState::Terminal {
                        outcome: TaskOutcome::Completed {
                            result: json!("done"),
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
                            reason: None,
                            result: None,
                        },
                    }))
                })
                .await
        })
    }
}

struct BarrierHandler {
    barrier: Arc<Barrier>,
}

impl TaskHandler for BarrierHandler {
    fn kind(&self) -> &'static str {
        "app.barrier_mode"
    }

    fn version(&self) -> u32 {
        1
    }

    fn initial_checkpoint(&self, _input: &JsonValue) -> Result<JsonValue, SessionError> {
        Ok(json!({}))
    }

    fn run_phase<'a>(
        &'a self,
        _task: &'a TaskRecord,
        _checkpoint: &'a JsonValue,
        _wake: Option<&'a WakeReason>,
        runtime: &'a TaskRuntime,
    ) -> BoxFuture<'a, Result<(), SessionError>> {
        let barrier = Arc::clone(&self.barrier);
        Box::pin(async move {
            let _ = barrier.wait().await;
            runtime
                .commit(CommitOptions::default(), |_tx, _cur| {
                    Ok(Some(NextTaskState::Terminal {
                        outcome: TaskOutcome::Completed {
                            result: json!(true),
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

async fn seed_sleep_task_and_doc(session: &Session) -> (ConversationId, TaskId, DocumentId) {
    let doc_spec = latest_spec("app.concurrent");
    session
        .commit(CommitOptions::default(), move |tx| {
            tx.write(move |w| {
                let cid = w.create_conversation(ConversationOwnership::Ownerless)?;
                let tid = w.create_task(
                    "app.sleep",
                    1,
                    json!({}),
                    json!({ "phase": "sleep" }),
                    &TaskCreateOptions {
                        ownership: TaskOwnership::Conversation,
                        conversation_id: cid,
                        background: false,
                        abandon_on_restart: false,
                    },
                )?;
                let did = w.create_doc(
                    &doc_spec,
                    DocumentScope::Conversation {
                        conversation_id: cid,
                        policy: ConversationDocPolicy::Latest {
                            fork: LatestForkPolicy::Initial,
                        },
                    },
                    None,
                )?;
                Ok((cid, tid, did))
            })
        })
        .await
        .expect("seed task and doc")
}

#[tokio::test]
async fn slow_disk_group_commit_preserves_concurrent_signal_and_abort_without_lost_update() {
    bind_matrix_case("DURABLE-L1-GROUP-COMMIT-NO-LOST-UPDATE");
    let (slow, armed) = CountingStorage::slow_in_memory(Duration::from_millis(80));
    let storage: Arc<dyn Storage> = Arc::new(slow);
    let clock = Arc::new(SimClock::new(1_000));
    let session = Session::open(storage, session_opts(clock)).expect("open session");

    let registry = TaskRegistry::new();
    let _reg = registry
        .register(Arc::new(SleepTaskHandler))
        .expect("register sleep handler");
    let scheduler = TaskScheduler::new(session.clone(), registry, SchedulerOptions::default());

    let (cid, tid, doc_id) = seed_sleep_task_and_doc(&session).await;
    let sig_spec = SignalSpec::new("app.sig", 1, Arc::new(|_| true), None).expect("signal spec");
    let sched_sig = scheduler.clone();
    let sched_abort = scheduler.clone();
    let s_doc_a = session.clone();
    let s_doc_b = session.clone();
    let doc_spec_a = latest_spec("app.concurrent");
    let doc_spec_b = latest_spec("app.concurrent");
    armed.store(true, Ordering::SeqCst);

    let (sig_res, abort_res, doc_a, doc_b) = tokio::join!(
        sched_sig.deliver_signal(tid, &sig_spec, "k1", json!({ "ok": true })),
        sched_abort.abort_task(tid),
        s_doc_a.commit(CommitOptions::default(), move |tx| {
            tx.write(move |w| {
                w.change_doc(doc_id, &doc_spec_a, |c| {
                    if let Some(obj) = c.state_mut().as_object_mut() {
                        obj.insert("a".to_owned(), json!(1));
                    }
                    Ok(())
                })
            })
        }),
        s_doc_b.commit(CommitOptions::default(), move |tx| {
            tx.write(move |w| {
                w.change_doc(doc_id, &doc_spec_b, |c| {
                    if let Some(obj) = c.state_mut().as_object_mut() {
                        obj.insert("b".to_owned(), json!(2));
                    }
                    Ok(())
                })
            })
        }),
    );

    assert_eq!(
        sig_res,
        Ok(SignalDeliveryResult::Delivered),
        "signal delivery must succeed under slow commit"
    );
    assert!(
        abort_res.is_ok(),
        "abort_task must succeed under slow commit"
    );
    assert!(doc_a.is_ok(), "doc mutation a must succeed");
    assert!(doc_b.is_ok(), "doc mutation b must succeed");

    let task = session
        .get_task_published(tid)
        .await
        .expect("get task")
        .expect("task exists");
    assert!(
        task.abort_requested,
        "abort_requested flag must not be lost"
    );
    assert!(
        task.get_signal_memo("app.sig", "k1")
            .expect("decode memo")
            .is_some(),
        "signal memo must not be lost when interleaved with abort_task"
    );

    let doc = session
        .snapshot_doc(&conv_addr("app.concurrent", cid))
        .await
        .expect("snapshot doc")
        .expect("doc exists");
    assert_eq!(doc.get("a"), Some(&json!(1)), "doc field a must survive");
    assert_eq!(doc.get("b"), Some(&json!(2)), "doc field b must survive");

    scheduler.close().await.expect("close scheduler");
}

#[tokio::test]
async fn panic_in_concurrent_task_handler_self_heals_to_faulted_and_wakes_parent() {
    bind_matrix_case("DURABLE-L4-PANIC-SELF-HEALING-FAULTED");
    let storage = Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    let storage_copy = Arc::clone(&storage);
    let storage_dyn: Arc<dyn Storage> = storage_copy;
    let session = Session::open(storage_dyn, session_opts(Arc::new(SimClock::new(1_000))))
        .expect("open session");

    let registry = TaskRegistry::new();
    let _g1 = registry
        .register(Arc::new(PanicHandler))
        .expect("register panic handler");
    let _g2 = registry
        .register(Arc::new(WaitParentHandler))
        .expect("register wait parent handler");
    let scheduler = TaskScheduler::new(session.clone(), registry, SchedulerOptions::default());

    let (panic_tid, parent_tid) = session
        .commit(CommitOptions::default(), move |tx| {
            tx.write(|w| {
                let cid = w.create_conversation(ConversationOwnership::Ownerless)?;
                let opts = TaskCreateOptions {
                    ownership: TaskOwnership::Conversation,
                    conversation_id: cid,
                    background: false,
                    abandon_on_restart: false,
                };
                let p_tid = w.create_task("app.panic", 1, json!({}), json!({}), &opts)?;
                let w_tid = w.create_task(
                    "app.wait_parent",
                    1,
                    json!({ "target": p_tid.get() }),
                    json!({ "phase": "wait" }),
                    &opts,
                )?;
                Ok((p_tid, w_tid))
            })
        })
        .await
        .expect("spawn panic and waiter");

    scheduler.resume().expect("resume concurrent driver");

    let panic_outcome =
        tokio::time::timeout(Duration::from_secs(3), scheduler.wait_for_task(panic_tid))
            .await
            .expect("panicking task must self-heal promptly without manual abort_task")
            .expect("wait_for_task succeeds");
    assert!(
        matches!(panic_outcome, TaskOutcome::Faulted { .. }),
        "panicking task must resolve to TaskOutcome::Faulted, got {panic_outcome:?}"
    );

    let parent_outcome =
        tokio::time::timeout(Duration::from_secs(3), scheduler.wait_for_task(parent_tid))
            .await
            .expect("waiting parent must wake promptly after child panic")
            .expect("parent wait succeeds");
    assert!(
        matches!(parent_outcome, TaskOutcome::Completed { .. }),
        "waiting parent must complete after waking, got {parent_outcome:?}"
    );

    scheduler.close().await.expect("close scheduler");
}

#[tokio::test]
async fn warm_cache_snapshot_and_deferred_streaming_perform_zero_storage_reads_and_ryow() {
    bind_matrix_case("DURABLE-L2-READ-PATH-LOCKFREE-DEFERRED");
    bind_matrix_case("DURABLE-L2-WARM-CACHE-ZERO-SQL-READ");
    let (counting, reads) = CountingStorage::in_memory();
    let storage: Arc<dyn Storage> = Arc::new(counting);
    let session =
        Session::open(storage, session_opts(Arc::new(SimClock::new(1_000)))).expect("open session");

    let spec = latest_spec("app.stream");
    let (cid, did) = session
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
        .expect("create doc");

    let addr = conv_addr("app.stream", cid);
    let _warm = session.snapshot_doc(&addr).await.expect("warm snapshot");
    let reads_before = reads.load(Ordering::SeqCst);

    let _warm_again = session
        .snapshot_doc(&addr)
        .await
        .expect("second warm snapshot");
    assert_eq!(
        reads.load(Ordering::SeqCst),
        reads_before,
        "warm non-deferred snapshot_doc must hit PublishedSnapshot with zero Storage reads"
    );

    for step in 0..5u64 {
        let s = latest_spec("app.stream");
        session
            .commit(
                CommitOptions {
                    persistence: Persistence::Deferred { within_ms: 60_000 },
                },
                move |tx| {
                    tx.write(move |w| {
                        w.change_doc(did, &s, |c| {
                            if let Some(obj) = c.state_mut().as_object_mut() {
                                obj.insert("step".to_owned(), json!(step));
                            }
                            Ok(())
                        })
                    })
                },
            )
            .await
            .expect("deferred update");

        let snap = tokio::time::timeout(Duration::from_millis(200), session.snapshot_doc(&addr))
            .await
            .expect("snapshot_doc must stay lock-free during deferred window")
            .expect("snapshot_doc succeeds")
            .expect("doc exists");
        assert_eq!(
            snap.get("step"),
            Some(&json!(step)),
            "DeferredOverlay must satisfy read-your-own-writes immediately"
        );
    }

    let reads_after = reads.load(Ordering::SeqCst);
    assert_eq!(
        reads_after, reads_before,
        "warm-cache snapshot_doc and deferred streaming must execute zero underlying Storage reads"
    );

    session.close().await.expect("close session");
}

#[tokio::test]
async fn active_task_graph_stays_bounded_and_completing_drains_across_220_lifecycles() {
    bind_matrix_case("DURABLE-L3-ACTIVE-TASK-GRAPH-BOUNDED");
    let storage = Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    let storage_copy = Arc::clone(&storage);
    let storage_dyn: Arc<dyn Storage> = storage_copy;
    let session = Session::open(storage_dyn, session_opts(Arc::new(SimClock::new(1_000))))
        .expect("open session");

    let registry = TaskRegistry::new();
    let _g1 = registry
        .register(Arc::new(ParentSpawnsChildHandler))
        .expect("register parent");
    let _g2 = registry
        .register(Arc::new(InstantChildHandler))
        .expect("register child");
    let scheduler = TaskScheduler::new(session.clone(), registry, SchedulerOptions::default());

    let cid = session
        .commit(CommitOptions::default(), move |tx| {
            tx.write(|w| w.create_conversation(ConversationOwnership::Ownerless))
        })
        .await
        .expect("create conversation");

    let mut parent_ids = Vec::with_capacity(220);
    for _ in 0..220usize {
        let tid = session
            .commit(CommitOptions::default(), move |tx| {
                tx.write(move |w| {
                    w.create_task(
                        "app.parent",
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
            })
            .await
            .expect("create parent task");
        parent_ids.push(tid);
    }

    let drain_res = tokio::time::timeout(Duration::from_secs(10), scheduler.run_until_idle())
        .await
        .expect("drain 220 parent-child pairs must complete within 10s");
    drain_res.expect("drain 220 parent-child pairs");
    for pid in parent_ids {
        let rec = session
            .get_task_published(pid)
            .await
            .expect("get parent")
            .expect("parent exists");
        assert_eq!(
            rec.status(),
            TaskStatus::Terminal,
            "completing parent must auto-drain to Terminal"
        );
    }

    assert_eq!(
        scheduler.wake().await,
        Ok(Wake {
            active: false,
            at: None,
        }),
        "scheduler wake must be idle after all tasks terminate"
    );

    let active_in_db = storage
        .scan_tasks(
            &TaskQuery {
                exclude_terminal: true,
                ..TaskQuery::default()
            },
            10,
            None,
        )
        .expect("scan non-terminal tasks");
    assert!(
        active_in_db.items.is_empty(),
        "zero non-terminal tasks may remain in storage"
    );

    scheduler.close().await.expect("close scheduler");
}

#[tokio::test]
async fn dropping_public_session_future_at_every_pending_yield_preserves_progress() {
    bind_matrix_case("DURABLE-L1-CANCEL-SAFETY-YIELD");
    let storage = Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    let storage_copy = Arc::clone(&storage);
    let storage_dyn: Arc<dyn Storage> = storage_copy;
    let session = Session::open(storage_dyn, session_opts(Arc::new(SimClock::new(1_000))))
        .expect("open session");

    let cid = session
        .commit(CommitOptions::default(), move |tx| {
            tx.write(|w| w.create_conversation(ConversationOwnership::Ownerless))
        })
        .await
        .expect("create conversation");

    let wakes = Arc::new(AtomicUsize::new(0));
    let waker = Waker::from(Arc::new(CountingWaker {
        wakes: Arc::clone(&wakes),
    }));
    let mut cx = Context::from_waker(&waker);

    for poll_budget in 0..8usize {
        let s = session.clone();
        let mut fut = Pin::from(Box::new(s.commit(CommitOptions::default(), move |tx| {
            tx.write(move |w| {
                w.append_entry(
                    cid,
                    EntryDraft {
                        kind: "sys.user".to_owned(),
                        model: None,
                        data: Some(json!({ "budget": poll_budget })),
                        head: None,
                        edits: Vec::new(),
                        by_task_id: None,
                    },
                )
            })
        })));
        for _ in 0..poll_budget {
            if matches!(fut.as_mut().poll(&mut cx), Poll::Ready(_)) {
                break;
            }
        }
        drop(fut);
    }

    let final_eid = tokio::time::timeout(
        Duration::from_secs(3),
        session.commit(CommitOptions::default(), move |tx| {
            tx.write(move |w| {
                w.append_entry(
                    cid,
                    EntryDraft {
                        kind: "sys.user".to_owned(),
                        model: None,
                        data: Some(json!({ "final": true })),
                        head: None,
                        edits: Vec::new(),
                        by_task_id: None,
                    },
                )
            })
        }),
    )
    .await
    .expect("commit after cancelled futures must not deadlock")
    .expect("commit after cancelled futures succeeds");

    let entry = session
        .get_entry(final_eid)
        .await
        .expect("get entry")
        .expect("entry exists");
    assert_eq!(entry.data, Some(json!({ "final": true })));
    assert!(
        !session.is_failed(),
        "cancel-dropped futures must not poison"
    );
    tokio::time::timeout(Duration::from_secs(3), session.close())
        .await
        .expect("close must not deadlock")
        .expect("close succeeds");
}

#[derive(Debug, Clone)]
enum ModelOp {
    CreateConv,
    AppendEntry { conv_idx: usize, val: u32 },
    CreateDoc { conv_idx: usize },
    UpdateDoc { conv_idx: usize, val: u32 },
    RetireDoc { conv_idx: usize },
    ReadDoc { conv_idx: usize },
}

#[derive(Default)]
struct RefModel {
    convs: Vec<ConversationId>,
    entries: BTreeMap<EntryId, JsonValue>,
    docs: BTreeMap<ConversationId, (DocumentId, BTreeMap<String, JsonValue>)>,
}

fn arb_model_ops() -> impl Strategy<Value = Vec<ModelOp>> {
    prop::collection::vec(
        prop_oneof![
            Just(ModelOp::CreateConv),
            (0usize..4usize, 0u32..50u32)
                .prop_map(|(conv_idx, val)| ModelOp::AppendEntry { conv_idx, val }),
            (0usize..4usize).prop_map(|conv_idx| ModelOp::CreateDoc { conv_idx }),
            (0usize..4usize, 0u32..50u32)
                .prop_map(|(conv_idx, val)| ModelOp::UpdateDoc { conv_idx, val }),
            (0usize..4usize).prop_map(|conv_idx| ModelOp::RetireDoc { conv_idx }),
            (0usize..4usize).prop_map(|conv_idx| ModelOp::ReadDoc { conv_idx }),
        ],
        1..20,
    )
}

async fn ref_model_append_entry(
    session: &Session,
    model: &mut RefModel,
    conv_idx: usize,
    val: u32,
) -> Result<(), String> {
    let Some(&cid) = model.convs.get(conv_idx % model.convs.len().max(1)) else {
        return Ok(());
    };
    let eid = session
        .commit(CommitOptions::default(), move |tx| {
            tx.write(move |w| {
                w.append_entry(
                    cid,
                    EntryDraft {
                        kind: "sys.user".to_owned(),
                        model: None,
                        data: Some(json!({ "v": val })),
                        head: None,
                        edits: Vec::new(),
                        by_task_id: None,
                    },
                )
            })
        })
        .await
        .map_err(|e| e.to_string())?;
    model.entries.insert(eid, json!({ "v": val }));
    let got = session.get_entry(eid).await.map_err(|e| e.to_string())?;
    let got_data = got.and_then(|e| e.data);
    if got_data != Some(json!({ "v": val })) {
        return Err(format!("entry mismatch for {eid:?}: {got_data:?}"));
    }
    Ok(())
}

async fn apply_ref_model_op(
    session: &Session,
    model: &mut RefModel,
    op: ModelOp,
) -> Result<(), String> {
    match op {
        ModelOp::CreateConv => {
            let cid = session
                .commit(CommitOptions::default(), move |tx| {
                    tx.write(|w| w.create_conversation(ConversationOwnership::Ownerless))
                })
                .await
                .map_err(|e| e.to_string())?;
            model.convs.push(cid);
        }
        ModelOp::AppendEntry { conv_idx, val } => {
            ref_model_append_entry(session, model, conv_idx, val).await?;
        }
        ModelOp::CreateDoc { conv_idx } => {
            let Some(&cid) = model.convs.get(conv_idx % model.convs.len().max(1)) else {
                return Ok(());
            };
            if model.docs.contains_key(&cid) {
                return Ok(());
            }
            let spec = latest_spec("app.ref");
            let did = session
                .commit(CommitOptions::default(), move |tx| {
                    tx.write(move |w| {
                        w.create_doc(
                            &spec,
                            DocumentScope::Conversation {
                                conversation_id: cid,
                                policy: ConversationDocPolicy::Latest {
                                    fork: LatestForkPolicy::Initial,
                                },
                            },
                            None,
                        )
                    })
                })
                .await
                .map_err(|e| e.to_string())?;
            model.docs.insert(cid, (did, BTreeMap::new()));
        }
        ModelOp::UpdateDoc { conv_idx, val } => {
            let Some(&cid) = model.convs.get(conv_idx % model.convs.len().max(1)) else {
                return Ok(());
            };
            let Some((did, fields)) = model.docs.get_mut(&cid) else {
                return Ok(());
            };
            let doc_id = *did;
            let spec = latest_spec("app.ref");
            session
                .commit(CommitOptions::default(), move |tx| {
                    tx.write(move |w| {
                        w.change_doc(doc_id, &spec, |c| {
                            if let Some(obj) = c.state_mut().as_object_mut() {
                                obj.insert("v".to_owned(), json!(val));
                            }
                            Ok(())
                        })
                    })
                })
                .await
                .map_err(|e| e.to_string())?;
            fields.insert("v".to_owned(), json!(val));
        }
        ModelOp::RetireDoc { conv_idx } => {
            let Some(&cid) = model.convs.get(conv_idx % model.convs.len().max(1)) else {
                return Ok(());
            };
            let Some((did, _)) = model.docs.remove(&cid) else {
                return Ok(());
            };
            session
                .commit(CommitOptions::default(), move |tx| {
                    tx.write(move |w| w.retire_doc(did))
                })
                .await
                .map_err(|e| e.to_string())?;
        }
        ModelOp::ReadDoc { conv_idx } => {
            verify_ref_model_doc(session, model, conv_idx).await?;
        }
    }
    Ok(())
}

async fn verify_ref_model_doc(
    session: &Session,
    model: &RefModel,
    conv_idx: usize,
) -> Result<(), String> {
    let Some(&cid) = model.convs.get(conv_idx % model.convs.len().max(1)) else {
        return Ok(());
    };
    let snap = session
        .snapshot_doc(&conv_addr("app.ref", cid))
        .await
        .map_err(|e| e.to_string())?;
    match model.docs.get(&cid) {
        None => {
            if snap.is_some() {
                return Err(format!("expected absent doc for {cid:?}"));
            }
        }
        Some((_, expected)) => {
            let Some(actual) = snap else {
                return Err(format!("expected live doc for {cid:?}"));
            };
            if actual.get("v") != expected.get("v") {
                return Err(format!(
                    "doc mismatch for {cid:?}: actual={actual:?} expected={expected:?}"
                ));
            }
        }
    }
    Ok(())
}

async fn run_ref_model_trace(ops: Vec<ModelOp>) -> Result<(), String> {
    let storage: Arc<dyn Storage> =
        Arc::new(SqliteStorage::open_in_memory().map_err(|e| e.to_string())?);
    let session = Session::open(storage, session_opts(Arc::new(SimClock::new(1_000))))
        .map_err(|e| e.to_string())?;
    let mut model = RefModel::default();
    for op in ops {
        apply_ref_model_op(&session, &mut model, op).await?;
    }
    session.close().await.map_err(|e| e.to_string())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(16))]

    #[test]
    fn differential_ref_model_matches_session_behavior(ops in arb_model_ops()) {
        bind_matrix_case("DURABLE-L3-REFMODEL-DIFFERENTIAL-PBT");
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("build tokio runtime");
        let res = rt.block_on(run_ref_model_trace(ops));
        prop_assert_eq!(res, Ok(()));
    }
}

async fn run_crash_workload(session: &Session) -> bool {
    let cid_res = session
        .commit(CommitOptions::default(), move |tx| {
            tx.write(|w| w.create_conversation(ConversationOwnership::Ownerless))
        })
        .await;
    let Ok(cid) = cid_res else {
        return true;
    };
    for i in 0..4u32 {
        if session
            .commit(CommitOptions::default(), move |tx| {
                tx.write(move |w| {
                    w.append_entry(
                        cid,
                        EntryDraft {
                            kind: "sys.user".to_owned(),
                            model: None,
                            data: Some(json!({ "i": i })),
                            head: None,
                            edits: Vec::new(),
                            by_task_id: None,
                        },
                    )
                })
            })
            .await
            .is_err()
        {
            return true;
        }
    }
    false
}

#[tokio::test]
async fn crash_countdown_exhaustion_recovers_deterministically_with_integrity() {
    bind_matrix_case("DURABLE-L1-CRASH-COUNTDOWN-REOPEN");
    let total_commits = {
        let probe = temp_db_path("crash-probe");
        cleanup_db(&probe);
        let raw = Arc::new(FaultInjectingStorage::open(&probe, None));
        let raw_copy = Arc::clone(&raw);
        let raw_dyn: Arc<dyn Storage> = raw_copy;
        let s = Session::open(raw_dyn, session_opts(Arc::new(SimClock::new(1_000))))
            .expect("open probe");
        let failed = run_crash_workload(&s).await;
        assert!(!failed, "unfaulted probe must complete");
        s.close().await.expect("close probe");
        let count = raw.commits_seen();
        cleanup_db(&probe);
        count
    };

    for fail_at in 0..total_commits {
        let path = temp_db_path(&format!("crash-{fail_at}"));
        cleanup_db(&path);
        let fault: Arc<dyn Storage> = Arc::new(FaultInjectingStorage::open(&path, Some(fail_at)));
        let s = Session::open(fault, session_opts(Arc::new(SimClock::new(1_000))))
            .expect("open fault session");

        let saw_error = run_crash_workload(&s).await;
        assert!(
            saw_error,
            "countdown {fail_at} must trigger injected failure"
        );
        assert!(s.is_failed(), "storage error must poison session");
        let _closed = s.close().await;

        let reopened_raw = SqliteStorage::open_file(&path).expect("reopen sqlite");
        reopened_raw
            .verify_integrity()
            .expect("integrity must hold after crash recovery");
        let reopened_dyn: Arc<dyn Storage> = Arc::new(reopened_raw);
        let reopened = Session::open(reopened_dyn, session_opts(Arc::new(SimClock::new(2_000))))
            .expect("reopen session");
        let new_cid = reopened
            .commit(CommitOptions::default(), move |tx| {
                tx.write(|w| w.create_conversation(ConversationOwnership::Ownerless))
            })
            .await
            .expect("reopened session accepts fresh commits");
        assert!(
            new_cid.get() >= 1,
            "reopened id allocation must remain valid"
        );
        reopened.close().await.expect("close reopened");
        cleanup_db(&path);
    }
}

#[tokio::test]
async fn unified_scheduler_enforces_mode_conflict_and_four_step_close_without_restarts() {
    bind_matrix_case("DURABLE-L4-UNIFIED-SCHEDULER-MODE-CLOSE");
    let storage = Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    let storage_copy = Arc::clone(&storage);
    let storage_dyn: Arc<dyn Storage> = storage_copy;
    let session = Session::open(storage_dyn, session_opts(Arc::new(SimClock::new(1_000))))
        .expect("open session");

    let barrier = Arc::new(Barrier::new(2));
    let registry = TaskRegistry::new();
    let _reg = registry
        .register(Arc::new(BarrierHandler {
            barrier: Arc::clone(&barrier),
        }))
        .expect("register barrier");
    let scheduler = TaskScheduler::new(session.clone(), registry, SchedulerOptions::default());

    let tid = session
        .commit(CommitOptions::default(), move |tx| {
            tx.write(|w| {
                let cid = w.create_conversation(ConversationOwnership::Ownerless)?;
                w.create_task(
                    "app.barrier_mode",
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
        })
        .await
        .expect("create task");

    scheduler.resume().expect("start concurrent mode");
    let step_err = scheduler.step_once().await;
    assert!(
        matches!(step_err, Err(SessionError::SchedulerModeConflict { .. })),
        "step_once must conflict while resume() is active, got {step_err:?}"
    );
    let _ = barrier.wait().await;
    let outcome = scheduler.wait_for_task(tid).await.expect("task completes");
    assert!(matches!(outcome, TaskOutcome::Completed { .. }));

    let tid2 = session
        .commit(CommitOptions::default(), move |tx| {
            tx.write(|w| {
                let cid = w.create_conversation(ConversationOwnership::Ownerless)?;
                w.create_task(
                    "app.barrier_mode",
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
        })
        .await
        .expect("create task 2");

    tokio::time::timeout(Duration::from_secs(3), scheduler.close())
        .await
        .expect("four-step close must not deadlock")
        .expect("close succeeds");

    let task2 = storage
        .get_task(tid2)
        .expect("get task 2 from storage")
        .expect("task 2 exists");
    assert_eq!(
        task2.restarts, 0,
        "graceful close must not increment restarts"
    );
}
