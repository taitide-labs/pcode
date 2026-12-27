use crate::support::bind_matrix_case;
use pcode_backend_core::{Clock, SimClock};
use pcode_delta::{JsonObject, NonEmptyPath, Segment};
use pcode_durable_core::{
    CommitOutcome, ConversationDocPolicy, ConversationId, ConversationOwner, ConversationOwnership,
    ConversationQuery, ConversationRecord, Cursor, DocumentAddress, DocumentId, DocumentPoint,
    DocumentQuery, DocumentScope, DocumentScopeKey, DocumentScopeKind, DocumentSpec, EntryDraft,
    EntryId, EntryQuery, EntryRecord, LatestForkPolicy, Page, ScanOrder, Seq, SessionError,
    Storage, StorageCounters, StorageError, StorageWrite, StoredDocument, SubmissionId,
    SubmissionQuery, SubmissionRecord, SubmissionStatus, TaskCreateOptions, TaskEnvelopeState,
    TaskId, TaskOutcome, TaskOwnership, TaskQuery, TaskRecord, TaskStatus,
};
use pcode_durable_engine::{CommitOptions, Persistence, Session, SessionOptions};
use pcode_durable_sqlite::{SqliteOptions, SqliteStorage, SqliteSynchronous};
use serde_json::json;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::Duration;
use tokio::sync::Barrier;

#[derive(Default)]
struct GateState {
    armed: bool,
    entered: bool,
    released: bool,
}

struct CommitGate {
    state: Mutex<GateState>,
    cvar: Condvar,
}

#[expect(
    clippy::expect_used,
    reason = "test commit gate fails loudly on poisoned mutex"
)]
impl CommitGate {
    fn new() -> Self {
        Self {
            state: Mutex::new(GateState::default()),
            cvar: Condvar::new(),
        }
    }

    fn arm(&self) {
        let mut guard = self.state.lock().expect("lock gate");
        guard.armed = true;
        guard.entered = false;
        guard.released = false;
    }

    fn maybe_pause(&self) {
        let mut guard = self.state.lock().expect("lock gate");
        if !guard.armed || guard.entered {
            return;
        }
        guard.entered = true;
        self.cvar.notify_all();
        while !guard.released {
            let (next, timeout) = self
                .cvar
                .wait_timeout(guard, Duration::from_secs(10))
                .expect("wait on commit gate release");
            assert!(
                !timeout.timed_out(),
                "timed out waiting for commit gate release"
            );
            guard = next;
        }
        guard.armed = false;
    }

    fn wait_entered(&self) {
        let mut guard = self.state.lock().expect("lock gate");
        while !guard.entered {
            let (next, timeout) = self
                .cvar
                .wait_timeout(guard, Duration::from_secs(10))
                .expect("wait on commit gate entry");
            assert!(
                !timeout.timed_out(),
                "timed out waiting for dummy commit to enter storage"
            );
            guard = next;
        }
    }

    fn release(&self) {
        let mut guard = self.state.lock().expect("lock gate");
        guard.released = true;
        self.cvar.notify_all();
    }
}

struct GatingStorage {
    inner: SqliteStorage,
    gate: Arc<CommitGate>,
    get_entry_calls: Arc<AtomicUsize>,
    get_conversation_calls: Arc<AtomicUsize>,
}

impl GatingStorage {
    fn new(inner: SqliteStorage) -> Self {
        Self {
            inner,
            gate: Arc::new(CommitGate::new()),
            get_entry_calls: Arc::new(AtomicUsize::new(0)),
            get_conversation_calls: Arc::new(AtomicUsize::new(0)),
        }
    }
}

impl Storage for GatingStorage {
    fn commit(
        &self,
        batches: &[&[StorageWrite]],
        receive: &mut dyn FnMut(usize, Seq),
    ) -> Result<CommitOutcome, StorageError> {
        self.gate.maybe_pause();
        self.inner.commit(batches, receive)
    }

    fn commit_validated(
        &self,
        batches: &[&[StorageWrite]],
        receive: &mut dyn FnMut(usize, Seq),
    ) -> Result<CommitOutcome, StorageError> {
        self.gate.maybe_pause();
        self.inner.commit_validated(batches, receive)
    }

    fn get_conversation(
        &self,
        id: ConversationId,
    ) -> Result<Option<ConversationRecord>, StorageError> {
        self.get_conversation_calls.fetch_add(1, Ordering::SeqCst);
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
        self.get_entry_calls.fetch_add(1, Ordering::SeqCst);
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

    fn latest_active_head(
        &self,
        conversation_id: ConversationId,
    ) -> Result<Option<EntryId>, StorageError> {
        self.inner.latest_active_head(conversation_id)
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

fn enqueue_commit<F: Future>(fut: &mut Pin<Box<F>>, label: &str) {
    let mut cx = Context::from_waker(Waker::noop());
    let poll = fut.as_mut().poll(&mut cx);
    assert!(
        matches!(poll, Poll::Pending),
        "{label} must remain pending after enqueueing into actor channel"
    );
}

static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

fn temp_db_path(label: &str) -> PathBuf {
    let seq = TMP_SEQ.fetch_add(1, Ordering::SeqCst);
    std::env::temp_dir().join(format!(
        "pcode-durable-engine-{label}-{}-{seq}.sqlite",
        std::process::id()
    ))
}

fn cleanup_db(path: &std::path::Path) {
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

fn doc_spec(kind: &str) -> DocumentSpec {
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

#[tokio::test]
async fn concurrent_idempotent_done_submissions_in_same_group_do_not_poison_session() {
    bind_matrix_case("DURABLE-L1-GROUP-OVERLAY-IDEMPOTENCY");
    let clock = Arc::new(SimClock::new(1_000));
    let storage: Arc<dyn Storage> = Arc::new(SqliteStorage::open_in_memory().expect("open sqlite"));
    let session = Session::open(storage, session_opts(clock)).expect("open session");

    let cid = session
        .commit(CommitOptions::default(), |tx| {
            tx.write(|w| Ok(w.create_root_conversation()?.id))
        })
        .await
        .expect("create root conversation");

    let barrier = Arc::new(Barrier::new(16));
    let mut handles = Vec::with_capacity(16);
    for _ in 0..16 {
        let s = session.clone();
        let b = Arc::clone(&barrier);
        handles.push(tokio::spawn(async move {
            b.wait().await;
            s.commit(CommitOptions::default(), move |tx| {
                if let Some(existing) = tx.submission_by_request_id(cid, "idempotent-req-42")? {
                    return Ok(tx.read_only((existing.id, true)));
                }
                tx.write(move |w| {
                    let sub_id = w.alloc_submission_id()?;
                    w.upsert_submission(SubmissionRecord {
                        id: sub_id,
                        conversation_id: cid,
                        request_id: Some("idempotent-req-42".to_owned()),
                        kind: "write".to_owned(),
                        status: SubmissionStatus::Done,
                        data: json!({ "ok": true }),
                    })?;
                    Ok((sub_id, false))
                })
            })
            .await
        }));
    }

    let mut winner_id: Option<SubmissionId> = None;
    let mut created_count = 0usize;
    let mut dedup_count = 0usize;
    for handle in handles {
        let (sub_id, dedup) = handle
            .await
            .expect("join task")
            .expect("idempotent write must not fail or poison session");
        if let Some(first) = winner_id {
            assert_eq!(
                sub_id, first,
                "all callers must agree on winning submission id"
            );
        } else {
            winner_id = Some(sub_id);
        }
        if dedup {
            dedup_count = dedup_count.saturating_add(1);
        } else {
            created_count = created_count.saturating_add(1);
        }
    }
    assert_eq!(created_count, 1, "exactly one writer must insert");
    assert_eq!(dedup_count, 15, "all concurrent retries must deduplicate");

    let follow_up = session
        .commit(CommitOptions::default(), move |tx| {
            tx.submission_by_request_id(cid, "idempotent-req-42")
                .map(|opt| tx.read_only(opt))
        })
        .await
        .expect("session must remain healthy after concurrent retries");
    assert_eq!(
        follow_up.map(|s| s.id),
        winner_id,
        "winning submission must be durably persisted"
    );
    session.close().await.expect("close session");
}

#[tokio::test]
async fn group_overlay_exposes_terminal_task_and_unflushed_entry_within_same_group() {
    let clock = Arc::new(SimClock::new(2_000));
    let gated = Arc::new(GatingStorage::new(
        SqliteStorage::open_in_memory().expect("open sqlite"),
    ));
    let gate = Arc::clone(&gated.gate);
    let storage: Arc<dyn Storage> = gated;
    let session = Session::open(storage, session_opts(clock)).expect("open session");

    let (cid, tid) = session
        .commit(CommitOptions::default(), |tx| {
            tx.write(|w| {
                let cid = w.create_root_conversation()?.id;
                let opts = TaskCreateOptions {
                    conversation_id: cid,
                    ownership: TaskOwnership::Conversation,
                    background: false,
                    abandon_on_restart: false,
                };
                let tid = w.create_task("test.job", 1, json!({}), json!({}), &opts)?;
                Ok((cid, tid))
            })
        })
        .await
        .expect("seed conversation and task");

    gate.arm();
    let mut dummy_fut = Box::pin(session.commit(CommitOptions::default(), |tx| {
        tx.write(|w| w.create_conversation(ConversationOwnership::Ownerless))
    }));
    enqueue_commit(&mut dummy_fut, "dummy gate commit");
    gate.wait_entered();

    let mut writer_fut = Box::pin(session.commit(CommitOptions::default(), move |tx| {
        let existing = tx.task(tid)?.expect("task exists");
        tx.write(move |w| {
            let mut done = existing;
            done.envelope = TaskEnvelopeState::Terminal {
                outcome: TaskOutcome::Completed {
                    result: json!({ "done": true }),
                },
            };
            w.upsert_task(done)?;
            w.append_entry(
                cid,
                EntryDraft {
                    kind: "sys.note".to_owned(),
                    model: None,
                    data: Some(json!({ "text": "in-group" })),
                    head: None,
                    edits: Vec::new(),
                    by_task_id: None,
                },
            )
        })
    }));
    enqueue_commit(&mut writer_fut, "writer commit");

    let mut reader_fut = Box::pin(session.commit(CommitOptions::default(), move |tx| {
        let st = tx.task(tid)?.map(|t| t.status());
        let page = tx.scan_entries(
            &EntryQuery {
                conversation_id: cid,
                order: ScanOrder::Ascending,
                min_entry_id: None,
                max_entry_id: None,
            },
            16,
            None,
        )?;
        Ok(tx.read_only((st, page.items)))
    }));
    enqueue_commit(&mut reader_fut, "reader commit");

    gate.release();
    let (dummy_res, writer_res, reader_res) = tokio::join!(dummy_fut, writer_fut, reader_fut);
    let _dummy = dummy_res.expect("dummy gate commit succeeds");
    let _eid = writer_res.expect("writer commits");
    let (status, entries) = reader_res.expect("reader executes in same group");
    assert_eq!(
        status,
        Some(TaskStatus::Terminal),
        "reader must observe terminal task in the exact same group commit"
    );
    assert!(
        !entries.is_empty(),
        "once terminal tombstone is visible, paired entry must also be visible via GroupOverlay"
    );
    session.close().await.expect("close session");
}

struct OverlayPages {
    storage_more: Page<EntryRecord>,
    merged_more: Page<EntryRecord>,
    exact_fit: Page<EntryRecord>,
    min_bound: Page<EntryRecord>,
    max_bound: Page<EntryRecord>,
    desc_cursor: Page<EntryRecord>,
    asc_cursor_only_overlay: Page<EntryRecord>,
    cid2_only: Page<EntryRecord>,
    storage_only_more: Page<EntryRecord>,
}

fn assert_overlay_pages(
    pages: &OverlayPages,
    persisted: (EntryId, EntryId, EntryId),
    overlay: (EntryId, EntryId, EntryId),
    other_entry_id: EntryId,
) {
    let (p1, p2, p3) = persisted;
    let (e4, e5, e6) = overlay;
    let ids_of = |items: &[EntryRecord]| items.iter().map(|e| e.id).collect::<Vec<_>>();
    assert_eq!(
        ids_of(&pages.storage_more.items),
        vec![p1, p2],
        "limit=2 from start must return first two persisted entries"
    );
    assert_eq!(
        pages.storage_more.next,
        Some(Cursor(p2.get())),
        "next cursor must point to last returned entry"
    );
    assert_eq!(
        ids_of(&pages.merged_more.items),
        vec![p3, e4],
        "merged page must truncate combined storage+overlay items to limit"
    );
    assert_eq!(
        pages.merged_more.next,
        Some(Cursor(e4.get())),
        "has_more must be true when merged overlay items exceed limit even if storage_has_more is false"
    );
    assert_eq!(
        ids_of(&pages.exact_fit.items),
        vec![p3, e4, e5, e6],
        "limit=4 must return exact merged items without truncation"
    );
    assert_eq!(
        pages.exact_fit.next, None,
        "exact fit with storage_has_more=false must yield next=None"
    );
    assert_eq!(
        ids_of(&pages.min_bound.items),
        vec![e5, e6],
        "min_entry_id must be inclusive and exclude smaller overlay entries"
    );
    assert_eq!(
        ids_of(&pages.max_bound.items),
        vec![p1, p2, p3, e4, e5],
        "max_entry_id must be inclusive and exclude larger overlay entries and other conversations"
    );
    assert_eq!(
        ids_of(&pages.desc_cursor.items),
        vec![e4, p3, p2, p1],
        "descending cursor must strictly exclude cursor and larger overlay entries"
    );
    assert_eq!(
        ids_of(&pages.asc_cursor_only_overlay.items),
        vec![e6],
        "ascending cursor must strictly exclude cursor and smaller overlay entries"
    );
    assert_eq!(
        ids_of(&pages.cid2_only.items),
        vec![other_entry_id],
        "conversation filter must isolate overlay entries to their conversation"
    );
    assert_eq!(
        ids_of(&pages.storage_only_more.items),
        vec![p1, p2],
        "storage_only_more must return first two entries"
    );
    assert_eq!(
        pages.storage_only_more.next,
        Some(Cursor(p2.get())),
        "has_more must remain true when storage_has_more is true even if merged items equal limit"
    );
}

fn query_overlay_pages(
    tx: &pcode_durable_engine::ReadTx<'_>,
    cid1: ConversationId,
    cid2: ConversationId,
    p2: EntryId,
    p3: EntryId,
    e5: EntryId,
) -> Result<OverlayPages, SessionError> {
    let base_query = EntryQuery {
        conversation_id: cid1,
        order: ScanOrder::Ascending,
        min_entry_id: None,
        max_entry_id: None,
    };
    Ok(OverlayPages {
        storage_more: tx.scan_entries(&base_query, 2, None)?,
        merged_more: tx.scan_entries(&base_query, 2, Some(Cursor(p2.get())))?,
        exact_fit: tx.scan_entries(&base_query, 4, Some(Cursor(p2.get())))?,
        min_bound: tx.scan_entries(
            &EntryQuery {
                min_entry_id: Some(e5),
                ..base_query.clone()
            },
            10,
            None,
        )?,
        max_bound: tx.scan_entries(
            &EntryQuery {
                max_entry_id: Some(e5),
                ..base_query.clone()
            },
            10,
            None,
        )?,
        desc_cursor: tx.scan_entries(
            &EntryQuery {
                order: ScanOrder::Descending,
                ..base_query.clone()
            },
            10,
            Some(Cursor(e5.get())),
        )?,
        asc_cursor_only_overlay: tx.scan_entries(&base_query, 10, Some(Cursor(e5.get())))?,
        cid2_only: tx.scan_entries(
            &EntryQuery {
                conversation_id: cid2,
                ..base_query.clone()
            },
            10,
            None,
        )?,
        storage_only_more: tx.scan_entries(
            &EntryQuery {
                max_entry_id: Some(p3),
                ..base_query
            },
            2,
            None,
        )?,
    })
}

fn append_test_entry(
    w: &mut pcode_durable_engine::WriteTx<'_>,
    cid: ConversationId,
    kind: &str,
    idx: u32,
) -> Result<EntryId, SessionError> {
    w.append_entry(
        cid,
        EntryDraft {
            kind: kind.to_owned(),
            model: None,
            data: Some(json!({ "idx": idx })),
            head: None,
            edits: Vec::new(),
            by_task_id: None,
        },
    )
}

#[tokio::test]
async fn group_overlay_filters_and_paginates_entries_and_clears_after_flush() {
    let clock = Arc::new(SimClock::new(3_000));
    let gated = Arc::new(GatingStorage::new(
        SqliteStorage::open_in_memory().expect("open sqlite"),
    ));
    let gate = Arc::clone(&gated.gate);
    let get_entry_calls = Arc::clone(&gated.get_entry_calls);
    let storage: Arc<dyn Storage> = gated;
    let session = Session::open(storage, session_opts(clock)).expect("open session");

    let (cid1, cid2, persisted) = session
        .commit(CommitOptions::default(), |tx| {
            tx.write(|w| {
                let cid1 = w.create_root_conversation()?.id;
                let cid2 = w.create_conversation(ConversationOwnership::Ownerless)?;
                let p1 = append_test_entry(w, cid1, "sys.persisted", 1)?;
                let p2 = append_test_entry(w, cid1, "sys.persisted", 2)?;
                let p3 = append_test_entry(w, cid1, "sys.persisted", 3)?;
                Ok((cid1, cid2, (p1, p2, p3)))
            })
        })
        .await
        .expect("seed conversations and persisted entries");

    gate.arm();
    let mut dummy_fut = Box::pin(session.commit(CommitOptions::default(), |tx| {
        tx.write(|w| w.create_conversation(ConversationOwnership::Ownerless))
    }));
    enqueue_commit(&mut dummy_fut, "dummy gate commit");
    gate.wait_entered();

    let overlay_ids_slot = Arc::new(Mutex::new(None::<(EntryId, EntryId, EntryId)>));
    let writer_slot = Arc::clone(&overlay_ids_slot);
    let mut writer_fut = Box::pin(session.commit(CommitOptions::default(), move |tx| {
        tx.write(move |w| {
            let e4 = append_test_entry(w, cid1, "sys.overlay", 4)?;
            let e5 = append_test_entry(w, cid1, "sys.overlay", 5)?;
            let e6 = append_test_entry(w, cid1, "sys.overlay", 6)?;
            let other_entry = append_test_entry(w, cid2, "sys.other", 7)?;
            *writer_slot.lock().expect("lock overlay id slot") = Some((e4, e5, e6));
            Ok(((e4, e5, e6), other_entry))
        })
    }));
    enqueue_commit(&mut writer_fut, "overlay writer commit");

    let (_p1, p2, p3) = persisted;
    let reader_slot = Arc::clone(&overlay_ids_slot);
    let mut reader_fut = Box::pin(session.commit(CommitOptions::default(), move |tx| {
        let (_e4, e5, _e6) = reader_slot
            .lock()
            .expect("lock overlay id slot")
            .expect("writer must run before reader in same group");
        let pages = query_overlay_pages(&tx, cid1, cid2, p2, p3, e5)?;
        Ok(tx.read_only(pages))
    }));
    enqueue_commit(&mut reader_fut, "overlay reader commit");

    gate.release();
    let (dummy_res, writer_res, reader_res) = tokio::join!(dummy_fut, writer_fut, reader_fut);
    let _dummy = dummy_res.expect("dummy commit succeeds");
    let (overlay, other_entry_id) = writer_res.expect("writer commits");
    let pages = reader_res.expect("reader executes in same group");
    assert_overlay_pages(&pages, persisted, overlay, other_entry_id);

    let e4 = overlay.0;
    let before_calls = get_entry_calls.load(Ordering::SeqCst);
    let reloaded = session
        .commit(CommitOptions::default(), move |tx| {
            tx.entry(e4).map(|opt| tx.read_only(opt))
        })
        .await
        .expect("read entry in subsequent group");
    assert!(reloaded.is_some(), "flushed entry must remain readable");
    assert_eq!(
        get_entry_calls.load(Ordering::SeqCst),
        before_calls + 1,
        "GroupOverlay must be cleared after flush so subsequent group reads hit storage"
    );

    session.close().await.expect("close session");
}

#[tokio::test]
async fn evict_idle_docs_retains_owner_chain_ancestor_conversations() {
    let clock = Arc::new(SimClock::new(4_000));
    let gated = Arc::new(GatingStorage::new(
        SqliteStorage::open_in_memory().expect("open sqlite"),
    ));
    let get_conversation_calls = Arc::clone(&gated.get_conversation_calls);
    let storage: Arc<dyn Storage> = gated;
    let session = Session::open(storage, session_opts(clock)).expect("open session");

    let (mid_cid, leaf_cid) = session
        .commit(CommitOptions::default(), |tx| {
            tx.write(|w| {
                let _root_cid = w.create_root_conversation()?.id;
                let mid_cid = w.create_conversation(ConversationOwnership::Ownerless)?;
                let mid_tid = w.create_task(
                    "mid.job",
                    1,
                    json!({}),
                    json!({}),
                    &TaskCreateOptions {
                        conversation_id: mid_cid,
                        ownership: TaskOwnership::Conversation,
                        background: false,
                        abandon_on_restart: false,
                    },
                )?;
                let leaf_cid =
                    w.create_conversation(ConversationOwnership::Task(ConversationOwner {
                        conversation_id: mid_cid,
                        task_id: mid_tid,
                    }))?;
                let _leaf_tid = w.create_task(
                    "leaf.job",
                    1,
                    json!({}),
                    json!({}),
                    &TaskCreateOptions {
                        conversation_id: leaf_cid,
                        ownership: TaskOwnership::Conversation,
                        background: false,
                        abandon_on_restart: false,
                    },
                )?;
                let mut done = w.candidate_task(mid_tid)?.expect("mid task exists");
                done.envelope = TaskEnvelopeState::Terminal {
                    outcome: TaskOutcome::Completed {
                        result: json!({ "ok": true }),
                    },
                };
                w.upsert_task(done)?;
                for _ in 0..260 {
                    let _idle = w.create_conversation(ConversationOwnership::Ownerless)?;
                }
                Ok((mid_cid, leaf_cid))
            })
        })
        .await
        .expect("seed conversations exceeding MAX_CACHED_IDLE_CONVS");

    let _evicted = session.evict_idle_docs().expect("evict idle conversations");

    let before_calls = get_conversation_calls.load(Ordering::SeqCst);
    let (mid, leaf) = session
        .commit(CommitOptions::default(), move |tx| {
            let m = tx.conversation(mid_cid)?;
            let l = tx.conversation(leaf_cid)?;
            Ok(tx.read_only((m, l)))
        })
        .await
        .expect("read retained ancestor and leaf conversations");
    let after_calls = get_conversation_calls.load(Ordering::SeqCst);
    assert!(mid.is_some(), "ancestor conversation must exist");
    assert!(leaf.is_some(), "leaf conversation must exist");
    assert_eq!(
        after_calls, before_calls,
        "collect_reachable_conversation_ids must retain both leaf and its owner ancestor in cache"
    );

    session.close().await.expect("close session");
}

async fn create_latest_live_doc(
    session: &Session,
    spec: DocumentSpec,
) -> Result<(ConversationId, DocumentId), SessionError> {
    session
        .commit(CommitOptions::default(), move |tx| {
            tx.write(move |w| {
                let cid = w.create_root_conversation()?.id;
                let scope = DocumentScope::Conversation {
                    conversation_id: cid,
                    policy: ConversationDocPolicy::Latest {
                        fork: LatestForkPolicy::Initial,
                    },
                };
                let did = w.create_doc(&spec, scope, None)?;
                Ok((cid, did))
            })
        })
        .await
}

#[tokio::test]
async fn read_tx_find_doc_id_avoids_flushing_deferred_docs_and_tracks_retire() {
    let clock = Arc::new(SimClock::new(10_000));
    let storage = Arc::new(SqliteStorage::open_in_memory().expect("open sqlite"));
    let session = Session::open(Arc::<SqliteStorage>::clone(&storage), session_opts(clock))
        .expect("open session");

    let spec = doc_spec("live.run");
    let (cid, did) = create_latest_live_doc(&session, spec.clone())
        .await
        .expect("create doc");

    let addr = DocumentAddress::try_new("live.run", DocumentScopeKey::Conversation(cid), None)
        .expect("address");
    let text_path = NonEmptyPath::single(Segment::key("text").expect("segment"));

    let s1 = spec.clone();
    session
        .commit(
            CommitOptions {
                persistence: Persistence::Deferred { within_ms: 500 },
            },
            move |tx| {
                tx.write(move |w| {
                    w.change_doc(did, &s1, |c| {
                        if let Some(obj) = c.state_mut().as_object_mut() {
                            obj.insert("text".to_owned(), json!("hello"));
                        }
                        Ok(())
                    })
                })
            },
        )
        .await
        .expect("first deferred write");

    let addr_q = addr.clone();
    let s2 = spec.clone();
    let found_id = session
        .commit(
            CommitOptions {
                persistence: Persistence::Deferred { within_ms: 500 },
            },
            move |tx| {
                let id = tx.find_doc_id(&addr_q)?;
                let Some(doc_id) = id else {
                    return Ok(tx.read_only(None));
                };
                tx.write(move |w| {
                    w.change_doc(doc_id, &s2, move |c| {
                        c.append_text(&text_path, " world").map_err(|err| {
                            SessionError::DocumentMismatch {
                                kind: err.to_string(),
                            }
                        })
                    })?;
                    Ok(Some(doc_id))
                })
            },
        )
        .await
        .expect("deferred update via find_doc_id");
    assert_eq!(
        found_id,
        Some(did),
        "find_doc_id must return deferred doc id"
    );

    let disk_before_flush = storage
        .find_document_by_address(&addr, DocumentPoint::Current)
        .expect("read disk")
        .expect("doc on disk");
    assert_eq!(
        disk_before_flush.value.get("text"),
        None,
        "find_doc_id + deferred append must stay deferred until flush"
    );

    session
        .commit(CommitOptions::default(), move |tx| {
            tx.write(move |w| w.retire_doc(did))
        })
        .await
        .expect("retire doc");

    let after_retire = session
        .commit(CommitOptions::default(), move |tx| {
            tx.find_doc_id(&addr).map(|id| tx.read_only(id))
        })
        .await
        .expect("find_doc_id after retire");
    assert_eq!(after_retire, None, "retired doc must yield None");
    session.close().await.expect("close session");
}

async fn seed_idle_conversations_db(
    db_path: &std::path::Path,
    clock: Arc<dyn Clock>,
) -> Result<(), SessionError> {
    let storage = Arc::new(SqliteStorage::open_file_with_options(
        db_path,
        SqliteOptions {
            synchronous: SqliteSynchronous::Normal,
            managed_checkpoint: true,
        },
    )?);
    let session = Session::open(storage, session_opts(clock))?;
    let spec = doc_spec("sys.agent");
    session
        .commit(CommitOptions::default(), move |tx| {
            tx.write(move |w| {
                let _root = w.create_root_conversation()?;
                for _ in 0..250 {
                    let cid = w.create_conversation(ConversationOwnership::Ownerless)?;
                    let _did = w.create_doc(
                        &spec,
                        DocumentScope::Conversation {
                            conversation_id: cid,
                            policy: ConversationDocPolicy::Latest {
                                fork: LatestForkPolicy::Initial,
                            },
                        },
                        None,
                    )?;
                }
                Ok(())
            })
        })
        .await?;
    session.close().await
}

#[tokio::test]
async fn cold_open_with_250_idle_historical_conversations_loads_zero_idle_docs() {
    let db_path = temp_db_path("cold-open-lazy");
    cleanup_db(&db_path);
    let clock: Arc<dyn Clock> = Arc::new(SimClock::new(1_000));
    seed_idle_conversations_db(&db_path, Arc::clone(&clock))
        .await
        .expect("seed 250 idle conversations with docs");

    let reopened_storage = Arc::new(
        SqliteStorage::open_file_with_options(
            &db_path,
            SqliteOptions {
                synchronous: SqliteSynchronous::Normal,
                managed_checkpoint: true,
            },
        )
        .expect("reopen file sqlite"),
    );
    let reopened = Session::open(reopened_storage, session_opts(clock)).expect("reopen session");
    assert_eq!(
        reopened.cached_doc_count(),
        0,
        "cold open with 250 idle historical conversations must not eagerly hydrate idle docs"
    );
    let all_convs = reopened
        .scan_all_conversations()
        .await
        .expect("scan all conversations");
    assert_eq!(
        all_convs.len(),
        251,
        "scan_all_conversations must still see all historical conversations via storage"
    );
    let cold_cid = all_convs
        .iter()
        .map(|c| c.id)
        .find(|id| *id != pcode_durable_core::ROOT_CONVERSATION_ID)
        .expect("find idle historical conversation");
    let cold_addr =
        DocumentAddress::try_new("sys.agent", DocumentScopeKey::Conversation(cold_cid), None)
            .expect("cold doc address");
    let cold_addr_w = cold_addr.clone();
    let cold_spec = doc_spec("sys.agent");
    let (found_in_write, read_in_write) = reopened
        .commit(CommitOptions::default(), move |tx| {
            tx.write(move |w| {
                let id = w.find_doc_id(&cold_addr_w)?;
                let val = w.read_candidate_doc(&cold_addr_w)?;
                if let Some(doc_id) = id {
                    w.change_doc(doc_id, &cold_spec, |c| {
                        if let Some(obj) = c.state_mut().as_object_mut() {
                            obj.insert("resumed".to_owned(), json!(true));
                        }
                        Ok(())
                    })?;
                }
                Ok((id, val))
            })
        })
        .await
        .expect("WriteTx find_doc_id and change_doc on cold doc must succeed");
    assert!(
        found_in_write.is_some(),
        "WriteTx::find_doc_id must locate lazily-unloaded cold doc in SQLite"
    );
    assert!(
        read_in_write.is_some(),
        "WriteTx::read_candidate_doc must load lazily-unloaded cold doc from SQLite"
    );
    let updated_cold = reopened
        .snapshot_doc(&cold_addr)
        .await
        .expect("snapshot updated cold doc")
        .expect("cold doc exists");
    assert_eq!(
        updated_cold.get("resumed"),
        Some(&json!(true)),
        "cold doc update via WriteTx::find_doc_id must persist"
    );
    reopened.close().await.expect("close reopened session");
    cleanup_db(&db_path);
}
