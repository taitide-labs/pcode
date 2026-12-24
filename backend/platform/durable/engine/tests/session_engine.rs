#![expect(
    clippy::expect_used,
    reason = "durable integration tests fail loudly on unexpected storage setup errors"
)]
#![expect(
    clippy::missing_assert_message,
    reason = "migrated conformance and DST assertions are self-describing by surrounding test steps"
)]

use pcode_backend_core::SimClock;
use pcode_delta::{JsonObject, NonEmptyPath, Segment};
use pcode_durable_engine::{
    CommitOptions, CommitOutcome, ConversationDocPolicy, ConversationId, ConversationOwnership,
    ConversationQuery, ConversationRecord, Cursor, DocumentAddress, DocumentId, DocumentPoint,
    DocumentQuery, DocumentScope, DocumentScopeKey, DocumentScopeKind, DocumentSpec, EntryDraft,
    EntryHead, EntryId, EntryQuery, EntryRecord, LatestForkPolicy, Page, Persistence,
    ROOT_CONVERSATION_ID, RewindableForkPolicy, Seq, Session, SessionError, SessionOptions,
    Storage, StorageCounters, StorageError, StorageRefusal, StorageWrite, StoredDocument,
    SubmissionId, SubmissionQuery, SubmissionRecord, TaskId, TaskQuery, TaskRecord, WatchEnd,
    WriteTx,
};
use pcode_durable_sqlite::SqliteStorage;
use proptest::prelude::*;
use serde_json::json;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

fn json_obj(val: &serde_json::Value) -> JsonObject {
    val.as_object().cloned().unwrap_or_default()
}

fn live_spec() -> DocumentSpec {
    DocumentSpec {
        kind: "sys.live".to_owned(),
        version: 1,
        scope_kind: DocumentScopeKind::Conversation(ConversationDocPolicy::Latest {
            fork: LatestForkPolicy::Initial,
        }),
        initial: json_obj(&json!({ "text": "" })),
        checkpoint_when: Arc::new(|_, _, info| info.deltas_since_base >= 8),
    }
}

fn agent_spec() -> DocumentSpec {
    DocumentSpec {
        kind: "sys.agent".to_owned(),
        version: 1,
        scope_kind: DocumentScopeKind::Conversation(ConversationDocPolicy::Rewindable {
            fork: RewindableForkPolicy::AsOf,
        }),
        initial: json_obj(&json!({ "model": "default" })),
        checkpoint_when: Arc::new(|_, _, _| false),
    }
}

fn make_options(clock: Arc<SimClock>, read_only: bool) -> SessionOptions {
    SessionOptions {
        clock,
        read_only,
        document_retention_ms: 600_000,
        default_persist_within_ms: 1_000,
    }
}

struct FaultyStorage {
    inner: SqliteStorage,
    fail_next_commit: AtomicBool,
    commit_calls: AtomicUsize,
    max_batch_seen: AtomicUsize,
    block_first_commit: Arc<Mutex<Option<std::sync::mpsc::Receiver<()>>>>,
    entered_first_commit: Arc<Mutex<Option<std::sync::mpsc::Sender<()>>>>,
}

impl FaultyStorage {
    fn new() -> Self {
        Self {
            inner: SqliteStorage::open_in_memory().expect("open in-memory sqlite"),
            fail_next_commit: AtomicBool::new(false),
            commit_calls: AtomicUsize::new(0),
            max_batch_seen: AtomicUsize::new(0),
            block_first_commit: Arc::new(Mutex::new(None)),
            entered_first_commit: Arc::new(Mutex::new(None)),
        }
    }
}

impl Storage for FaultyStorage {
    fn commit(
        &self,
        batches: &[Vec<StorageWrite>],
        receive: &mut dyn FnMut(usize, Seq),
    ) -> Result<CommitOutcome, StorageError> {
        let call_no = self.commit_calls.fetch_add(1, Ordering::SeqCst);
        self.max_batch_seen
            .fetch_max(batches.len(), Ordering::SeqCst);

        if call_no == 0 {
            if let Ok(mut tx_slot) = self.entered_first_commit.lock()
                && let Some(tx) = tx_slot.take()
            {
                let _sent = tx.send(());
            }
            if let Ok(mut rx_slot) = self.block_first_commit.lock()
                && let Some(rx) = rx_slot.take()
            {
                let _waited = rx.recv();
            }
        }

        if self.fail_next_commit.swap(false, Ordering::SeqCst) {
            return Err(StorageError::Backend {
                detail: "injected disk fault".to_owned(),
            });
        }
        self.inner.commit(batches, receive)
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

#[tokio::test]
async fn atomic_commit_rollback_and_read_only_enforcement() {
    let storage = Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    let clock = Arc::new(SimClock::new(1_000));
    let session_res = Session::open(
        Arc::<SqliteStorage>::clone(&storage),
        make_options(Arc::clone(&clock), false),
    );
    assert!(session_res.is_ok());
    if let Ok(session) = session_res {
        let created = session
            .commit(CommitOptions::default(), move |tx| {
                tx.write(|w| {
                    let cid = w.create_conversation(ConversationOwnership::Ownerless)?;
                    let eid = w.append_entry(
                        cid,
                        EntryDraft {
                            kind: "sys.user".to_owned(),
                            model: Some(vec![json!({"role":"user","content":"hello"})]),
                            data: None,
                            head: Some(EntryHead::SelfEntry),
                            edits: Vec::new(),
                            by_task_id: None,
                        },
                    )?;
                    Ok((cid, eid))
                })
            })
            .await;
        assert!(created.is_ok());

        let rolled_back = session
            .commit(CommitOptions::default(), move |tx| {
                tx.write(|w| {
                    let _cid = w.create_conversation(ConversationOwnership::Ownerless)?;
                    Err::<(), SessionError>(SessionError::Callback {
                        detail: "abort tx".to_owned(),
                    })
                })
            })
            .await;
        assert!(matches!(rolled_back, Err(SessionError::Callback { .. })));
        assert!(!session.is_failed());
        assert_eq!(session.close().await, Ok(()));
    }

    let ro = Session::open(storage, make_options(clock, true));
    assert!(ro.is_ok());
    if let Ok(ro_session) = ro {
        let denied = ro_session
            .commit(CommitOptions::default(), move |tx| {
                tx.write(|w| w.create_conversation(ConversationOwnership::Ownerless))
            })
            .await;
        assert_eq!(denied, Err(SessionError::ReadOnlySession));
    }
}

#[tokio::test]
async fn deferred_commit_is_visible_in_watch_before_storage_and_flushes_atomically() {
    let storage = Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    let clock = Arc::new(SimClock::new(10_000));
    let session_res = Session::open(
        Arc::<SqliteStorage>::clone(&storage),
        make_options(clock, false),
    );
    assert!(session_res.is_ok());
    if let Ok(session) = session_res {
        let live = live_spec();
        let spec_setup = live.clone();
        let setup = session
            .commit(CommitOptions::default(), move |tx| {
                tx.write(|w| {
                    let cid = w.create_conversation(ConversationOwnership::Ownerless)?;
                    let did = w.create_doc(
                        &spec_setup,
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
            .await;
        assert!(setup.is_ok());
        if let Ok((cid, did)) = setup {
            let addr = DocumentAddress {
                kind: "sys.live".to_owned(),
                scope: DocumentScopeKey::Conversation(cid),
                key: None,
            };
            let watch_res = session.watch_doc(&addr).await;
            let obs_res = session.observe_commits();
            assert!(matches!(watch_res, Ok(Some(_))));
            assert!(obs_res.is_ok());

            let text_path = Segment::key("text").map(NonEmptyPath::single);
            if let (Ok(Some(mut watch)), Ok(mut obs), Ok(tp)) = (watch_res, obs_res, text_path) {
                let spec_edit = live.clone();
                let deferred_res = session
                    .commit(
                        CommitOptions {
                            persistence: Persistence::Deferred { within_ms: 1_000 },
                        },
                        move |tx| {
                            tx.write(|w| {
                                w.change_doc(did, &spec_edit, |c| {
                                    c.append_text(&tp, "chunk1")?;
                                    Ok(())
                                })
                            })
                        },
                    )
                    .await;
                assert_eq!(deferred_res, Ok(()));

                let frame = watch.next_frame().await;
                assert!(matches!(
                    frame,
                    Ok(ref f) if f.value.get("text") == Some(&json!("chunk1")) && !f.retired
                ));
                assert!(matches!(
                    storage.get_document(did, DocumentPoint::Current),
                    Ok(Some(ref d)) if d.value.get("text") == Some(&json!(""))
                ));

                assert_eq!(session.flush_deferred().await, Ok(()));
                assert!(matches!(
                    storage.get_document(did, DocumentPoint::Current),
                    Ok(Some(ref d)) if d.value.get("text") == Some(&json!("chunk1"))
                ));
                assert!(obs.next_commit().await.is_ok());
            }
        }
        assert_eq!(session.close().await, Ok(()));
    }
}

#[tokio::test]
async fn group_commit_coalesces_batches_and_fatal_storage_error_closes_session() {
    let faulty = Arc::new(FaultyStorage::new());
    let (enter_tx, enter_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    if let Ok(mut slot) = faulty.entered_first_commit.lock() {
        *slot = Some(enter_tx);
    }
    if let Ok(mut slot) = faulty.block_first_commit.lock() {
        *slot = Some(release_rx);
    }

    let clock = Arc::new(SimClock::new(2_000));
    let session_res = Session::open(
        Arc::<FaultyStorage>::clone(&faulty),
        make_options(Arc::clone(&clock), false),
    );
    assert!(session_res.is_ok());
    if let Ok(session) = session_res {
        let s = Arc::new(session);
        let s1 = Arc::clone(&s);
        let h1 = tokio::spawn(async move {
            s1.commit(CommitOptions::default(), move |tx| {
                tx.write(|w| w.create_conversation(ConversationOwnership::Ownerless))
            })
            .await
        });

        let entered = tokio::task::spawn_blocking(move || enter_rx.recv()).await;
        assert!(entered.is_ok());

        let s2 = Arc::clone(&s);
        let h2 = tokio::spawn(async move {
            s2.commit(CommitOptions::default(), move |tx| {
                tx.write(|w| w.create_conversation(ConversationOwnership::Ownerless))
            })
            .await
        });
        let s3 = Arc::clone(&s);
        let h3 = tokio::spawn(async move {
            s3.commit(CommitOptions::default(), move |tx| {
                tx.write(|w| w.create_conversation(ConversationOwnership::Ownerless))
            })
            .await
        });

        tokio::task::yield_now().await;
        let _released = release_tx.send(());

        assert!(matches!(h1.await, Ok(Ok(_))));
        assert!(matches!(h2.await, Ok(Ok(_))));
        assert!(matches!(h3.await, Ok(Ok(_))));
        assert!(faulty.max_batch_seen.load(Ordering::SeqCst) >= 2);

        faulty.fail_next_commit.store(true, Ordering::SeqCst);
        let failed = s
            .commit(CommitOptions::default(), move |tx| {
                tx.write(|w| w.create_conversation(ConversationOwnership::Ownerless))
            })
            .await;
        assert!(matches!(failed, Err(SessionError::Storage(_))));
        assert!(s.is_failed());

        let after_fail = s
            .commit(CommitOptions::default(), move |tx| {
                tx.write(|w| w.create_conversation(ConversationOwnership::Ownerless))
            })
            .await;
        assert_eq!(after_fail, Err(SessionError::SessionFailed));
    }

    let reopened = Session::open(faulty, make_options(clock, false));
    assert!(reopened.is_ok());
    if let Ok(session2) = reopened {
        let next_cid = session2
            .commit(CommitOptions::default(), move |tx| {
                tx.write(|w| w.create_conversation(ConversationOwnership::Ownerless))
            })
            .await;
        assert!(matches!(next_cid, Ok(id) if id.get() >= 4));
    }
}

#[tokio::test]
async fn key_touch_gate_blocks_reader_until_unpublished_commit_is_published() {
    let faulty = Arc::new(FaultyStorage::new());
    let (enter_tx, enter_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    if let Ok(mut slot) = faulty.entered_first_commit.lock() {
        *slot = Some(enter_tx);
    }
    if let Ok(mut slot) = faulty.block_first_commit.lock() {
        *slot = Some(release_rx);
    }

    let clock = Arc::new(SimClock::new(3_000));
    let opened = Session::open(
        Arc::<FaultyStorage>::clone(&faulty),
        make_options(clock, false),
    );
    assert!(opened.is_ok());
    if let Ok(session) = opened {
        let s = Arc::new(session);
        let s_writer = Arc::clone(&s);
        let writer = tokio::spawn(async move {
            s_writer
                .commit(CommitOptions::default(), move |tx| {
                    tx.write(WriteTx::create_root_conversation)
                })
                .await
        });

        let entered = tokio::task::spawn_blocking(move || enter_rx.recv()).await;
        assert!(entered.is_ok());

        let saw_after_release = Arc::new(AtomicBool::new(false));
        let saw_clone = Arc::clone(&saw_after_release);
        let s_reader = Arc::clone(&s);
        let reader = tokio::spawn(async move {
            s_reader
                .commit(CommitOptions::default(), move |tx| {
                    let cid = ROOT_CONVERSATION_ID;
                    let found = tx.conversation(cid)?;
                    saw_clone.store(found.is_some(), Ordering::SeqCst);
                    Ok(tx.read_only(found.is_some()))
                })
                .await
        });

        tokio::task::yield_now().await;
        assert!(!saw_after_release.load(Ordering::SeqCst));
        let _released = release_tx.send(());

        assert!(matches!(writer.await, Ok(Ok(_))));
        assert!(matches!(reader.await, Ok(Ok(true))));
        assert!(saw_after_release.load(Ordering::SeqCst));
    }
}

async fn setup_parent_with_agent_doc(
    session: &Session,
    spec: &DocumentSpec,
) -> Result<(ConversationId, EntryId, DocumentId), SessionError> {
    let s = spec.clone();
    session
        .commit(CommitOptions::default(), move |tx| {
            tx.write(|w| {
                let cid = w.create_conversation(ConversationOwnership::Ownerless)?;
                let e1 = w.append_entry(
                    cid,
                    EntryDraft {
                        kind: "sys.user".to_owned(),
                        model: Some(vec![json!({"role":"user","content":"u1"})]),
                        data: None,
                        head: None,
                        edits: Vec::new(),
                        by_task_id: None,
                    },
                )?;
                let did = w.create_doc(
                    &s,
                    DocumentScope::Conversation {
                        conversation_id: cid,
                        policy: ConversationDocPolicy::Rewindable {
                            fork: RewindableForkPolicy::AsOf,
                        },
                    },
                    None,
                )?;
                Ok((cid, e1, did))
            })
        })
        .await
}

#[tokio::test]
async fn fork_copies_as_of_rewindable_doc_over_sqlite_and_watch_reports_retirement() {
    let sqlite = SqliteStorage::open_in_memory();
    assert!(sqlite.is_ok());
    if let Ok(storage) = sqlite {
        let opened = Session::open(
            Arc::new(storage),
            make_options(Arc::new(SimClock::new(5_000)), false),
        );
        assert!(opened.is_ok());
        if let Ok(session) = opened {
            let spec = agent_spec();
            let first = setup_parent_with_agent_doc(&session, &spec).await;
            assert!(first.is_ok());
            if let Ok((parent_id, e1, did)) = first {
                let s_upd = spec.clone();
                let updated = session
                    .commit(CommitOptions::default(), move |tx| {
                        tx.write(|w| {
                            w.change_doc(did, &s_upd, |c| {
                                if let Some(obj) = c.state_mut().as_object_mut() {
                                    obj.insert("model".to_owned(), json!("upgraded"));
                                }
                                Ok(())
                            })
                        })
                    })
                    .await;
                assert_eq!(updated, Ok(()));

                let forked = session
                    .commit(CommitOptions::default(), move |tx| {
                        tx.write(|w| {
                            w.fork_conversation(parent_id, e1, ConversationOwnership::Ownerless)
                        })
                    })
                    .await;
                assert!(forked.is_ok());
                if let Ok(child_id) = forked {
                    let child_snap = session
                        .snapshot_doc(&DocumentAddress {
                            kind: "sys.agent".to_owned(),
                            scope: DocumentScopeKey::Conversation(child_id),
                            key: None,
                        })
                        .await;
                    assert!(matches!(
                        child_snap,
                        Ok(Some(ref obj)) if obj.get("model") == Some(&json!("default"))
                    ));
                }

                let addr = DocumentAddress {
                    kind: "sys.agent".to_owned(),
                    scope: DocumentScopeKey::Conversation(parent_id),
                    key: None,
                };
                let w_res = session.watch_doc(&addr).await;
                assert!(matches!(w_res, Ok(Some(_))));
                if let Ok(Some(mut watch)) = w_res {
                    let retired = session
                        .commit(CommitOptions::default(), move |tx| {
                            tx.write(|w| w.retire_doc(did))
                        })
                        .await;
                    assert_eq!(retired, Ok(()));
                    assert!(matches!(
                        watch.next_frame().await,
                        Ok(ref f) if f.retired && f.ops.is_empty() && f.value.get("model") == Some(&json!("upgraded"))
                    ));
                    assert_eq!(session.close().await, Ok(()));
                    assert_eq!(watch.next_frame().await, Err(WatchEnd::Ended));
                }
            }
        }
    }
}

#[derive(Debug, Clone)]
enum OracleOp {
    AppendEntry(u8),
    SetLiveText(String),
    DeferredAppendLive(String),
    Flush,
    Reopen,
}

fn arb_oracle_op() -> impl Strategy<Value = OracleOp> {
    prop_oneof![
        (0u8..4).prop_map(OracleOp::AppendEntry),
        "[a-z]{1,6}".prop_map(OracleOp::SetLiveText),
        "[a-z]{1,4}".prop_map(OracleOp::DeferredAppendLive),
        Just(OracleOp::Flush),
        Just(OracleOp::Reopen),
    ]
}

struct OracleState {
    storage: Arc<SqliteStorage>,
    clock: Arc<SimClock>,
    spec: DocumentSpec,
    session: Session,
    cid: ConversationId,
    did: DocumentId,
    addr: DocumentAddress,
    entries: BTreeMap<u64, String>,
    mem_text: String,
    disk_text: String,
}

impl OracleState {
    async fn apply_step(&mut self, step: OracleOp) {
        match step {
            OracleOp::AppendEntry(tag) => self.step_append(tag).await,
            OracleOp::SetLiveText(text) => self.step_set_text(text).await,
            OracleOp::DeferredAppendLive(chunk) => self.step_deferred_append(chunk).await,
            OracleOp::Flush => {
                assert_eq!(self.session.flush_deferred().await, Ok(()));
                self.disk_text.clone_from(&self.mem_text);
            }
            OracleOp::Reopen => {
                assert_eq!(self.session.close().await, Ok(()));
                self.disk_text.clone_from(&self.mem_text);
                let reopened = Session::open(
                    Arc::<SqliteStorage>::clone(&self.storage),
                    make_options(Arc::clone(&self.clock), false),
                );
                assert!(reopened.is_ok());
                if let Ok(next) = reopened {
                    self.session = next;
                }
            }
        }
        assert!(matches!(
            self.session.snapshot_doc(&self.addr).await,
            Ok(Some(ref obj)) if obj.get("text") == Some(&json!(self.mem_text))
        ));
        assert!(matches!(
            self.storage.get_document(self.did, DocumentPoint::Current),
            Ok(Some(ref d)) if d.value.get("text") == Some(&json!(self.disk_text))
        ));
    }

    async fn step_append(&mut self, tag: u8) {
        let text = format!("msg-{tag}");
        let t = text.clone();
        let cid = self.cid;
        let eid = self
            .session
            .commit(CommitOptions::default(), move |tx| {
                tx.write(|w| {
                    w.append_entry(
                        cid,
                        EntryDraft {
                            kind: "sys.user".to_owned(),
                            model: Some(vec![json!({"role":"user","content":t})]),
                            data: None,
                            head: None,
                            edits: Vec::new(),
                            by_task_id: None,
                        },
                    )
                })
            })
            .await;
        assert!(eid.is_ok());
        if let Ok(id) = eid {
            self.entries.insert(id.get(), text);
        }
    }

    async fn step_set_text(&mut self, next_text: String) {
        let s = self.spec.clone();
        let t = next_text.clone();
        let did = self.did;
        let res = self
            .session
            .commit(CommitOptions::default(), move |tx| {
                tx.write(|w| {
                    w.change_doc(did, &s, |c| {
                        if let Some(obj) = c.state_mut().as_object_mut() {
                            obj.insert("text".to_owned(), json!(t));
                        }
                        Ok(())
                    })
                })
            })
            .await;
        assert_eq!(res, Ok(()));
        self.mem_text.clone_from(&next_text);
        self.disk_text = next_text;
    }

    async fn step_deferred_append(&mut self, chunk: String) {
        let s = self.spec.clone();
        let c_text = chunk.clone();
        let did = self.did;
        if let Ok(path) = Segment::key("text").map(NonEmptyPath::single) {
            let res = self
                .session
                .commit(
                    CommitOptions {
                        persistence: Persistence::Deferred { within_ms: 1_000 },
                    },
                    move |tx| {
                        tx.write(|w| {
                            w.change_doc(did, &s, |c| {
                                c.append_text(&path, &c_text)?;
                                Ok(())
                            })
                        })
                    },
                )
                .await;
            assert_eq!(res, Ok(()));
            self.mem_text.push_str(&chunk);
        }
    }
}

async fn run_oracle_sequence(ops: Vec<OracleOp>) {
    let db = SqliteStorage::open_in_memory();
    assert!(db.is_ok());
    let Ok(db) = db else { return };
    let storage = Arc::new(db);
    let clock = Arc::new(SimClock::new(1_000));
    let spec = live_spec();
    let opened = Session::open(
        Arc::<SqliteStorage>::clone(&storage),
        make_options(Arc::clone(&clock), false),
    );
    assert!(opened.is_ok());
    let Ok(session) = opened else { return };
    let s_init = spec.clone();
    let init = session
        .commit(CommitOptions::default(), move |tx| {
            tx.write(|w| {
                let cid = w.create_conversation(ConversationOwnership::Ownerless)?;
                let did = w.create_doc(
                    &s_init,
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
        .await;
    assert!(init.is_ok());
    let Ok((cid, did)) = init else { return };

    let mut oracle = OracleState {
        storage,
        clock,
        spec,
        session,
        cid,
        did,
        addr: DocumentAddress {
            kind: "sys.live".to_owned(),
            scope: DocumentScopeKey::Conversation(cid),
            key: None,
        },
        entries: BTreeMap::new(),
        mem_text: String::new(),
        disk_text: String::new(),
    };
    for step in ops {
        oracle.apply_step(step).await;
    }
}

#[tokio::test]
async fn regular_commit_touching_deferred_doc_with_identical_value_flushes_to_storage() {
    run_oracle_sequence(vec![
        OracleOp::DeferredAppendLive("c".to_owned()),
        OracleOp::SetLiveText("c".to_owned()),
    ])
    .await;
}

async fn open_sqlite_live_doc_fixture() -> Result<
    (
        Arc<SqliteStorage>,
        Session,
        ConversationId,
        DocumentId,
        DocumentAddress,
    ),
    SessionError,
> {
    let storage = Arc::new(SqliteStorage::open_in_memory()?);
    let clock = Arc::new(SimClock::new(1_000));
    let spec = live_spec();
    let session = Session::open(
        Arc::<SqliteStorage>::clone(&storage),
        make_options(clock, false),
    )?;
    let (cid, did) = session
        .commit(CommitOptions::default(), move |tx| {
            tx.write(|w| {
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
        .await?;
    let addr = DocumentAddress {
        kind: "sys.live".to_owned(),
        scope: DocumentScopeKey::Conversation(cid),
        key: None,
    };
    Ok((storage, session, cid, did, addr))
}

#[tokio::test]
async fn regular_commit_read_touching_deferred_doc_flushes_before_regular_writes() {
    let (storage, session, cid, did, addr) =
        open_sqlite_live_doc_fixture().await.expect("open fixture");
    let spec = live_spec();
    let path = Segment::key("text")
        .map(NonEmptyPath::single)
        .expect("valid text path");
    session
        .commit(
            CommitOptions {
                persistence: Persistence::Deferred { within_ms: 5_000 },
            },
            move |tx| {
                tx.write(|w| {
                    w.change_doc(did, &spec, |c| {
                        c.append_text(&path, "streamed")?;
                        Ok(())
                    })
                })
            },
        )
        .await
        .expect("deferred append");

    let disk_before = storage
        .get_document(did, DocumentPoint::Current)
        .expect("read disk")
        .expect("doc exists");
    assert_eq!(disk_before.value.get("text"), Some(&json!("")));

    let mut obs = session.observe_commits().expect("observe commits");
    let addr_for_tx = addr.clone();
    session
        .commit(CommitOptions::default(), move |tx| {
            let doc = tx.find_doc(&addr_for_tx)?;
            assert_eq!(
                doc.as_ref().and_then(|d| d.value.get("text")),
                Some(&json!("streamed"))
            );
            tx.write(|w| {
                w.append_entry(
                    cid,
                    EntryDraft {
                        kind: "sys.user".to_owned(),
                        model: Some(vec![json!({"role":"user","content":"after"})]),
                        data: None,
                        head: None,
                        edits: Vec::new(),
                        by_task_id: None,
                    },
                )
            })
        })
        .await
        .expect("regular commit after read touch");

    let disk_after = storage
        .get_document(did, DocumentPoint::Current)
        .expect("read disk after touch")
        .expect("doc exists");
    assert_eq!(disk_after.value.get("text"), Some(&json!("streamed")));

    let pub_item = obs.next_commit().await.expect("observed commit");
    assert!(
        matches!(
            pub_item.writes.first(),
            Some(StorageWrite::DocumentChange { id, .. }) if *id == did
        ),
        "deferred doc flush must precede regular writes in commit publication: {:?}",
        pub_item.writes
    );
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(24))]

    #[test]
    fn sqlite_session_matches_naive_reference_oracle_across_reopens(
        ops in prop::collection::vec(arb_oracle_op(), 1..16),
    ) {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build();
        prop_assert!(rt.is_ok());
        if let Ok(rt) = rt {
            rt.block_on(run_oracle_sequence(ops));
        }
    }
}

#[tokio::test]
async fn close_listener_can_reenter_session_without_deadlocking() {
    let clock = Arc::new(SimClock::new(1_000));
    let storage: Arc<dyn Storage> = Arc::new(SqliteStorage::open_in_memory().expect("open sqlite"));
    let session = Session::open(storage, make_options(clock, false)).expect("open session");

    let observed_failed = Arc::new(AtomicBool::new(true));
    let observed_cached = Arc::new(AtomicUsize::new(999));
    let session_in_cb = session.clone();
    let failed_ref = Arc::clone(&observed_failed);
    let cached_ref = Arc::clone(&observed_cached);

    let sub_id = session
        .subscribe_close(Arc::new(move || {
            failed_ref.store(session_in_cb.is_failed(), Ordering::SeqCst);
            cached_ref.store(session_in_cb.cached_doc_count(), Ordering::SeqCst);
            session_in_cb.unsubscribe_close(0);
        }))
        .expect("subscribe close");
    assert!(sub_id > 0);

    tokio::time::timeout(std::time::Duration::from_secs(2), session.close())
        .await
        .expect("close listener re-entering session must not deadlock")
        .expect("close succeeds");

    assert!(!observed_failed.load(Ordering::SeqCst));
    assert_eq!(observed_cached.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn retire_and_recreate_same_address_in_one_tx_reads_new_live_document() {
    let clock = Arc::new(SimClock::new(2_000));
    let storage: Arc<dyn Storage> = Arc::new(SqliteStorage::open_in_memory().expect("open sqlite"));
    let session = Session::open(storage, make_options(clock, false)).expect("open session");
    let spec = live_spec();

    let (cid, old_doc_id) = session
        .commit(CommitOptions::default(), move |tx| {
            tx.write(move |w| {
                let cid = w.create_conversation(ConversationOwnership::Ownerless)?;
                let doc_id = w.create_doc(
                    &spec,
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
        .expect("create initial doc");

    let spec2 = live_spec();
    let (found_id, candidate_val, new_doc_id) = session
        .commit(CommitOptions::default(), move |tx| {
            tx.write(move |w| {
                w.retire_doc(old_doc_id)?;
                let new_id = w.create_doc(
                    &spec2,
                    DocumentScope::Conversation {
                        conversation_id: cid,
                        policy: ConversationDocPolicy::Latest {
                            fork: LatestForkPolicy::Initial,
                        },
                    },
                    None,
                )?;
                w.change_doc(new_id, &spec2, |draft| {
                    let path = NonEmptyPath::single(Segment::key("text")?);
                    draft.append_text(&path, "fresh")?;
                    Ok(())
                })?;
                let addr = DocumentAddress {
                    kind: spec2.kind.clone(),
                    scope: DocumentScopeKey::Conversation(cid),
                    key: None,
                };
                let found = w.find_doc_id(&addr)?;
                let read = w.read_candidate_doc(&addr)?;
                Ok((found, read, new_id))
            })
        })
        .await
        .expect("retire and recreate in one tx");

    assert_eq!(found_id, Some(new_doc_id));
    assert_eq!(
        candidate_val
            .as_ref()
            .and_then(|o| o.get("text"))
            .and_then(serde_json::Value::as_str),
        Some("fresh")
    );
}

#[tokio::test]
async fn checkpoint_when_callback_can_reenter_session_without_deadlocking() {
    let clock = Arc::new(SimClock::new(3_000));
    let storage: Arc<dyn Storage> = Arc::new(SqliteStorage::open_in_memory().expect("open sqlite"));
    let session = Session::open(storage, make_options(clock, false)).expect("open session");

    let probed = Arc::new(AtomicUsize::new(0));
    let session_in_cb = session.clone();
    let probed_ref = Arc::clone(&probed);

    let spec = DocumentSpec {
        kind: "sys.reentrant".to_owned(),
        version: 1,
        scope_kind: DocumentScopeKind::Conversation(ConversationDocPolicy::Latest {
            fork: LatestForkPolicy::Initial,
        }),
        initial: json_obj(&json!({ "text": "" })),
        checkpoint_when: Arc::new(move |_, _, _| {
            let _failed = session_in_cb.is_failed();
            let _count = session_in_cb.cached_doc_count();
            probed_ref.fetch_add(1, Ordering::SeqCst);
            true
        }),
    };

    let spec_create = spec.clone();
    let (_cid, doc_id) = session
        .commit(CommitOptions::default(), move |tx| {
            tx.write(move |w| {
                let cid = w.create_conversation(ConversationOwnership::Ownerless)?;
                let doc_id = w.create_doc(
                    &spec_create,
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
        .expect("create doc");

    let spec_change = spec.clone();
    tokio::time::timeout(
        std::time::Duration::from_secs(2),
        session.commit(CommitOptions::default(), move |tx| {
            tx.write(move |w| {
                w.change_doc(doc_id, &spec_change, |draft| {
                    let path = NonEmptyPath::single(Segment::key("text")?);
                    draft.append_text(&path, "hello")?;
                    Ok(())
                })
            })
        }),
    )
    .await
    .expect("checkpoint_when re-entering session must not deadlock")
    .expect("commit succeeds");

    assert_eq!(probed.load(Ordering::SeqCst), 1);
}

async fn append_doc_text(
    session: &Session,
    did: DocumentId,
    spec: &DocumentSpec,
    persistence: Persistence,
    suffix: &str,
) {
    let spec_owned = spec.clone();
    let suffix_owned = suffix.to_owned();
    session
        .commit(CommitOptions { persistence }, move |tx| {
            tx.write(move |w| {
                w.change_doc(did, &spec_owned, |draft| {
                    let path = NonEmptyPath::single(Segment::key("text")?);
                    draft.append_text(&path, &suffix_owned)?;
                    Ok(())
                })
            })
        })
        .await
        .expect("append doc text");
}

#[tokio::test]
async fn read_and_observe_commits_flushes_deferred_without_replaying_baseline_deltas() {
    let clock = Arc::new(SimClock::new(5_000));
    let storage = Arc::new(SqliteStorage::open_in_memory().expect("open sqlite"));
    let session = Session::open(
        Arc::<SqliteStorage>::clone(&storage),
        make_options(Arc::clone(&clock), false),
    )
    .expect("open session");

    let spec = live_spec();
    let spec_create = spec.clone();
    let (cid, did) = session
        .commit(CommitOptions::default(), move |tx| {
            tx.write(move |w| {
                let cid = w.create_conversation(ConversationOwnership::Ownerless)?;
                let did = w.create_doc(
                    &spec_create,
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
        .expect("seed conversation and live doc");

    let addr = DocumentAddress {
        kind: "sys.live".to_owned(),
        scope: DocumentScopeKey::Conversation(cid),
        key: None,
    };

    append_doc_text(
        &session,
        did,
        &spec,
        Persistence::Deferred { within_ms: 5_000 },
        "hello",
    )
    .await;

    let s_spawn = session.clone();
    let addr_spawn = addr.clone();
    let (baseline_doc, mut obs) = tokio::spawn(async move {
        s_spawn
            .read_and_observe_commits(move |tx| tx.find_doc(&addr_spawn))
            .await
    })
    .await
    .expect("join observe")
    .expect("read_and_observe_commits succeeds");

    let doc = baseline_doc.expect("baseline doc exists");
    assert_eq!(doc.value.get("text"), Some(&json!("hello")));
    assert!(obs.try_next_commit().is_none());

    append_doc_text(&session, did, &spec, Persistence::Immediate, " world").await;

    let next_pub = tokio::time::timeout(std::time::Duration::from_secs(2), obs.next_commit())
        .await
        .expect("observer receives post-baseline commit")
        .expect("commit publication");
    assert!(
        next_pub
            .writes
            .iter()
            .any(|w| matches!(w, StorageWrite::DocumentChange { id, .. } if *id == did))
    );

    let ro = Session::open(storage, make_options(clock, true)).expect("open read-only session");
    let addr_ro = addr.clone();
    let (ro_doc, mut ro_obs) = ro
        .read_and_observe_commits(move |tx| tx.find_doc(&addr_ro))
        .await
        .expect("read_and_observe_commits works on read-only session");
    assert_eq!(
        ro_doc.expect("ro doc").value.get("text"),
        Some(&json!("hello world"))
    );
    assert!(ro_obs.try_next_commit().is_none());

    ro.close().await.expect("close ro");
    session.close().await.expect("close rw");
}

#[tokio::test]
async fn create_root_conversation_reserves_id_one_and_handles_concurrency_atomically() {
    let clock = Arc::new(SimClock::new(6_000));
    let storage = Arc::new(SqliteStorage::open_in_memory().expect("open sqlite"));
    let session = Session::open(storage, make_options(clock, false)).expect("open session");

    let first_non_root = session
        .commit(CommitOptions::default(), move |tx| {
            tx.write(|w| w.create_conversation(ConversationOwnership::Ownerless))
        })
        .await
        .expect("create non-root conversation first");
    assert!(first_non_root.get() > ROOT_CONVERSATION_ID.get());

    let mut handles = Vec::new();
    for _ in 0..8 {
        let s = session.clone();
        handles.push(tokio::spawn(async move {
            s.commit(CommitOptions::default(), move |tx| {
                if tx.conversation(ROOT_CONVERSATION_ID)?.is_some() {
                    return Ok(tx.read_only(ROOT_CONVERSATION_ID));
                }
                tx.write(|w| Ok(w.create_root_conversation()?.id))
            })
            .await
        }));
    }
    for handle in handles {
        let cid = handle
            .await
            .expect("join root task")
            .expect("atomic root succeeds");
        assert_eq!(cid, ROOT_CONVERSATION_ID);
    }

    let dup = session
        .commit(CommitOptions::default(), move |tx| {
            tx.write(WriteTx::create_root_conversation)
        })
        .await;
    assert_eq!(
        dup,
        Err(SessionError::Refused(
            StorageRefusal::DuplicateConversationId {
                id: ROOT_CONVERSATION_ID,
            }
        ))
    );
    assert!(!session.is_failed());

    let second_non_root = session
        .commit(CommitOptions::default(), move |tx| {
            tx.write(|w| w.create_conversation(ConversationOwnership::Ownerless))
        })
        .await
        .expect("create conversation after root");
    assert!(second_non_root.get() > first_non_root.get());

    let all_convs = session
        .scan_all_conversations()
        .await
        .expect("scan conversations");
    assert_eq!(all_convs.len(), 3);
    assert!(all_convs.iter().any(|c| c.id == ROOT_CONVERSATION_ID));

    session.close().await.expect("close session");
}

#[tokio::test]
async fn fork_with_prepare_fork_after_same_tx_doc_retire_does_not_copy_retired_doc() {
    let storage = Arc::new(SqliteStorage::open_in_memory().expect("open sqlite"));
    let clock = Arc::new(SimClock::new(1_000));
    let session = Session::open(
        Arc::<SqliteStorage>::clone(&storage),
        make_options(Arc::clone(&clock), false),
    )
    .expect("open session");

    let mut initial = JsonObject::new();
    initial.insert("text".to_owned(), json!("base"));
    let current_spec = DocumentSpec {
        kind: "app.current_notes".to_owned(),
        version: 1,
        scope_kind: DocumentScopeKind::Conversation(ConversationDocPolicy::Latest {
            fork: LatestForkPolicy::Current,
        }),
        initial,
        checkpoint_when: Arc::new(|_, _, info| info.deltas_since_base >= 8),
    };

    let spec_create = current_spec.clone();
    let (parent_id, entry_id, doc_id) = session
        .commit(CommitOptions::default(), move |tx| {
            tx.write(|w| {
                let cid = w.create_conversation(ConversationOwnership::Ownerless)?;
                let eid = w.append_entry(
                    cid,
                    EntryDraft {
                        kind: "sys.user".to_owned(),
                        model: None,
                        data: Some(json!({"turn": 1})),
                        head: None,
                        edits: Vec::new(),
                        by_task_id: None,
                    },
                )?;
                let did = w.create_doc(
                    &spec_create,
                    DocumentScope::Conversation {
                        conversation_id: cid,
                        policy: ConversationDocPolicy::Latest {
                            fork: LatestForkPolicy::Current,
                        },
                    },
                    None,
                )?;
                Ok((cid, eid, did))
            })
        })
        .await
        .expect("seed parent conversation and current-fork doc");

    let child_id = session
        .commit(CommitOptions::default(), move |tx| {
            tx.prepare_fork(parent_id, entry_id)?;
            tx.write(|w| {
                w.retire_doc(doc_id)?;
                w.fork_conversation(parent_id, entry_id, ConversationOwnership::Ownerless)
            })
        })
        .await
        .expect("retire parent doc and fork in same tx");

    let child_addr = DocumentAddress {
        kind: "app.current_notes".to_owned(),
        scope: DocumentScopeKey::Conversation(child_id),
        key: None,
    };
    assert_eq!(
        session
            .snapshot_doc(&child_addr)
            .await
            .expect("snapshot child doc"),
        None
    );
    assert_eq!(
        storage
            .find_document_by_address(&child_addr, DocumentPoint::Current)
            .expect("read child doc from storage"),
        None
    );

    session.close().await.expect("close session");
}

#[tokio::test]
async fn fork_as_of_after_reopen_without_prepare_fork_matches_storage_history() {
    let storage = Arc::new(SqliteStorage::open_in_memory().expect("open sqlite"));
    let clock = Arc::new(SimClock::new(1_000));
    let mut initial = JsonObject::new();
    initial.insert("step".to_owned(), json!("v1"));
    let rewind_spec = DocumentSpec {
        kind: "app.agent_hist".to_owned(),
        version: 1,
        scope_kind: DocumentScopeKind::Conversation(ConversationDocPolicy::Rewindable {
            fork: RewindableForkPolicy::AsOf,
        }),
        initial,
        checkpoint_when: Arc::new(|_, _, info| info.deltas_since_base >= 8),
    };

    let (parent_id, fork_entry_id) = {
        let session = Session::open(
            Arc::<SqliteStorage>::clone(&storage),
            make_options(Arc::clone(&clock), false),
        )
        .expect("open session 1");
        let s1 = rewind_spec.clone();
        let (cid, eid, did) = session
            .commit(CommitOptions::default(), move |tx| {
                tx.write(|w| {
                    let cid = w.create_conversation(ConversationOwnership::Ownerless)?;
                    let did = w.create_doc(
                        &s1,
                        DocumentScope::Conversation {
                            conversation_id: cid,
                            policy: ConversationDocPolicy::Rewindable {
                                fork: RewindableForkPolicy::AsOf,
                            },
                        },
                        None,
                    )?;
                    let eid = w.append_entry(
                        cid,
                        EntryDraft {
                            kind: "sys.user".to_owned(),
                            model: None,
                            data: Some(json!({"turn": 1})),
                            head: None,
                            edits: Vec::new(),
                            by_task_id: None,
                        },
                    )?;
                    Ok((cid, eid, did))
                })
            })
            .await
            .expect("create v1 and entry");

        let s2 = rewind_spec.clone();
        session
            .commit(CommitOptions::default(), move |tx| {
                tx.write(|w| {
                    w.change_doc(did, &s2, |c| {
                        if let Some(obj) = c.state_mut().as_object_mut() {
                            obj.insert("step".to_owned(), json!("v2"));
                        }
                        Ok(())
                    })
                })
            })
            .await
            .expect("advance parent doc to v2");
        session.close().await.expect("close session 1");
        (cid, eid)
    };

    let session2 = Session::open(
        Arc::<SqliteStorage>::clone(&storage),
        make_options(Arc::clone(&clock), false),
    )
    .expect("reopen session 2");

    let child_id = session2
        .commit(CommitOptions::default(), move |tx| {
            let _entry = tx.entry(fork_entry_id)?;
            tx.write(|w| {
                w.fork_conversation(parent_id, fork_entry_id, ConversationOwnership::Ownerless)
            })
        })
        .await
        .expect("fork without prepare_fork after reopen");

    let child_addr = DocumentAddress {
        kind: "app.agent_hist".to_owned(),
        scope: DocumentScopeKey::Conversation(child_id),
        key: None,
    };
    let child_mem = session2
        .snapshot_doc(&child_addr)
        .await
        .expect("snapshot child doc")
        .expect("child doc exists");
    let child_disk = storage
        .find_document_by_address(&child_addr, DocumentPoint::Current)
        .expect("read child doc from disk")
        .expect("child doc exists on disk");
    assert_eq!(child_mem.get("step"), Some(&json!("v1")));
    assert_eq!(child_disk.value.get("step"), Some(&json!("v1")));

    session2.close().await.expect("close session 2");
}

#[tokio::test]
async fn dropped_deferred_commit_future_still_spawns_timer_and_flushes() {
    let storage = Arc::new(SqliteStorage::open_in_memory().expect("open sqlite"));
    let clock = Arc::new(SimClock::new(1_000));
    let spec = live_spec();
    let session = Session::open(
        Arc::<SqliteStorage>::clone(&storage),
        make_options(Arc::clone(&clock), false),
    )
    .expect("open session");

    let spec_create = spec.clone();
    let (cid, did) = session
        .commit(CommitOptions::default(), move |tx| {
            tx.write(|w| {
                let cid = w.create_conversation(ConversationOwnership::Ownerless)?;
                let did = w.create_doc(
                    &spec_create,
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
        .expect("seed live doc");
    let live_addr = DocumentAddress {
        kind: "sys.live".to_owned(),
        scope: DocumentScopeKey::Conversation(cid),
        key: None,
    };

    let mut obs = session.observe_commits().expect("observe commits");
    let spec_def = spec.clone();
    let path = Segment::key("text")
        .map(NonEmptyPath::single)
        .expect("valid text path");
    let fut = session.commit(
        CommitOptions {
            persistence: Persistence::Deferred { within_ms: 500 },
        },
        move |tx| {
            tx.write(|w| {
                w.change_doc(did, &spec_def, |c| {
                    c.append_text(&path, "cancelled-caller")?;
                    Ok(())
                })
            })
        },
    );
    let mut boxed = Box::pin(fut);
    let waker = std::task::Waker::noop();
    let mut cx = std::task::Context::from_waker(waker);
    let _poll = boxed.as_mut().poll(&mut cx);
    drop(boxed);

    let deadline_wait = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
    loop {
        if let Some(snap) = session.snapshot_doc(&live_addr).await.expect("snapshot")
            && snap.get("text") == Some(&json!("cancelled-caller"))
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline_wait,
            "deferred overlay never became visible"
        );
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    clock.advance_ms(600);

    let published = tokio::time::timeout(std::time::Duration::from_secs(2), obs.next_commit())
        .await
        .expect("deferred timer must flush even if commit future was dropped")
        .expect("commit publication");
    assert!(
        published
            .writes
            .iter()
            .any(|w| matches!(w, StorageWrite::DocumentChange { id, .. } if *id == did))
    );
    let on_disk = storage
        .get_document(did, DocumentPoint::Current)
        .expect("read flushed doc")
        .expect("doc exists");
    assert_eq!(on_disk.value.get("text"), Some(&json!("cancelled-caller")));

    session.close().await.expect("close session");
}
