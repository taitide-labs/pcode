#![expect(
    clippy::expect_used,
    reason = "durable integration tests fail loudly on unexpected storage setup errors"
)]

use pcode_backend_core::SimClock;
use pcode_durable_engine::{
    CommitOptions, CommitOutcome, ConversationId, ConversationOwnership, ConversationQuery,
    ConversationRecord, Cursor, DocumentAddress, DocumentId, DocumentPoint, DocumentQuery, EntryId,
    EntryQuery, EntryRecord, Page, Seq, Session, SessionError, SessionOptions, Storage,
    StorageCounters, StorageError, StorageRefusal, StorageWrite, StoredDocument, SubmissionId,
    SubmissionQuery, SubmissionRecord, TaskId, TaskQuery, TaskRecord, WatchEnd,
};
use pcode_durable_sqlite::SqliteStorage;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

#[derive(Clone, Copy)]
enum ScriptedMode {
    Normal,
    RefuseAtSecondBatch,
    FatalAfterFirstReceipt,
    ShortStoredReceipt,
}

struct ScriptedCommitStorage {
    inner: SqliteStorage,
    mode: std::sync::Mutex<ScriptedMode>,
}

impl ScriptedCommitStorage {
    fn new(mode: ScriptedMode) -> Self {
        Self {
            inner: SqliteStorage::open_in_memory().expect("open in-memory sqlite"),
            mode: std::sync::Mutex::new(mode),
        }
    }

    fn run_commit(
        &self,
        batches: &[&[StorageWrite]],
        receive: &mut dyn FnMut(usize, Seq),
        validated: bool,
    ) -> Result<CommitOutcome, StorageError> {
        let mode = self.mode.lock().map_or(ScriptedMode::Normal, |g| *g);
        let forward = |target: &[&[StorageWrite]], recv: &mut dyn FnMut(usize, Seq)| {
            if validated {
                self.inner.commit_validated(target, recv)
            } else {
                self.inner.commit(target, recv)
            }
        };
        match mode {
            ScriptedMode::Normal => forward(batches, receive),
            ScriptedMode::RefuseAtSecondBatch => {
                let Some(&first) = batches.first() else {
                    return Ok(CommitOutcome::Stored { stored: 0 });
                };
                drop(forward(std::slice::from_ref(&first), receive)?);
                Ok(CommitOutcome::Refused {
                    stored: 1,
                    refused: StorageRefusal::EmptyBatch,
                })
            }
            ScriptedMode::FatalAfterFirstReceipt => {
                if let Some(&first) = batches.first() {
                    drop(forward(std::slice::from_ref(&first), receive)?);
                }
                Err(StorageError::Backend {
                    detail: "disk full after prefix receipt".to_owned(),
                })
            }
            ScriptedMode::ShortStoredReceipt => Ok(CommitOutcome::Stored {
                stored: batches.len(),
            }),
        }
    }
}

impl Storage for ScriptedCommitStorage {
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

fn opts(clock: Arc<SimClock>) -> SessionOptions {
    SessionOptions {
        clock,
        read_only: false,
        document_retention_ms: 600_000,
        default_persist_within_ms: 500,
    }
}

#[tokio::test]
async fn group_commit_refused_publishes_stored_prefix_and_poisons_session() {
    let storage = Arc::new(ScriptedCommitStorage::new(
        ScriptedMode::RefuseAtSecondBatch,
    ));
    let session =
        Session::open(storage, opts(Arc::new(SimClock::new(1_000)))).expect("open session");
    let mut observer = session.observe_commits().expect("observe commits");
    let closed_count = Arc::new(AtomicUsize::new(0));
    let closed_ref = Arc::clone(&closed_count);
    let _sub_id = session
        .subscribe_close(Arc::new(move || {
            closed_ref.fetch_add(1, Ordering::SeqCst);
        }))
        .expect("subscribe close");

    let first = session
        .commit(CommitOptions::default(), move |tx| {
            tx.write(|w| w.create_conversation(ConversationOwnership::Ownerless))
        })
        .await;
    assert!(first.is_ok(), "prefix batch before refusal must succeed");
    assert!(session.is_failed(), "refusal must poison the session");
    assert_eq!(closed_count.load(Ordering::SeqCst), 1);

    let pub1 = observer.next_commit().await.expect("prefix published");
    assert_eq!(pub1.seq.get(), 1);
    let end = observer.next_commit().await;
    assert!(matches!(end, Err(WatchEnd::Failed { .. })));

    let subsequent = session
        .commit(CommitOptions::default(), move |tx| {
            tx.write(|w| w.create_conversation(ConversationOwnership::Ownerless))
        })
        .await;
    assert_eq!(subsequent, Err(SessionError::SessionFailed));
}

#[tokio::test]
async fn storage_fatal_error_publishes_already_received_prefix_before_poisoning_session() {
    let storage = Arc::new(ScriptedCommitStorage::new(
        ScriptedMode::FatalAfterFirstReceipt,
    ));
    let session =
        Session::open(storage, opts(Arc::new(SimClock::new(1_000)))).expect("open session");
    let mut observer = session.observe_commits().expect("observe commits");

    let res = session
        .commit(CommitOptions::default(), move |tx| {
            tx.write(|w| w.create_conversation(ConversationOwnership::Ownerless))
        })
        .await;
    assert!(
        res.is_ok(),
        "batch whose receipt arrived before storage error must publish and resolve Ok"
    );
    assert!(session.is_failed());
    let published = observer.next_commit().await.expect("prefix published");
    assert_eq!(published.seq.get(), 1);
    assert!(matches!(
        observer.next_commit().await,
        Err(WatchEnd::Failed { .. })
    ));
}

#[tokio::test]
async fn storage_missing_stored_receipt_poisons_session() {
    let storage = Arc::new(ScriptedCommitStorage::new(ScriptedMode::ShortStoredReceipt));
    let session =
        Session::open(storage, opts(Arc::new(SimClock::new(1_000)))).expect("open session");
    let res = session
        .commit(CommitOptions::default(), move |tx| {
            tx.write(|w| w.create_conversation(ConversationOwnership::Ownerless))
        })
        .await;
    assert_eq!(res, Err(SessionError::SessionFailed));
    assert!(session.is_failed());
}

#[tokio::test]
async fn subscribe_close_fires_once_on_close_and_unsubscribe_prevents_firing() {
    let session = Session::open(
        Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite")),
        opts(Arc::new(SimClock::new(1_000))),
    )
    .expect("open session");
    let fired = Arc::new(AtomicUsize::new(0));
    let skipped = Arc::new(AtomicUsize::new(0));
    let f1 = Arc::clone(&fired);
    let s1 = Arc::clone(&skipped);
    let _keep = session
        .subscribe_close(Arc::new(move || {
            f1.fetch_add(1, Ordering::SeqCst);
        }))
        .expect("subscribe 1");
    let drop_id = session
        .subscribe_close(Arc::new(move || {
            s1.fetch_add(1, Ordering::SeqCst);
        }))
        .expect("subscribe 2");
    session.unsubscribe_close(drop_id);

    session.close().await.expect("close 1");
    session.close().await.expect("close 2 idempotent");
    assert_eq!(fired.load(Ordering::SeqCst), 1);
    assert_eq!(skipped.load(Ordering::SeqCst), 0);
}
