use pcode_backend_core::SimClock;
use pcode_delta::JsonObject;
use pcode_durable_core::{
    ConversationDocPolicy, ConversationOwnership, DocumentScope, DocumentScopeKind, DocumentSpec,
    EntryDraft, LatestForkPolicy, SessionError, Storage, SubmissionRecord, SubmissionStatus,
    TaskCreateOptions, TaskOwnership,
};
use pcode_durable_engine::{CommitOptions, Session, SessionOptions};
use pcode_durable_sqlite::SqliteStorage;
use serde_json::json;
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;

fn open_sqlite_session(path: &Path, now_ms: u64) -> Result<Session, SessionError> {
    let storage: Arc<dyn Storage> = Arc::new(SqliteStorage::open_file(path)?);
    Session::open(
        storage,
        SessionOptions {
            clock: Arc::new(SimClock::new(now_ms)),
            read_only: false,
            document_retention_ms: 600_000,
            default_persist_within_ms: 500,
        },
    )
}

fn cleanup_db(path: &Path) {
    let _db = std::fs::remove_file(path);
    let _wal = std::fs::remove_file(path.with_extension("sqlite-wal"));
    let _shm = std::fs::remove_file(path.with_extension("sqlite-shm"));
}

#[tokio::test]
async fn sqlite_session_allocates_globally_unique_monotonic_ids_across_reopens() {
    let db_path = std::env::temp_dir().join(format!(
        "pcode-durable-global-ids-{}.sqlite",
        std::process::id()
    ));
    cleanup_db(&db_path);

    let first_batch_ids = {
        let session = open_sqlite_session(&db_path, 1_000).expect("open sqlite session");
        let spec = DocumentSpec {
            kind: "app.meta".to_owned(),
            version: 1,
            scope_kind: DocumentScopeKind::Conversation(ConversationDocPolicy::Latest {
                fork: LatestForkPolicy::Initial,
            }),
            initial: JsonObject::new(),
            checkpoint_when: Arc::new(|_, _, info| info.deltas_since_base >= 16),
        };
        let (cid, eid, did, tid, sid) = session
            .commit(CommitOptions::default(), move |tx| {
                tx.write(move |w| {
                    let cid = w.create_conversation(ConversationOwnership::Ownerless)?;
                    let eid = w.append_entry(
                        cid,
                        EntryDraft {
                            kind: "sys.user".to_owned(),
                            model: None,
                            data: None,
                            head: None,
                            edits: Vec::new(),
                            by_task_id: None,
                        },
                    )?;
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
                    let tid = w.create_task(
                        "ext.demo",
                        1,
                        json!({}),
                        json!({ "phase": "init" }),
                        &TaskCreateOptions {
                            ownership: TaskOwnership::Conversation,
                            conversation_id: cid,
                            background: false,
                            abandon_on_restart: false,
                        },
                    )?;
                    let sid = w.alloc_submission_id()?;
                    w.upsert_submission(SubmissionRecord {
                        id: sid,
                        conversation_id: cid,
                        request_id: Some("r1".to_owned()),
                        kind: "input".to_owned(),
                        status: SubmissionStatus::Queued,
                        data: json!({}),
                    })?;
                    Ok((cid, eid, did, tid, sid))
                })
            })
            .await
            .expect("commit mixed records");

        session.close().await.expect("close session");
        vec![cid.get(), eid.get(), did.get(), tid.get(), sid.get()]
    };

    let unique: BTreeSet<u64> = first_batch_ids.iter().copied().collect();
    assert_eq!(unique.len(), first_batch_ids.len());
    assert!(first_batch_ids.windows(2).all(|w| w.first() < w.get(1)));

    let reopened = open_sqlite_session(&db_path, 2_000).expect("reopen sqlite session");
    let next_cid = reopened
        .commit(CommitOptions::default(), move |tx| {
            tx.write(|w| w.create_conversation(ConversationOwnership::Ownerless))
        })
        .await
        .expect("create conversation after reopen");
    assert!(next_cid.get() > *first_batch_ids.last().expect("non-empty"));
    reopened.close().await.expect("close reopened session");

    let verifier = SqliteStorage::open_file(&db_path).expect("reopen sqlite for integrity check");
    verifier
        .verify_integrity()
        .expect("sqlite integrity check must pass");
    drop(verifier);

    cleanup_db(&db_path);
}
