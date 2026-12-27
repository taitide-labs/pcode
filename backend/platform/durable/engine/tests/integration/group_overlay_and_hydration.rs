use crate::support::bind_matrix_case;
use pcode_backend_core::{Clock, SimClock};
use pcode_delta::{JsonObject, NonEmptyPath, Segment};
use pcode_durable_core::{
    ConversationDocPolicy, ConversationOwnership, DocumentAddress, DocumentScope, DocumentScopeKey,
    DocumentScopeKind, DocumentSpec, EntryDraft, EntryQuery, LatestForkPolicy, ScanOrder,
    SessionError, Storage, SubmissionId, SubmissionRecord, SubmissionStatus, TaskCreateOptions,
    TaskEnvelopeState, TaskOutcome, TaskOwnership, TaskStatus,
};
use pcode_durable_engine::{CommitOptions, Persistence, Session, SessionOptions};
use pcode_durable_sqlite::{SqliteOptions, SqliteStorage, SqliteSynchronous};
use serde_json::json;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::Barrier;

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
    let storage: Arc<dyn Storage> = Arc::new(SqliteStorage::open_in_memory().expect("open sqlite"));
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

    let barrier = Arc::new(Barrier::new(2));
    let s1 = session.clone();
    let b1 = Arc::clone(&barrier);
    let writer = tokio::spawn(async move {
        b1.wait().await;
        s1.commit(CommitOptions::default(), move |tx| {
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
        })
        .await
    });

    let s2 = session.clone();
    let b2 = Arc::clone(&barrier);
    let reader = tokio::spawn(async move {
        b2.wait().await;
        let mut saw_terminal = false;
        let mut saw_entry = false;
        for _ in 0..8 {
            let (status, entries) = s2
                .commit(CommitOptions::default(), move |tx| {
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
                })
                .await
                .expect("read in same or next group");
            if status == Some(TaskStatus::Terminal) {
                saw_terminal = true;
                assert!(
                    !entries.is_empty(),
                    "once terminal tombstone is visible, paired entry must also be visible via GroupOverlay"
                );
                saw_entry = true;
                break;
            }
        }
        (saw_terminal, saw_entry)
    });

    let _eid = writer.await.expect("join writer").expect("writer commits");
    let (saw_terminal, saw_entry) = reader.await.expect("join reader");
    assert!(saw_terminal, "reader must observe terminal task");
    assert!(
        saw_entry,
        "reader must observe entry alongside terminal task"
    );
    session.close().await.expect("close session");
}

async fn create_latest_live_doc(
    session: &Session,
    spec: DocumentSpec,
) -> Result<
    (
        pcode_durable_core::ConversationId,
        pcode_durable_core::DocumentId,
    ),
    SessionError,
> {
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
        .find_document_by_address(&addr, pcode_durable_core::DocumentPoint::Current)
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
