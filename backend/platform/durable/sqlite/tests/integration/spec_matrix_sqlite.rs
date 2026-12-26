#![expect(
    clippy::expect_used,
    clippy::too_many_lines,
    reason = "sqlite specification tests fail loudly and inline end-to-end fixture setup"
)]

use pcode_backend_core::SimClock;
use pcode_delta::{JsonObject, NonEmptyPath, Op, Segment};
use pcode_durable_core::{
    CommitOutcome, ConversationDocPolicy, ConversationId, ConversationOwnership,
    ConversationRecord, DocumentAddress, DocumentContent, DocumentCreate, DocumentId,
    DocumentPoint, DocumentScope, DocumentScopeKey, DocumentScopeKind, DocumentSpec, EntryDraft,
    EntryId, EntryRecord, JoinPolicy, LatestForkPolicy, ModelMessage, ROOT_CONVERSATION_ID,
    SmallVec, Storage, StorageRefusal, StorageWrite, SubmissionId, SubmissionRecord,
    SubmissionStatus, TaskCreateOptions, TaskEnvelopeState, TaskId, TaskOwnership, TaskRecord,
    TaskStatus,
};
use pcode_durable_engine::{
    CommitOptions, NextTaskState, SchedulerOptions, Session, SessionError, SessionOptions,
    TaskHandler, TaskOutcome, TaskRegistry, TaskRuntime, TaskScheduler, WakeReason,
};
use pcode_durable_sqlite::SqliteStorage;
use rusqlite::Connection;
use serde_json::json;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

fn bind_matrix_case(id: &str) {
    assert_ne!(id, "", "matrix case id must be non-empty");
}

static TEMP_SEQ: AtomicU64 = AtomicU64::new(0);

fn temp_db_path(label: &str) -> PathBuf {
    let n = TEMP_SEQ.fetch_add(1, Ordering::SeqCst);
    std::env::temp_dir().join(format!(
        "pcode-durable-matrix-{label}-{}-{n}.sqlite",
        std::process::id()
    ))
}

fn cleanup_db(path: &Path) {
    let _db = std::fs::remove_file(path);
    let _wal = std::fs::remove_file(path.with_extension("sqlite-wal"));
    let _shm = std::fs::remove_file(path.with_extension("sqlite-shm"));
}

fn explain_plan_details(conn: &Connection, sql: &str) -> Vec<String> {
    let mut stmt = conn.prepare(sql).expect("prepare EXPLAIN QUERY PLAN");
    let rows = stmt
        .query_map([], |row| row.get::<_, String>(3))
        .expect("run EXPLAIN QUERY PLAN");
    rows.map(|r| r.expect("read plan detail row")).collect()
}

fn id_task(raw: u64) -> TaskId {
    TaskId::new(raw).expect("non-zero task id")
}

fn id_entry(raw: u64) -> EntryId {
    EntryId::new(raw).expect("non-zero entry id")
}

fn id_sub(raw: u64) -> SubmissionId {
    SubmissionId::new(raw).expect("non-zero submission id")
}

fn id_doc(raw: u64) -> DocumentId {
    DocumentId::new(raw).expect("non-zero doc id")
}

fn mk_task(id: u64, status: TaskStatus) -> TaskRecord {
    let envelope = match status {
        TaskStatus::Pending => TaskEnvelopeState::Pending {
            checkpoint: json!({}),
            wake: None,
        },
        TaskStatus::Running => TaskEnvelopeState::Running {
            checkpoint: json!({}),
            wake: None,
        },
        TaskStatus::Waiting => TaskEnvelopeState::Waiting {
            checkpoint: json!({}),
            on: SmallVec::new(),
            policy: JoinPolicy::AllSettled,
        },
        TaskStatus::Sleeping => TaskEnvelopeState::Sleeping {
            checkpoint: json!({}),
            until: None,
            signals: Vec::new(),
        },
        TaskStatus::Completing => TaskEnvelopeState::Completing {
            outcome: TaskOutcome::Completed { result: json!({}) },
        },
        TaskStatus::Terminal => TaskEnvelopeState::Terminal {
            outcome: TaskOutcome::Completed { result: json!({}) },
        },
    };
    TaskRecord {
        id: id_task(id),
        conversation_id: ROOT_CONVERSATION_ID,
        kind: "app.plan".to_owned(),
        version: 1,
        input: json!({}),
        envelope,
        memos: Arc::new(BTreeMap::new()),
        abort_reason: None,
        abandon_on_restart: false,
        owner_task_id: None,
        background: false,
        abort_requested: false,
        restarts: 0,
        started_at: None,
        ended_at: None,
    }
}

#[test]
fn sqlite_stores_unquoted_lowercase_status_and_hits_partial_indexes() {
    bind_matrix_case("DURABLE-L1-SQLITE-PLAN-PARTIAL-INDEX");
    let db_path = temp_db_path("plan-partial-index");
    cleanup_db(&db_path);

    let storage = SqliteStorage::open_file(&db_path).expect("open file sqlite");
    let mut batches = vec![vec![StorageWrite::Conversation {
        value: ConversationRecord {
            id: ROOT_CONVERSATION_ID,
            parent: None,
            owner: None,
            root_conversation_id: None,
        },
    }]];

    for i in 1..=20u64 {
        let head = if i == 10 || i == 18 {
            Some(id_entry(i))
        } else {
            None
        };
        batches.push(vec![StorageWrite::Entry {
            value: EntryRecord {
                id: id_entry(i),
                conversation_id: ROOT_CONVERSATION_ID,
                kind: "sys.user".to_owned(),
                model: None,
                data: None,
                head,
                edits: Vec::new(),
                by_task_id: None,
            },
        }]);
    }

    for i in 1..=500u64 {
        batches.push(vec![StorageWrite::Task {
            value: mk_task(i, TaskStatus::Terminal),
        }]);
    }
    for i in 501..=503u64 {
        batches.push(vec![StorageWrite::Task {
            value: mk_task(i, TaskStatus::Pending),
        }]);
    }
    batches.push(vec![StorageWrite::Submission {
        value: SubmissionRecord {
            id: id_sub(600),
            conversation_id: ROOT_CONVERSATION_ID,
            request_id: Some("req-1".to_owned()),
            kind: "input".to_owned(),
            status: SubmissionStatus::Queued,
            data: json!({}),
        },
    }]);

    let mut receipts = Vec::new();
    let batch_slices: Vec<&[StorageWrite]> = batches.iter().map(Vec::as_slice).collect();
    let outcome = storage
        .commit(&batch_slices, &mut |idx, seq| receipts.push((idx, seq)))
        .expect("seed sqlite database");
    assert_eq!(
        outcome,
        CommitOutcome::Stored {
            stored: batches.len()
        },
        "all seed batches must commit"
    );
    drop(storage);

    let conn = Connection::open(&db_path).expect("open raw rusqlite connection");

    let term_status: String = conn
        .query_row("SELECT status FROM tasks WHERE id = 1", [], |row| {
            row.get(0)
        })
        .expect("query terminal task status");
    assert_eq!(
        term_status, "terminal",
        "tasks.status must store unquoted lowercase 'terminal'"
    );

    let pending_status: String = conn
        .query_row("SELECT status FROM tasks WHERE id = 501", [], |row| {
            row.get(0)
        })
        .expect("query pending task status");
    assert_eq!(
        pending_status, "pending",
        "tasks.status must store unquoted lowercase 'pending'"
    );

    let sub_status: String = conn
        .query_row("SELECT status FROM submissions WHERE id = 600", [], |row| {
            row.get(0)
        })
        .expect("query queued submission status");
    assert_eq!(
        sub_status, "queued",
        "submissions.status must store unquoted lowercase 'queued'"
    );

    let task_plan = explain_plan_details(
        &conn,
        "EXPLAIN QUERY PLAN SELECT id FROM tasks WHERE status != 'terminal'",
    );
    let task_plan_joined = task_plan.join(" | ");
    assert!(
        task_plan_joined.contains("idx_tasks_non_terminal"),
        "expected idx_tasks_non_terminal in tasks plan, got: {task_plan_joined}"
    );
    assert!(
        !task_plan
            .iter()
            .any(|d| d.contains("SCAN tasks") && !d.contains("USING")),
        "tasks non-terminal query must not full-scan tasks, got: {task_plan_joined}"
    );

    let head_plan = explain_plan_details(
        &conn,
        "EXPLAIN QUERY PLAN SELECT head FROM entries WHERE conversation_id = 1 AND head IS NOT NULL ORDER BY id DESC LIMIT 1",
    );
    let head_plan_joined = head_plan.join(" | ");
    assert!(
        head_plan_joined.contains("idx_entries_active_heads"),
        "expected idx_entries_active_heads in entries plan, got: {head_plan_joined}"
    );
    assert!(
        !head_plan_joined.contains("SCAN entries"),
        "entries active head query must not full-scan entries, got: {head_plan_joined}"
    );

    let ordered_task_plan = explain_plan_details(
        &conn,
        "EXPLAIN QUERY PLAN SELECT id, conversation_id, kind, version, input_json, status, state_data_json, sleep_until, join_policy, abandon_on_restart, owner_task_id, background, abort_requested, restarts, started_at, ended_at FROM tasks WHERE status != 'terminal' ORDER BY id ASC LIMIT 256",
    );
    let ordered_task_joined = ordered_task_plan.join(" | ");
    assert!(
        ordered_task_joined.contains("idx_tasks_non_terminal"),
        "ordered non-terminal task scan must use idx_tasks_non_terminal without ANALYZE, got: {ordered_task_joined}"
    );
    assert!(
        !ordered_task_joined.contains("USE TEMP B-TREE FOR ORDER BY"),
        "ordered non-terminal task scan must not require temp B-tree sort, got: {ordered_task_joined}"
    );

    let scope_docs_plan = explain_plan_details(
        &conn,
        "EXPLAIN QUERY PLAN SELECT id, kind, doc_key, scope_json, created_at, retired_at FROM documents WHERE scope_kind = 0 AND scope_id = 0 ORDER BY id ASC",
    );
    let scope_docs_joined = scope_docs_plan.join(" | ");
    assert!(
        scope_docs_joined.contains("idx_documents_scope_id"),
        "scope-only document query must use idx_documents_scope_id without ANALYZE, got: {scope_docs_joined}"
    );
    assert!(
        !scope_docs_joined.contains("SCAN documents"),
        "scope-only document query must not full-scan documents, got: {scope_docs_joined}"
    );
    assert!(
        !scope_docs_joined.contains("USE TEMP B-TREE FOR ORDER BY"),
        "scope-only document query must not require temp B-tree sort, got: {scope_docs_joined}"
    );

    drop(conn);
    cleanup_db(&db_path);
}

#[test]
fn sqlite_multi_batch_commit_persists_prefix_and_rolls_back_refused_batch() {
    bind_matrix_case("DURABLE-L1-PREFIX-REFUSAL-REPLAY");
    let db_path = temp_db_path("prefix-refusal");
    cleanup_db(&db_path);

    let storage = SqliteStorage::open_file(&db_path).expect("open file sqlite");
    let c1 = ConversationRecord {
        id: ROOT_CONVERSATION_ID,
        parent: None,
        owner: None,
        root_conversation_id: None,
    };
    let c2 = ConversationRecord {
        id: ConversationId::new(2).expect("valid conv id"),
        parent: None,
        owner: None,
        root_conversation_id: None,
    };
    let doc_create = DocumentCreate {
        id: id_doc(10),
        kind: "app.state".to_owned(),
        key: None,
        scope: DocumentScope::Conversation {
            conversation_id: ROOT_CONVERSATION_ID,
            policy: ConversationDocPolicy::Latest {
                fork: LatestForkPolicy::Initial,
            },
        },
    };

    let mut receipts = Vec::new();
    let batch0 = [
        StorageWrite::Conversation { value: c1.clone() },
        StorageWrite::DocumentCreate {
            record: doc_create,
            content: DocumentContent::Base {
                version: 1,
                value: JsonObject::new(),
            },
        },
    ];
    let batch1 = [
        StorageWrite::Conversation { value: c2 },
        StorageWrite::Conversation { value: c1.clone() },
    ];
    let outcome = storage
        .commit(&[batch0.as_slice(), batch1.as_slice()], &mut |idx, seq| {
            receipts.push((idx, seq));
        })
        .expect("commit returns Ok(Refused) for constraint violation");

    assert!(
        matches!(
            outcome,
            CommitOutcome::Refused {
                stored: 1,
                refused: StorageRefusal::DuplicateConversationId {
                    id: ROOT_CONVERSATION_ID
                }
            }
        ),
        "expected Refused at batch 1 with stored=1, got {outcome:?}"
    );
    assert_eq!(
        receipts.len(),
        1,
        "only batch 0 receipt may be emitted before refusal"
    );
    assert_eq!(
        storage.get_conversation(ROOT_CONVERSATION_ID),
        Ok(Some(c1)),
        "batch 0 conversation must be persisted"
    );
    assert_eq!(
        storage.get_conversation(ConversationId::new(2).expect("valid conv id")),
        Ok(None),
        "batch 1 must roll back completely including earlier writes inside batch 1"
    );
    assert!(
        storage
            .get_document(id_doc(10), DocumentPoint::Current)
            .expect("read doc")
            .is_some(),
        "batch 0 document must be persisted"
    );
    storage
        .verify_integrity()
        .expect("integrity check passes after refusal rollback");

    let mut bad_doc_receipts = Vec::new();
    let bad_op = Op::Set {
        path: NonEmptyPath::try_from_segments(vec![Segment::Key(
            pcode_delta::PathKey::try_new("x").expect("safe key"),
        )])
        .expect("non-empty path"),
        value: json!(1),
    };
    let bad_doc_batch = [StorageWrite::DocumentChange {
        id: id_doc(999),
        content: DocumentContent::Delta {
            version: 1,
            ops: vec![bad_op],
        },
        rev_idx: None,
        prune_prior_revisions: false,
    }];
    let doc_refusal = storage
        .commit(&[bad_doc_batch.as_slice()], &mut |idx, seq| {
            bad_doc_receipts.push((idx, seq));
        })
        .expect("missing doc returns Refused");
    assert!(
        matches!(
            doc_refusal,
            CommitOutcome::Refused {
                stored: 0,
                refused: StorageRefusal::DocumentNotFound { .. }
            }
        ),
        "expected DocumentNotFound refusal, got {doc_refusal:?}"
    );
    assert!(bad_doc_receipts.is_empty(), "no receipt on batch 0 refusal");

    drop(storage);
    cleanup_db(&db_path);
}

struct ResumeEchoHandler;

impl TaskHandler for ResumeEchoHandler {
    fn kind(&self) -> &'static str {
        "app.resume_echo"
    }

    fn version(&self) -> u32 {
        1
    }

    fn initial_checkpoint(
        &self,
        _input: &serde_json::Value,
    ) -> Result<serde_json::Value, SessionError> {
        Ok(json!({ "phase": "finish" }))
    }

    fn run_phase<'a>(
        &'a self,
        task: &'a TaskRecord,
        _checkpoint: &'a serde_json::Value,
        _wake: Option<&'a WakeReason>,
        runtime: &'a TaskRuntime,
    ) -> pcode_durable_core::BoxFuture<'a, Result<(), SessionError>> {
        let msg = task
            .input
            .get("msg")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("none")
            .to_owned();
        Box::pin(async move {
            runtime
                .commit(CommitOptions::default(), move |_tx, _cur| {
                    Ok(Some(NextTaskState::Terminal {
                        outcome: TaskOutcome::Completed {
                            result: json!({ "echo": msg }),
                        },
                    }))
                })
                .await
        })
    }

    fn run_abort<'a>(
        &'a self,
        _task: &'a TaskRecord,
        _checkpoint: &'a serde_json::Value,
        runtime: &'a TaskRuntime,
    ) -> pcode_durable_core::BoxFuture<'a, Result<(), SessionError>> {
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
async fn legacy_sqlite_corpus_reopens_passes_integrity_reads_state_and_resumes_tasks() {
    bind_matrix_case("DURABLE-L1-LEGACY-CORPUS-REOPEN");
    let db_path = temp_db_path("legacy-corpus");
    cleanup_db(&db_path);

    let spec = DocumentSpec {
        kind: "app.corpus".to_owned(),
        version: 1,
        scope_kind: DocumentScopeKind::Conversation(ConversationDocPolicy::Latest {
            fork: LatestForkPolicy::Initial,
        }),
        initial: JsonObject::new(),
        checkpoint_when: Arc::new(|_, _, info| info.deltas_since_base >= 8),
    };

    let (cid, eid, tid) = {
        let storage: Arc<dyn Storage> = Arc::new(SqliteStorage::open_file(&db_path).expect("open"));
        let session = Session::open(
            storage,
            SessionOptions {
                clock: Arc::new(SimClock::new(1_000)),
                read_only: false,
                document_retention_ms: 600_000,
                default_persist_within_ms: 500,
            },
        )
        .expect("open session");

        let spec_c = spec.clone();
        let (cid, eid, did, tid) = session
            .commit(CommitOptions::default(), move |tx| {
                tx.write(move |w| {
                    let cid = w.create_conversation(ConversationOwnership::Ownerless)?;
                    let eid = w.append_entry(
                        cid,
                        EntryDraft {
                            kind: "sys.user".to_owned(),
                            model: Some(vec![ModelMessage::user_text("legacy")]),
                            data: Some(json!({ "tag": "v1" })),
                            head: None,
                            edits: Vec::new(),
                            by_task_id: None,
                        },
                    )?;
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
                    w.change_doc(did, &spec_c, |c| {
                        if let Some(obj) = c.state_mut().as_object_mut() {
                            obj.insert("persisted".to_owned(), json!("yes"));
                        }
                        Ok(())
                    })?;
                    let tid = w.create_task(
                        "app.resume_echo",
                        1,
                        json!({ "msg": "after-reopen" }),
                        json!({ "phase": "finish" }),
                        &TaskCreateOptions {
                            ownership: TaskOwnership::Conversation,
                            conversation_id: cid,
                            background: false,
                            abandon_on_restart: false,
                        },
                    )?;
                    Ok((cid, eid, did, tid))
                })
            })
            .await
            .expect("seed corpus session");
        let _ = did;
        session.close().await.expect("close seed session");
        (cid, eid, tid)
    };

    let verifier = SqliteStorage::open_file(&db_path).expect("reopen sqlite for verify");
    verifier
        .verify_integrity()
        .expect("integrity check must pass on persisted corpus");

    let storage: Arc<dyn Storage> = Arc::new(verifier);
    let session = Session::open(
        storage,
        SessionOptions {
            clock: Arc::new(SimClock::new(2_000)),
            read_only: false,
            document_retention_ms: 600_000,
            default_persist_within_ms: 500,
        },
    )
    .expect("reopen corpus session");

    let entry = session
        .get_entry(eid)
        .await
        .expect("read entry")
        .expect("entry exists");
    assert_eq!(entry.data, Some(json!({ "tag": "v1" })), "entry preserved");

    let corpus_addr =
        DocumentAddress::try_new("app.corpus", DocumentScopeKey::Conversation(cid), None)
            .expect("valid corpus document address");
    let doc = session
        .snapshot_doc(&corpus_addr)
        .await
        .expect("snapshot doc")
        .expect("doc exists");
    assert_eq!(
        doc.get("persisted"),
        Some(&json!("yes")),
        "document value preserved across reopen"
    );

    let registry = TaskRegistry::new();
    let _reg = registry
        .register(Arc::new(ResumeEchoHandler))
        .expect("register handler");
    let scheduler = TaskScheduler::new(session.clone(), registry, SchedulerOptions::default());
    scheduler.reconcile_on_open().await.expect("reconcile");
    scheduler.run_until_idle().await.expect("run resumed task");
    let outcome = scheduler.wait_for_task(tid).await.expect("wait task");
    assert_eq!(
        outcome,
        TaskOutcome::Completed {
            result: json!({ "echo": "after-reopen" }),
        },
        "persisted pending task must resume and complete after reopen"
    );

    scheduler.close().await.expect("close scheduler");
    cleanup_db(&db_path);
}
