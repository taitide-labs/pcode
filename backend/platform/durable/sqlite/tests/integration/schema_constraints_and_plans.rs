#![expect(
    clippy::expect_used,
    clippy::too_many_lines,
    reason = "sqlite phase-1 matrix tests fail loudly and construct explicit raw-SQL fixtures"
)]

use pcode_delta::{JsonObject, NonEmptyPath, Op, Segment};
use pcode_durable_core::{
    CommitOutcome, ContextEdit, ConversationDocPolicy, ConversationId, ConversationOwner,
    ConversationParent, ConversationRecord, DocumentAddress, DocumentContent, DocumentCreate,
    DocumentId, DocumentPoint, DocumentQuery, DocumentScope, DocumentScopeKey, EntryId,
    EntryRecord, JoinPolicy, LatestForkPolicy, ModelMessage, ROOT_CONVERSATION_ID, Seq, SmallVec,
    Storage, StorageError, StorageRefusal, StorageWrite, SubmissionId, SubmissionRecord,
    SubmissionStatus, TaskEnvelopeState, TaskId, TaskOutcome, TaskRecord, TaskStatus,
};
use pcode_durable_sqlite::{SqliteOptions, SqliteStorage, SqliteSynchronous};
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
        "pcode-durable-p1-{label}-{}-{n}.sqlite",
        std::process::id()
    ))
}

fn cleanup_db(path: &Path) {
    let _db = std::fs::remove_file(path);
    let _wal = std::fs::remove_file(path.with_extension("sqlite-wal"));
    let _shm = std::fs::remove_file(path.with_extension("sqlite-shm"));
}

fn id_conv(raw: u64) -> ConversationId {
    ConversationId::new(raw).expect("non-zero conversation id")
}

fn id_entry(raw: u64) -> EntryId {
    EntryId::new(raw).expect("non-zero entry id")
}

fn id_doc(raw: u64) -> DocumentId {
    DocumentId::new(raw).expect("non-zero document id")
}

fn id_task(raw: u64) -> TaskId {
    TaskId::new(raw).expect("non-zero task id")
}

fn id_sub(raw: u64) -> SubmissionId {
    SubmissionId::new(raw).expect("non-zero submission id")
}

fn json_obj(val: &serde_json::Value) -> JsonObject {
    val.as_object()
        .cloned()
        .expect("fixture value must be JSON object")
}

fn commit_seq(storage: &dyn Storage, batch: &[StorageWrite]) -> Seq {
    let mut receipts = Vec::new();
    let outcome = storage
        .commit(&[batch], &mut |idx, seq| receipts.push((idx, seq)))
        .expect("commit batch succeeds");
    assert_eq!(
        outcome,
        CommitOutcome::Stored { stored: 1 },
        "expected single batch stored"
    );
    receipts
        .first()
        .map(|(_, seq)| *seq)
        .expect("batch receipt")
}

fn explain_plan_details(conn: &Connection, sql: &str) -> Vec<String> {
    let mut stmt = conn.prepare(sql).expect("prepare EXPLAIN QUERY PLAN");
    let rows = stmt
        .query_map([], |row| row.get::<_, String>(3))
        .expect("execute EXPLAIN QUERY PLAN");
    rows.map(|r| r.expect("read EXPLAIN QUERY PLAN detail"))
        .collect()
}

fn assert_indexed_zero_scan(conn: &Connection, label: &str, sql: &str, expected_index: &str) {
    let plan = explain_plan_details(conn, sql);
    let joined = plan.join(" | ");
    assert!(
        !plan.iter().any(|d| d.starts_with("SCAN ")),
        "{label}: query plan must not perform full-table SCAN, got: {joined}"
    );
    assert!(
        joined.contains("SEARCH ") && joined.contains(expected_index),
        "{label}: expected SEARCH using {expected_index}, got: {joined}"
    );
}

fn assert_partial_index_zero_table_scan(
    conn: &Connection,
    label: &str,
    sql: &str,
    expected_index: &str,
) {
    let plan = explain_plan_details(conn, sql);
    let joined = plan.join(" | ");
    assert!(
        !plan
            .iter()
            .any(|d| d.starts_with("SCAN ") && !d.contains("USING ")),
        "{label}: query plan must not perform full-table SCAN without index, got: {joined}"
    );
    assert!(
        joined.contains(expected_index),
        "{label}: expected partial index {expected_index}, got: {joined}"
    );
}

fn assert_no_temp_btree_sort(conn: &Connection, label: &str, sql: &str) {
    let plan = explain_plan_details(conn, sql);
    let joined = plan.join(" | ");
    assert!(
        !joined.contains("USE TEMP B-TREE FOR ORDER BY"),
        "{label}: query plan must not require temp B-tree sort, got: {joined}"
    );
}

fn mk_task(id: u64, conv_id: ConversationId, kind: &str, status: TaskStatus) -> TaskRecord {
    let envelope = match status {
        TaskStatus::Pending => TaskEnvelopeState::Pending {
            checkpoint: json!({ "step": 1 }),
            wake: None,
        },
        TaskStatus::Running => TaskEnvelopeState::Running {
            checkpoint: json!({ "step": 2 }),
            wake: None,
        },
        TaskStatus::Waiting => TaskEnvelopeState::Waiting {
            checkpoint: json!({ "step": 3 }),
            on: SmallVec::new(),
            policy: JoinPolicy::AllSettled,
        },
        TaskStatus::Sleeping => TaskEnvelopeState::Sleeping {
            checkpoint: json!({ "step": 4 }),
            until: Some(1_000 + id),
            signals: Vec::new(),
        },
        TaskStatus::Completing => TaskEnvelopeState::Completing {
            outcome: TaskOutcome::Completed {
                result: json!({ "ok": true }),
            },
        },
        TaskStatus::Terminal => TaskEnvelopeState::Terminal {
            outcome: TaskOutcome::Completed {
                result: json!({ "ok": true }),
            },
        },
    };
    TaskRecord {
        id: id_task(id),
        conversation_id: conv_id,
        kind: kind.to_owned(),
        version: 1,
        input: json!({ "k": id }),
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
fn schema_version_fail_closed_strict_check_and_sqlite_options() {
    bind_matrix_case("DURABLE-L1-SCHEMA-VERSION-FAIL-CLOSED");

    for bad_version in [2_i64, 0_i64] {
        let db_path = temp_db_path(&format!("schema-v{bad_version}"));
        cleanup_db(&db_path);
        let storage = SqliteStorage::open_file(&db_path).expect("initial open succeeds");
        drop(storage);

        let conn = Connection::open(&db_path).expect("open raw connection");
        let changed = conn
            .execute(
                "UPDATE meta SET value = ?1 WHERE key = 'schema_version'",
                [bad_version],
            )
            .expect("alter schema_version");
        assert_eq!(changed, 1, "schema_version row must exist");
        drop(conn);

        let err = SqliteStorage::open_file(&db_path);
        assert!(
            matches!(err, Err(StorageError::Corrupted { .. })),
            "opening schema_version={bad_version} must fail closed with Corrupted, got {err:?}"
        );
        cleanup_db(&db_path);
    }

    let missing_ver_path = temp_db_path("schema-missing-ver");
    cleanup_db(&missing_ver_path);
    drop(SqliteStorage::open_file(&missing_ver_path).expect("initial open succeeds"));
    let conn = Connection::open(&missing_ver_path).expect("open raw connection");
    let deleted = conn
        .execute("DELETE FROM meta WHERE key = 'schema_version'", [])
        .expect("delete schema_version");
    assert_eq!(deleted, 1, "schema_version row must be deleted");
    drop(conn);
    let missing_ver_err = SqliteStorage::open_file(&missing_ver_path);
    assert!(
        matches!(missing_ver_err, Err(StorageError::Corrupted { .. })),
        "missing schema_version must fail closed with Corrupted, got {missing_ver_err:?}"
    );
    cleanup_db(&missing_ver_path);

    let missing_meta_path = temp_db_path("schema-missing-meta");
    cleanup_db(&missing_meta_path);
    let conn = Connection::open(&missing_meta_path).expect("open raw connection");
    conn.execute_batch("CREATE TABLE legacy_table (id INTEGER PRIMARY KEY);")
        .expect("create legacy table without meta");
    drop(conn);
    let missing_meta_err = SqliteStorage::open_file(&missing_meta_path);
    assert!(
        matches!(missing_meta_err, Err(StorageError::Corrupted { .. })),
        "existing user table without meta must fail closed with Corrupted, got {missing_meta_err:?}"
    );
    cleanup_db(&missing_meta_path);

    let strict_path = temp_db_path("strict-and-check");
    cleanup_db(&strict_path);
    drop(SqliteStorage::open_file(&strict_path).expect("open strict db"));
    let conn = Connection::open(&strict_path).expect("open raw connection");

    let bad_meta_type = conn.execute(
        "UPDATE meta SET value = 'not-an-int' WHERE key = 'schema_version'",
        [],
    );
    assert!(
        bad_meta_type.is_err(),
        "STRICT meta table must reject TEXT in integer value column"
    );

    let bad_restarts = conn.execute(
        "INSERT INTO tasks (
            id, conversation_id, kind, version, input_json, status, state_data_json,
            sleep_until, join_policy, abandon_on_restart, owner_task_id, background,
            abort_requested, restarts, started_at, ended_at
         ) VALUES (1, 1, 'k', 1, '{}', 'pending', '{}', NULL, NULL, 0, NULL, 0, 0, 'bad', NULL, NULL)",
        [],
    );
    assert!(
        bad_restarts.is_err(),
        "STRICT tasks table must reject TEXT in restarts INTEGER column"
    );

    let bad_scope_kind_type = conn.execute(
        "INSERT INTO documents (
            id, kind, doc_key, scope_json, scope_kind, scope_id, created_at, retired_at
         ) VALUES (1, 'k', NULL, '{}', 'session', 0, 1, NULL)",
        [],
    );
    assert!(
        bad_scope_kind_type.is_err(),
        "STRICT documents table must reject TEXT in scope_kind INTEGER column"
    );

    for (scope_kind, scope_id) in [
        (0_i64, 1_i64),
        (1_i64, 0_i64),
        (2_i64, 0_i64),
        (3_i64, 1_i64),
    ] {
        let res = conn.execute(
            "INSERT INTO documents (
                id, kind, doc_key, scope_json, scope_kind, scope_id, created_at, retired_at
             ) VALUES (10, 'k', NULL, '{}', ?1, ?2, 1, NULL)",
            [scope_kind, scope_id],
        );
        assert!(
            res.is_err(),
            "CHECK constraint must reject invalid (scope_kind={scope_kind}, scope_id={scope_id})"
        );
    }
    drop(conn);
    cleanup_db(&strict_path);

    let managed_path = temp_db_path("managed-checkpoint");
    cleanup_db(&managed_path);
    let managed = SqliteStorage::open_file_with_options(
        &managed_path,
        SqliteOptions {
            synchronous: SqliteSynchronous::Full,
            managed_checkpoint: true,
        },
    )
    .expect("open with Full sync and managed_checkpoint=true");
    let _seq = commit_seq(
        &managed,
        &[StorageWrite::Conversation {
            value: ConversationRecord {
                id: ROOT_CONVERSATION_ID,
                parent: None,
                owner: None,
                root_conversation_id: None,
            },
        }],
    );
    let ckpt = managed
        .checkpoint_passive()
        .expect("managed checkpoint_passive succeeds");
    assert_eq!(ckpt.busy, 0, "checkpoint must not be busy");
    assert!(
        ckpt.log >= ckpt.checkpointed,
        "checkpoint log frames ({}) must be >= checkpointed ({})",
        ckpt.log,
        ckpt.checkpointed
    );
    assert_eq!(
        managed.last_checkpoint(),
        Some(ckpt),
        "last_checkpoint must record explicit checkpoint_passive result"
    );
    managed.verify_integrity().expect("integrity check passes");
    drop(managed);

    let unmanaged = SqliteStorage::open_file_with_options(
        &managed_path,
        SqliteOptions {
            synchronous: SqliteSynchronous::Normal,
            managed_checkpoint: false,
        },
    )
    .expect("reopen with managed_checkpoint=false");
    assert_eq!(
        unmanaged.last_checkpoint(),
        None,
        "unmanaged storage starts without automatic checkpoint record"
    );
    let manual_ckpt = unmanaged
        .checkpoint_passive()
        .expect("manual checkpoint_passive succeeds");
    assert_eq!(manual_ckpt.busy, 0, "manual checkpoint must not be busy");
    assert_eq!(
        unmanaged.last_checkpoint(),
        Some(manual_ckpt),
        "last_checkpoint updates after manual checkpoint_passive"
    );
    drop(unmanaged);
    cleanup_db(&managed_path);
}

#[test]
fn wal_checkpoint_passive_observes_long_reader_busy_and_converges_after_release() {
    let db_path = temp_db_path("wal-long-reader-busy");
    cleanup_db(&db_path);

    let storage = SqliteStorage::open_file_with_options(
        &db_path,
        SqliteOptions {
            synchronous: SqliteSynchronous::Full,
            managed_checkpoint: false,
        },
    )
    .expect("open file-backed sqlite");

    let _seq0 = commit_seq(
        &storage,
        &[StorageWrite::Conversation {
            value: ConversationRecord {
                id: ROOT_CONVERSATION_ID,
                parent: None,
                owner: None,
                root_conversation_id: None,
            },
        }],
    );
    let initial_ckpt = storage
        .checkpoint_passive()
        .expect("initial checkpoint_passive succeeds");
    assert_eq!(
        initial_ckpt.busy, 0,
        "initial checkpoint without active reader must not be busy"
    );

    let reader = Connection::open_with_flags(&db_path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
        .expect("open independent read-only connection");
    reader
        .execute_batch("BEGIN;")
        .expect("start read transaction");
    let initial_count: i64 = reader
        .query_row("SELECT COUNT(*) FROM conversations", [], |row| row.get(0))
        .expect("pin WAL read snapshot");
    assert_eq!(
        initial_count, 1,
        "reader should observe initial conversation"
    );

    for raw_id in 2_u64..=10_u64 {
        let _seq = commit_seq(
            &storage,
            &[StorageWrite::Conversation {
                value: ConversationRecord {
                    id: id_conv(raw_id),
                    parent: None,
                    owner: None,
                    root_conversation_id: None,
                },
            }],
        );
    }

    let blocked = storage
        .checkpoint_passive()
        .expect("checkpoint_passive under active reader returns partial/blocked status");
    assert!(
        blocked.log > 0 && blocked.checkpointed < blocked.log,
        "PASSIVE checkpoint must be blocked from checkpointing frames past active reader snapshot (got {blocked:?})"
    );
    assert_eq!(
        storage.last_checkpoint(),
        Some(blocked),
        "last_checkpoint must record blocked checkpoint observation"
    );

    reader
        .execute_batch("COMMIT;")
        .expect("release read transaction");
    drop(reader);

    let converged = storage
        .checkpoint_passive()
        .expect("checkpoint_passive after reader release succeeds");
    assert_eq!(
        converged.busy, 0,
        "checkpoint after reader release must not be busy, got {converged:?}"
    );
    assert_eq!(
        converged.checkpointed, converged.log,
        "checkpoint after reader release must checkpoint all WAL frames (log={}, checkpointed={})",
        converged.log, converged.checkpointed
    );
    assert_eq!(
        storage.last_checkpoint(),
        Some(converged),
        "last_checkpoint must update after WAL convergence"
    );

    storage
        .verify_integrity()
        .expect("PRAGMA integrity_check passes after WAL blocking and convergence");
    drop(storage);
    cleanup_db(&db_path);
}

#[test]
fn docs_dual_unique_at_seq_edits_null_and_submission_request_id_unique() {
    bind_matrix_case("DURABLE-L1-DOCS-DUAL-UNIQUE-AND-AT-SEQ");
    let db_path = temp_db_path("docs-dual-unique");
    cleanup_db(&db_path);

    let storage = SqliteStorage::open_file(&db_path).expect("open sqlite");
    let conv2 = id_conv(2);
    let seq_setup = commit_seq(
        &storage,
        &[
            StorageWrite::Conversation {
                value: ConversationRecord {
                    id: ROOT_CONVERSATION_ID,
                    parent: None,
                    owner: None,
                    root_conversation_id: None,
                },
            },
            StorageWrite::Conversation {
                value: ConversationRecord {
                    id: conv2,
                    parent: None,
                    owner: None,
                    root_conversation_id: None,
                },
            },
        ],
    );

    let conv_scope = DocumentScope::Conversation {
        conversation_id: ROOT_CONVERSATION_ID,
        policy: ConversationDocPolicy::Latest {
            fork: LatestForkPolicy::Initial,
        },
    };
    let seq_create_keyed = commit_seq(
        &storage,
        &[StorageWrite::DocumentCreate {
            record: DocumentCreate {
                id: id_doc(1),
                kind: "app.note".to_owned(),
                key: Some("k".to_owned()),
                scope: conv_scope.clone(),
            },
            content: DocumentContent::Base {
                version: 1,
                value: json_obj(&json!({ "v": "keyed-1" })),
            },
        }],
    );
    let seq_create_singleton = commit_seq(
        &storage,
        &[StorageWrite::DocumentCreate {
            record: DocumentCreate {
                id: id_doc(2),
                kind: "app.singleton".to_owned(),
                key: None,
                scope: conv_scope.clone(),
            },
            content: DocumentContent::Base {
                version: 1,
                value: json_obj(&json!({ "v": "single-1" })),
            },
        }],
    );

    let dup_keyed = storage
        .commit(
            &[&[StorageWrite::DocumentCreate {
                record: DocumentCreate {
                    id: id_doc(3),
                    kind: "app.note".to_owned(),
                    key: Some("k".to_owned()),
                    scope: conv_scope.clone(),
                },
                content: DocumentContent::Base {
                    version: 1,
                    value: json_obj(&json!({ "v": "dup-keyed" })),
                },
            }]],
            &mut |_, _| {},
        )
        .expect("dup keyed returns Refused");
    assert_eq!(
        dup_keyed,
        CommitOutcome::Refused {
            stored: 0,
            refused: StorageRefusal::DuplicateDocumentAddress {
                kind: "app.note".to_owned(),
            },
        },
        "active duplicate keyed document must be refused"
    );

    let dup_singleton = storage
        .commit(
            &[&[StorageWrite::DocumentCreate {
                record: DocumentCreate {
                    id: id_doc(4),
                    kind: "app.singleton".to_owned(),
                    key: None,
                    scope: conv_scope.clone(),
                },
                content: DocumentContent::Base {
                    version: 1,
                    value: json_obj(&json!({ "v": "dup-single" })),
                },
            }]],
            &mut |_, _| {},
        )
        .expect("dup singleton returns Refused");
    assert_eq!(
        dup_singleton,
        CommitOutcome::Refused {
            stored: 0,
            refused: StorageRefusal::DuplicateDocumentAddress {
                kind: "app.singleton".to_owned(),
            },
        },
        "active duplicate singleton document must be refused"
    );

    let _seq_other_key = commit_seq(
        &storage,
        &[StorageWrite::DocumentCreate {
            record: DocumentCreate {
                id: id_doc(5),
                kind: "app.note".to_owned(),
                key: Some("k2".to_owned()),
                scope: conv_scope.clone(),
            },
            content: DocumentContent::Base {
                version: 1,
                value: json_obj(&json!({ "v": "keyed-other" })),
            },
        }],
    );

    let v_path = NonEmptyPath::single(Segment::key("v").expect("valid segment"));
    let seq_change_keyed = commit_seq(
        &storage,
        &[StorageWrite::DocumentChange {
            id: id_doc(1),
            content: DocumentContent::Delta {
                version: 2,
                ops: vec![Op::Set {
                    path: v_path,
                    value: json!("keyed-1-updated"),
                }],
            },
            rev_idx: None,
            prune_prior_revisions: false,
        }],
    );

    let seq_retire = commit_seq(
        &storage,
        &[
            StorageWrite::DocumentRetire { id: id_doc(1) },
            StorageWrite::DocumentRetire { id: id_doc(2) },
        ],
    );

    let seq_recreate = commit_seq(
        &storage,
        &[
            StorageWrite::DocumentCreate {
                record: DocumentCreate {
                    id: id_doc(6),
                    kind: "app.note".to_owned(),
                    key: Some("k".to_owned()),
                    scope: conv_scope.clone(),
                },
                content: DocumentContent::Base {
                    version: 1,
                    value: json_obj(&json!({ "v": "keyed-2" })),
                },
            },
            StorageWrite::DocumentCreate {
                record: DocumentCreate {
                    id: id_doc(7),
                    kind: "app.singleton".to_owned(),
                    key: None,
                    scope: conv_scope,
                },
                content: DocumentContent::Base {
                    version: 1,
                    value: json_obj(&json!({ "v": "single-2" })),
                },
            },
        ],
    );

    let scope_key = DocumentScopeKey::Conversation(ROOT_CONVERSATION_ID);
    let keyed_addr =
        DocumentAddress::try_new("app.note", scope_key, Some("k".into())).expect("keyed address");
    let single_addr =
        DocumentAddress::try_new("app.singleton", scope_key, None).expect("singleton address");

    assert_eq!(
        storage
            .find_document_by_address(&keyed_addr, DocumentPoint::At(seq_setup))
            .expect("before create"),
        None,
        "keyed doc must not exist before create seq"
    );
    let keyed_at_create = storage
        .find_document_by_address(&keyed_addr, DocumentPoint::At(seq_create_keyed))
        .expect("at create")
        .expect("keyed doc exists at create");
    assert_eq!(keyed_at_create.record.id, id_doc(1), "doc id at create");
    assert_eq!(
        keyed_at_create.value,
        json_obj(&json!({ "v": "keyed-1" })),
        "keyed doc value at create"
    );

    let keyed_at_change = storage
        .find_document_by_address(&keyed_addr, DocumentPoint::At(seq_change_keyed))
        .expect("at change")
        .expect("keyed doc exists at change");
    assert_eq!(
        keyed_at_change.value,
        json_obj(&json!({ "v": "keyed-1-updated" })),
        "keyed doc value at change"
    );

    assert_eq!(
        storage
            .find_document_by_address(&keyed_addr, DocumentPoint::At(seq_retire))
            .expect("at retire"),
        None,
        "retired keyed doc must not appear at retire seq"
    );
    assert_eq!(
        storage
            .find_document_by_address(&single_addr, DocumentPoint::At(seq_retire))
            .expect("singleton at retire"),
        None,
        "retired singleton doc must not appear at retire seq"
    );

    let single_at_create = storage
        .find_document_by_address(&single_addr, DocumentPoint::At(seq_create_singleton))
        .expect("singleton at create")
        .expect("singleton exists at create");
    assert_eq!(
        single_at_create.record.id,
        id_doc(2),
        "singleton id at create"
    );

    let keyed_cur = storage
        .find_document_by_address(&keyed_addr, DocumentPoint::Current)
        .expect("keyed current")
        .expect("recreated keyed doc exists");
    assert_eq!(keyed_cur.record.id, id_doc(6), "current keyed doc id");
    assert_eq!(
        keyed_cur.value,
        json_obj(&json!({ "v": "keyed-2" })),
        "current keyed doc value"
    );

    let single_cur = storage
        .find_document_by_address(&single_addr, DocumentPoint::Current)
        .expect("singleton current")
        .expect("recreated singleton doc exists");
    assert_eq!(single_cur.record.id, id_doc(7), "current singleton doc id");

    let note_at_create = storage
        .query_documents(&DocumentQuery {
            scope: scope_key,
            at: DocumentPoint::At(seq_create_keyed),
            kind: Some("app.note".to_owned()),
        })
        .expect("query notes at create");
    assert_eq!(
        note_at_create
            .iter()
            .map(|d| d.record.id)
            .collect::<Vec<_>>(),
        vec![id_doc(1)],
        "query_documents At(seq_create_keyed) returns only doc 1"
    );

    let note_at_retire = storage
        .query_documents(&DocumentQuery {
            scope: scope_key,
            at: DocumentPoint::At(seq_retire),
            kind: Some("app.note".to_owned()),
        })
        .expect("query notes at retire");
    assert_eq!(
        note_at_retire
            .iter()
            .map(|d| d.record.id)
            .collect::<Vec<_>>(),
        vec![id_doc(5)],
        "query_documents At(seq_retire) excludes retired doc 1 and keeps active doc 5"
    );

    let note_at_recreate = storage
        .query_documents(&DocumentQuery {
            scope: scope_key,
            at: DocumentPoint::At(seq_recreate),
            kind: Some("app.note".to_owned()),
        })
        .expect("query notes at recreate");
    assert_eq!(
        note_at_recreate
            .iter()
            .map(|d| d.record.id)
            .collect::<Vec<_>>(),
        vec![id_doc(5), id_doc(6)],
        "query_documents At(seq_recreate) returns docs 5 and 6"
    );

    let note_current = storage
        .query_documents(&DocumentQuery {
            scope: scope_key,
            at: DocumentPoint::Current,
            kind: Some("app.note".to_owned()),
        })
        .expect("query notes current");
    assert_eq!(
        note_current.iter().map(|d| d.record.id).collect::<Vec<_>>(),
        vec![id_doc(5), id_doc(6)],
        "query_documents Current returns docs 5 and 6"
    );

    let entry_empty_edits = EntryRecord {
        id: id_entry(1),
        conversation_id: ROOT_CONVERSATION_ID,
        kind: "sys.user".to_owned(),
        model: Some(vec![ModelMessage::user_text("hello")]),
        data: None,
        head: None,
        edits: Vec::new(),
        by_task_id: None,
    };
    let entry_with_edits = EntryRecord {
        id: id_entry(2),
        conversation_id: ROOT_CONVERSATION_ID,
        kind: "sys.edit".to_owned(),
        model: None,
        data: None,
        head: None,
        edits: vec![
            ContextEdit::Omit {
                target: id_entry(1),
            },
            ContextEdit::Replace {
                target: id_entry(1),
                messages: vec![ModelMessage::user_text("replaced")],
            },
        ],
        by_task_id: None,
    };
    let _seq_entries = commit_seq(
        &storage,
        &[
            StorageWrite::Entry {
                value: entry_empty_edits.clone(),
            },
            StorageWrite::Entry {
                value: entry_with_edits.clone(),
            },
        ],
    );
    assert_eq!(
        storage
            .get_entry(id_entry(1))
            .expect("get empty edits entry"),
        Some(entry_empty_edits),
        "empty edits entry roundtrips cleanly"
    );
    assert_eq!(
        storage
            .get_entry(id_entry(2))
            .expect("get non-empty edits entry"),
        Some(entry_with_edits),
        "non-empty edits entry roundtrips cleanly"
    );

    let _seq_subs = commit_seq(
        &storage,
        &[
            StorageWrite::Submission {
                value: SubmissionRecord {
                    id: id_sub(1),
                    conversation_id: ROOT_CONVERSATION_ID,
                    request_id: Some("req-shared".to_owned()),
                    kind: "input".to_owned(),
                    status: SubmissionStatus::Queued,
                    data: json!({ "n": 1 }),
                },
            },
            StorageWrite::Submission {
                value: SubmissionRecord {
                    id: id_sub(2),
                    conversation_id: conv2,
                    request_id: Some("req-shared".to_owned()),
                    kind: "input".to_owned(),
                    status: SubmissionStatus::Queued,
                    data: json!({ "n": 2 }),
                },
            },
            StorageWrite::Submission {
                value: SubmissionRecord {
                    id: id_sub(3),
                    conversation_id: ROOT_CONVERSATION_ID,
                    request_id: None,
                    kind: "input".to_owned(),
                    status: SubmissionStatus::Queued,
                    data: json!({ "n": 3 }),
                },
            },
            StorageWrite::Submission {
                value: SubmissionRecord {
                    id: id_sub(4),
                    conversation_id: ROOT_CONVERSATION_ID,
                    request_id: None,
                    kind: "input".to_owned(),
                    status: SubmissionStatus::Queued,
                    data: json!({ "n": 4 }),
                },
            },
        ],
    );
    let dup_sub = storage
        .commit(
            &[&[StorageWrite::Submission {
                value: SubmissionRecord {
                    id: id_sub(5),
                    conversation_id: ROOT_CONVERSATION_ID,
                    request_id: Some("req-shared".to_owned()),
                    kind: "input".to_owned(),
                    status: SubmissionStatus::Queued,
                    data: json!({ "n": 5 }),
                },
            }]],
            &mut |_, _| {},
        )
        .expect("dup submission returns Refused");
    assert_eq!(
        dup_sub,
        CommitOutcome::Refused {
            stored: 0,
            refused: StorageRefusal::DuplicateRequestId {
                conversation_id: ROOT_CONVERSATION_ID,
                request_id: "req-shared".to_owned(),
            },
        },
        "duplicate non-null request_id in same conversation must be refused"
    );

    drop(storage);

    let conn = Connection::open(&db_path).expect("open raw connection");
    let edits_null: Option<String> = conn
        .query_row("SELECT edits_json FROM entries WHERE id = 1", [], |r| {
            r.get(0)
        })
        .expect("read edits_json for empty edits");
    assert_eq!(
        edits_null, None,
        "entries.edits_json must store SQL NULL when edits is empty"
    );
    let edits_present: Option<String> = conn
        .query_row("SELECT edits_json FROM entries WHERE id = 2", [], |r| {
            r.get(0)
        })
        .expect("read edits_json for non-empty edits");
    assert!(
        edits_present.is_some(),
        "entries.edits_json must store serialized JSON when edits is non-empty"
    );

    drop(conn);
    cleanup_db(&db_path);
}

#[test]
fn explain_query_plan_zero_scan_for_docs_sleep_owner_and_tasks() {
    bind_matrix_case("DURABLE-L1-EXPLAIN-QUERY-PLAN-ZERO-SCAN");
    let db_path = temp_db_path("explain-zero-scan");
    cleanup_db(&db_path);

    let storage = SqliteStorage::open_file(&db_path).expect("open sqlite");
    let mut seed = vec![StorageWrite::Conversation {
        value: ConversationRecord {
            id: ROOT_CONVERSATION_ID,
            parent: None,
            owner: None,
            root_conversation_id: None,
        },
    }];
    for i in 2..=30_u64 {
        seed.push(StorageWrite::Conversation {
            value: ConversationRecord {
                id: id_conv(i),
                parent: None,
                owner: if i % 2 == 0 {
                    Some(ConversationOwner {
                        conversation_id: ROOT_CONVERSATION_ID,
                        task_id: id_task(1),
                    })
                } else {
                    None
                },
                root_conversation_id: None,
            },
        });
    }
    for i in 1..=200_u64 {
        let (kind, status) = if i <= 150 {
            ("app.done", TaskStatus::Terminal)
        } else if i <= 180 {
            ("app.sleep", TaskStatus::Sleeping)
        } else {
            ("app.work", TaskStatus::Pending)
        };
        let mut task = mk_task(i, ROOT_CONVERSATION_ID, kind, status);
        if status == TaskStatus::Sleeping {
            task.envelope = TaskEnvelopeState::Sleeping {
                checkpoint: json!({}),
                until: Some(50_000 - i),
                signals: Vec::new(),
            };
        }
        seed.push(StorageWrite::Task { value: task });
    }
    for i in 1..=40_u64 {
        let scope = if i <= 10 {
            DocumentScope::Session
        } else {
            DocumentScope::Conversation {
                conversation_id: ROOT_CONVERSATION_ID,
                policy: ConversationDocPolicy::Latest {
                    fork: LatestForkPolicy::Initial,
                },
            }
        };
        let key = if i % 2 == 0 {
            Some(format!("k-{i}"))
        } else {
            None
        };
        seed.push(StorageWrite::DocumentCreate {
            record: DocumentCreate {
                id: id_doc(i),
                kind: format!("app.kind_{i}"),
                key,
                scope,
            },
            content: DocumentContent::Base {
                version: 1,
                value: json_obj(&json!({ "i": i })),
            },
        });
    }
    let _seq = commit_seq(&storage, &seed);

    let earliest = storage
        .earliest_sleeping_task_deadline()
        .expect("query earliest sleeping deadline");
    assert_eq!(
        earliest,
        Some(50_000 - 180),
        "earliest_sleeping_task_deadline must return minimum sleep_until among sleeping tasks"
    );
    drop(storage);

    let conn = Connection::open(&db_path).expect("open raw connection");

    assert_indexed_zero_scan(
        &conn,
        "find_document_by_address(keyed, Current)",
        "EXPLAIN QUERY PLAN SELECT id, kind, doc_key, scope_json, created_at, retired_at FROM documents WHERE kind = 'app.kind_2' AND scope_kind = 0 AND scope_id = 0 AND doc_key = 'k-2' AND doc_key IS NOT NULL AND retired_at IS NULL ORDER BY id ASC LIMIT 1",
        "idx_documents_active_keyed",
    );
    assert_indexed_zero_scan(
        &conn,
        "find_document_by_address(singleton, Current)",
        "EXPLAIN QUERY PLAN SELECT id, kind, doc_key, scope_json, created_at, retired_at FROM documents INDEXED BY idx_documents_active_singleton WHERE kind = 'app.kind_1' AND scope_kind = 0 AND scope_id = 0 AND doc_key IS NULL AND retired_at IS NULL ORDER BY id ASC LIMIT 1",
        "idx_documents_active_singleton",
    );
    assert_indexed_zero_scan(
        &conn,
        "find_document_by_address(keyed, At(seq))",
        "EXPLAIN QUERY PLAN SELECT id, kind, doc_key, scope_json, created_at, retired_at FROM documents WHERE kind = 'app.kind_2' AND scope_kind = 0 AND scope_id = 0 AND doc_key = 'k-2' AND created_at <= 10 AND (retired_at IS NULL OR 10 < retired_at) ORDER BY id ASC LIMIT 1",
        "idx_documents_addr_history",
    );
    assert_indexed_zero_scan(
        &conn,
        "find_document_by_address(singleton, At(seq))",
        "EXPLAIN QUERY PLAN SELECT id, kind, doc_key, scope_json, created_at, retired_at FROM documents WHERE kind = 'app.kind_1' AND scope_kind = 0 AND scope_id = 0 AND doc_key IS NULL AND created_at <= 10 AND (retired_at IS NULL OR 10 < retired_at) ORDER BY id ASC LIMIT 1",
        "idx_documents_addr_history",
    );

    assert_indexed_zero_scan(
        &conn,
        "query_documents(scoped, Current, kind)",
        "EXPLAIN QUERY PLAN SELECT id, kind, doc_key, scope_json, created_at, retired_at FROM documents WHERE scope_kind = 1 AND scope_id = 1 AND kind = 'app.kind_20' AND retired_at IS NULL ORDER BY id ASC",
        "idx_documents_scope_id",
    );
    assert_indexed_zero_scan(
        &conn,
        "query_documents(scoped, Current, all)",
        "EXPLAIN QUERY PLAN SELECT id, kind, doc_key, scope_json, created_at, retired_at FROM documents WHERE scope_kind = 1 AND scope_id = 1 AND retired_at IS NULL ORDER BY id ASC",
        "idx_documents_scope_id",
    );
    assert_indexed_zero_scan(
        &conn,
        "query_documents(scoped, At(seq), kind)",
        "EXPLAIN QUERY PLAN SELECT id, kind, doc_key, scope_json, created_at, retired_at FROM documents WHERE scope_kind = 1 AND scope_id = 1 AND kind = 'app.kind_20' AND created_at <= 10 AND (retired_at IS NULL OR 10 < retired_at) ORDER BY id ASC",
        "idx_documents_scope_id",
    );
    assert_indexed_zero_scan(
        &conn,
        "query_documents(scoped, At(seq), all)",
        "EXPLAIN QUERY PLAN SELECT id, kind, doc_key, scope_json, created_at, retired_at FROM documents WHERE scope_kind = 1 AND scope_id = 1 AND created_at <= 10 AND (retired_at IS NULL OR 10 < retired_at) ORDER BY id ASC",
        "idx_documents_scope_id",
    );

    let sleep_sql = "EXPLAIN QUERY PLAN SELECT sleep_until FROM tasks WHERE status = 'sleeping' AND sleep_until IS NOT NULL ORDER BY sleep_until ASC, id ASC LIMIT 1";
    assert_indexed_zero_scan(
        &conn,
        "earliest_sleeping_task_deadline",
        sleep_sql,
        "idx_tasks_sleep_until",
    );
    assert_no_temp_btree_sort(&conn, "earliest_sleeping_task_deadline", sleep_sql);

    let owner_sql = "EXPLAIN QUERY PLAN SELECT id, parent_conv_id, parent_at, owner_conv_id, owner_task_id FROM conversations WHERE owner_conv_id = 1 AND owner_conv_id IS NOT NULL ORDER BY id ASC LIMIT 51";
    assert_indexed_zero_scan(
        &conn,
        "scan_conversations(owner_conv_id)",
        owner_sql,
        "idx_conversations_owner",
    );
    assert_no_temp_btree_sort(&conn, "scan_conversations(owner_conv_id)", owner_sql);

    let non_term_sql = "EXPLAIN QUERY PLAN SELECT id, conversation_id, kind, version, input_json, status, state_data_json, sleep_until, join_policy, abandon_on_restart, owner_task_id, background, abort_requested, restarts, started_at, ended_at FROM tasks WHERE status != 'terminal' ORDER BY id ASC LIMIT 256";
    assert_partial_index_zero_table_scan(
        &conn,
        "scan_tasks(exclude_terminal)",
        non_term_sql,
        "idx_tasks_non_terminal",
    );
    assert_no_temp_btree_sort(&conn, "scan_tasks(exclude_terminal)", non_term_sql);

    let by_kind_sql = "EXPLAIN QUERY PLAN SELECT id, conversation_id, kind, version, input_json, status, state_data_json, sleep_until, join_policy, abandon_on_restart, owner_task_id, background, abort_requested, restarts, started_at, ended_at FROM tasks WHERE kind = 'app.work' ORDER BY id ASC LIMIT 51";
    assert_indexed_zero_scan(&conn, "scan_tasks(kind)", by_kind_sql, "idx_tasks_kind_id");
    assert_no_temp_btree_sort(&conn, "scan_tasks(kind)", by_kind_sql);

    drop(conn);
    cleanup_db(&db_path);
}

fn assert_wp1_on_conflict_preserves_immutable_columns(storage: &dyn Storage, db_path: &Path) {
    let conv2 = id_conv(2);
    let orig_task = TaskRecord {
        id: id_task(1),
        conversation_id: ROOT_CONVERSATION_ID,
        kind: "app.orig".to_owned(),
        version: 3,
        input: json!({ "seed": "orig" }),
        envelope: TaskEnvelopeState::Pending {
            checkpoint: json!({ "step": 0 }),
            wake: None,
        },
        memos: Arc::new(BTreeMap::new()),
        abort_reason: None,
        abandon_on_restart: false,
        owner_task_id: None,
        background: false,
        abort_requested: false,
        restarts: 0,
        started_at: None,
        ended_at: None,
    };
    let orig_sub = SubmissionRecord {
        id: id_sub(1),
        conversation_id: ROOT_CONVERSATION_ID,
        request_id: Some("req-orig".to_owned()),
        kind: "input".to_owned(),
        status: SubmissionStatus::Queued,
        data: json!({ "v": 1 }),
    };
    let _seq_seed = commit_seq(
        storage,
        &[
            StorageWrite::Conversation {
                value: ConversationRecord {
                    id: ROOT_CONVERSATION_ID,
                    parent: None,
                    owner: None,
                    root_conversation_id: None,
                },
            },
            StorageWrite::Conversation {
                value: ConversationRecord {
                    id: conv2,
                    parent: None,
                    owner: None,
                    root_conversation_id: None,
                },
            },
            StorageWrite::Task { value: orig_task },
            StorageWrite::Submission { value: orig_sub },
        ],
    );

    let conn_before = Connection::open(db_path).expect("open raw connection before update");
    let task_rowid_before: i64 = conn_before
        .query_row("SELECT rowid FROM tasks WHERE id = 1", [], |r| r.get(0))
        .expect("read task rowid before update");
    let sub_rowid_before: i64 = conn_before
        .query_row("SELECT rowid FROM submissions WHERE id = 1", [], |r| {
            r.get(0)
        })
        .expect("read submission rowid before update");
    drop(conn_before);

    let mutated_task = TaskRecord {
        id: id_task(1),
        conversation_id: conv2,
        kind: "app.mutated".to_owned(),
        version: 99,
        input: json!({ "seed": "mutated" }),
        envelope: TaskEnvelopeState::Running {
            checkpoint: json!({ "step": 7 }),
            wake: None,
        },
        memos: Arc::new(BTreeMap::from([("m".to_owned(), json!(42))])),
        abort_reason: None,
        abandon_on_restart: true,
        owner_task_id: Some(id_task(9)),
        background: true,
        abort_requested: true,
        restarts: 2,
        started_at: Some(100),
        ended_at: None,
    };
    let mutated_sub = SubmissionRecord {
        id: id_sub(1),
        conversation_id: conv2,
        request_id: Some("req-mutated".to_owned()),
        kind: "other".to_owned(),
        status: SubmissionStatus::Done,
        data: json!({ "v": 2 }),
    };
    let _seq_upd = commit_seq(
        storage,
        &[
            StorageWrite::Task {
                value: mutated_task,
            },
            StorageWrite::Submission { value: mutated_sub },
        ],
    );

    let stored_task = storage
        .get_task(id_task(1))
        .expect("read task")
        .expect("task exists");
    assert_eq!(
        stored_task.conversation_id, ROOT_CONVERSATION_ID,
        "ON CONFLICT DO UPDATE must preserve task.conversation_id"
    );
    assert_eq!(
        stored_task.kind, "app.orig",
        "ON CONFLICT DO UPDATE must preserve task.kind"
    );
    assert_eq!(
        stored_task.version, 3,
        "ON CONFLICT DO UPDATE must preserve task.version"
    );
    assert_eq!(
        stored_task.input,
        json!({ "seed": "orig" }),
        "ON CONFLICT DO UPDATE must preserve task.input"
    );
    assert_eq!(
        stored_task.status(),
        TaskStatus::Running,
        "task status updated"
    );
    assert_eq!(stored_task.restarts, 2, "task restarts updated");
    assert!(stored_task.abort_requested, "task abort_requested updated");
    assert!(stored_task.background, "task background updated");
    assert!(
        stored_task.abandon_on_restart,
        "task abandon_on_restart updated"
    );
    assert_eq!(stored_task.started_at, Some(100), "task started_at updated");
    assert_eq!(
        stored_task.memos.get("m"),
        Some(&json!(42)),
        "task memos updated"
    );

    let stored_sub = storage
        .get_submission(id_sub(1))
        .expect("read submission")
        .expect("submission exists");
    assert_eq!(
        stored_sub.conversation_id, ROOT_CONVERSATION_ID,
        "ON CONFLICT DO UPDATE must preserve submission.conversation_id"
    );
    assert_eq!(
        stored_sub.request_id.as_deref(),
        Some("req-orig"),
        "ON CONFLICT DO UPDATE must preserve submission.request_id"
    );
    assert_eq!(
        stored_sub.kind, "input",
        "ON CONFLICT DO UPDATE must preserve submission.kind"
    );
    assert_eq!(
        stored_sub.status,
        SubmissionStatus::Done,
        "submission status updated"
    );
    assert_eq!(
        stored_sub.data,
        json!({ "v": 2 }),
        "submission data updated"
    );
    assert!(
        storage
            .get_submission_by_request_id(ROOT_CONVERSATION_ID, "req-orig")
            .expect("lookup original request_id")
            .is_some(),
        "submission remains indexed under original request_id"
    );
    assert!(
        storage
            .get_submission_by_request_id(conv2, "req-mutated")
            .expect("lookup mutated request_id")
            .is_none(),
        "mutated request_id must not replace original column"
    );

    let conn_after = Connection::open(db_path).expect("open raw connection after update");
    let task_count: i64 = conn_after
        .query_row("SELECT COUNT(*) FROM tasks", [], |r| r.get(0))
        .expect("count tasks");
    assert_eq!(task_count, 1, "task upsert must not duplicate rows");
    let sub_count: i64 = conn_after
        .query_row("SELECT COUNT(*) FROM submissions", [], |r| r.get(0))
        .expect("count submissions");
    assert_eq!(sub_count, 1, "submission upsert must not duplicate rows");
    let task_rowid_after: i64 = conn_after
        .query_row("SELECT rowid FROM tasks WHERE id = 1", [], |r| r.get(0))
        .expect("read task rowid after update");
    let sub_rowid_after: i64 = conn_after
        .query_row("SELECT rowid FROM submissions WHERE id = 1", [], |r| {
            r.get(0)
        })
        .expect("read submission rowid after update");
    assert_eq!(
        task_rowid_after, task_rowid_before,
        "task update must happen in place without delete/reinsert"
    );
    assert_eq!(
        sub_rowid_after, sub_rowid_before,
        "submission update must happen in place without delete/reinsert"
    );
}

fn assert_wp3_commit_validated_skips_prechecks(storage: &dyn Storage) {
    let unknown_conv = id_conv(999);
    let orphan_entry = EntryRecord {
        id: id_entry(10),
        conversation_id: unknown_conv,
        kind: "sys.user".to_owned(),
        model: None,
        data: None,
        head: None,
        edits: Vec::new(),
        by_task_id: None,
    };
    let strict_entry_res = storage
        .commit(
            &[&[StorageWrite::Entry {
                value: orphan_entry.clone(),
            }]],
            &mut |_, _| {},
        )
        .expect("strict commit returns Refused");
    assert!(
        matches!(
            strict_entry_res,
            CommitOutcome::Refused {
                stored: 0,
                refused: StorageRefusal::InvalidReference { .. }
            }
        ),
        "strict commit must reject entry with unknown conversation_id, got {strict_entry_res:?}"
    );

    let validated_entry_res = storage
        .commit_validated(
            &[&[StorageWrite::Entry {
                value: orphan_entry.clone(),
            }]],
            &mut |_, _| {},
        )
        .expect("commit_validated skips conversation pre-check");
    assert_eq!(
        validated_entry_res,
        CommitOutcome::Stored { stored: 1 },
        "commit_validated must store entry without conversation pre-check"
    );
    assert_eq!(
        storage.get_entry(id_entry(10)).expect("get orphan entry"),
        Some(orphan_entry),
        "validated orphan entry must be persisted"
    );

    let orphan_parent_conv = ConversationRecord {
        id: id_conv(50),
        parent: Some(ConversationParent {
            conversation_id: unknown_conv,
            at: id_entry(1),
        }),
        owner: None,
        root_conversation_id: None,
    };
    let strict_conv_res = storage
        .commit(
            &[&[StorageWrite::Conversation {
                value: orphan_parent_conv.clone(),
            }]],
            &mut |_, _| {},
        )
        .expect("strict conv commit returns Refused");
    assert!(
        matches!(
            strict_conv_res,
            CommitOutcome::Refused {
                stored: 0,
                refused: StorageRefusal::InvalidReference { .. }
            }
        ),
        "strict commit must reject conversation with unknown parent, got {strict_conv_res:?}"
    );
    let validated_conv_res = storage
        .commit_validated(
            &[&[StorageWrite::Conversation {
                value: orphan_parent_conv,
            }]],
            &mut |_, _| {},
        )
        .expect("commit_validated skips parent pre-check");
    assert_eq!(
        validated_conv_res,
        CommitOutcome::Stored { stored: 1 },
        "commit_validated must store conversation without parent pre-check"
    );
}

fn assert_wp3_doc_change_fast_path(db_path: &Path) {
    let storage = SqliteStorage::open_file(db_path).expect("open sqlite for wp3 doc checks");
    let _seq_doc = commit_seq(
        &storage,
        &[
            StorageWrite::DocumentCreate {
                record: DocumentCreate {
                    id: id_doc(10),
                    kind: "app.fast".to_owned(),
                    key: None,
                    scope: DocumentScope::Session,
                },
                content: DocumentContent::Base {
                    version: 1,
                    value: json_obj(&json!({ "n": 1 })),
                },
            },
            StorageWrite::DocumentCreate {
                record: DocumentCreate {
                    id: id_doc(11),
                    kind: "app.ret".to_owned(),
                    key: None,
                    scope: DocumentScope::Session,
                },
                content: DocumentContent::Base {
                    version: 1,
                    value: json_obj(&json!({ "n": 1 })),
                },
            },
        ],
    );
    let _seq_ret = commit_seq(&storage, &[StorageWrite::DocumentRetire { id: id_doc(11) }]);

    let n_path = NonEmptyPath::single(Segment::key("n").expect("valid segment"));
    let set_op = |val: i64| DocumentContent::Delta {
        version: 2,
        ops: vec![Op::Set {
            path: n_path.clone(),
            value: json!(val),
        }],
    };

    assert_eq!(
        storage
            .commit(
                &[&[StorageWrite::DocumentChange {
                    id: id_doc(999),
                    content: set_op(2),
                    rev_idx: None,
                    prune_prior_revisions: false,
                }]],
                &mut |_, _| {},
            )
            .expect("missing doc returns Refused"),
        CommitOutcome::Refused {
            stored: 0,
            refused: StorageRefusal::DocumentNotFound { id: id_doc(999) },
        },
        "rev_idx=None must enforce existence"
    );
    assert_eq!(
        storage
            .commit(
                &[&[StorageWrite::DocumentChange {
                    id: id_doc(11),
                    content: set_op(2),
                    rev_idx: None,
                    prune_prior_revisions: false,
                }]],
                &mut |_, _| {},
            )
            .expect("retired doc returns Refused"),
        CommitOutcome::Refused {
            stored: 0,
            refused: StorageRefusal::DocumentRetired { id: id_doc(11) },
        },
        "rev_idx=None must enforce retired check"
    );
    assert_eq!(
        storage
            .commit(
                &[&[StorageWrite::DocumentChange {
                    id: id_doc(999),
                    content: set_op(2),
                    rev_idx: Some(0),
                    prune_prior_revisions: false,
                }]],
                &mut |_, _| {},
            )
            .expect("strict rev_idx=Some checks existence"),
        CommitOutcome::Refused {
            stored: 0,
            refused: StorageRefusal::DocumentNotFound { id: id_doc(999) },
        },
        "strict rev_idx=Some must still reject missing document"
    );
    assert_eq!(
        storage
            .commit(
                &[&[StorageWrite::DocumentChange {
                    id: id_doc(11),
                    content: set_op(2),
                    rev_idx: Some(1),
                    prune_prior_revisions: false,
                }]],
                &mut |_, _| {},
            )
            .expect("strict rev_idx=Some checks retired"),
        CommitOutcome::Refused {
            stored: 0,
            refused: StorageRefusal::DocumentRetired { id: id_doc(11) },
        },
        "strict rev_idx=Some must still reject retired document"
    );
    assert_eq!(
        storage
            .commit_validated(
                &[&[StorageWrite::DocumentChange {
                    id: id_doc(999),
                    content: set_op(2),
                    rev_idx: Some(0),
                    prune_prior_revisions: false,
                }]],
                &mut |_, _| {},
            )
            .expect("validated rev_idx=Some skips documents lookup"),
        CommitOutcome::Stored { stored: 1 },
        "commit_validated rev_idx=Some writes revision directly without documents pre-check"
    );

    drop(storage);
    let conn = Connection::open(db_path).expect("open raw connection");
    let corrupted_rows = conn
        .execute(
            "UPDATE document_revisions SET content_json = '{not-json' WHERE doc_id = 10 AND rev_idx = 0",
            [],
        )
        .expect("corrupt prior revision for zero-materialization proof");
    assert_eq!(corrupted_rows, 1, "doc 10 rev 0 corrupted");
    drop(conn);

    let reopened = SqliteStorage::open_file(db_path).expect("reopen sqlite");
    let direct_write_res = reopened
        .commit(
            &[&[StorageWrite::DocumentChange {
                id: id_doc(10),
                content: set_op(2),
                rev_idx: Some(1),
                prune_prior_revisions: false,
            }]],
            &mut |_, _| {},
        )
        .expect("rev_idx=Some must write directly without materializing corrupt rev 0");
    assert_eq!(
        direct_write_res,
        CommitOutcome::Stored { stored: 1 },
        "rev_idx=Some must skip materializing prior revisions"
    );

    let slow_write_res = reopened.commit(
        &[&[StorageWrite::DocumentChange {
            id: id_doc(10),
            content: set_op(3),
            rev_idx: None,
            prune_prior_revisions: false,
        }]],
        &mut |_, _| {},
    );
    assert!(
        matches!(slow_write_res, Err(StorageError::Corrupted { .. })),
        "rev_idx=None must materialize prior revisions and detect corrupt rev 0, got {slow_write_res:?}"
    );
}

#[test]
fn hot_write_on_conflict_preserves_immutable_columns_and_skips_redundant_reads() {
    bind_matrix_case("DURABLE-L2-HOT-WRITE-ZERO-REDUNDANT-READ");
    let db_path = temp_db_path("hot-write-wp1-wp3");
    cleanup_db(&db_path);

    let storage = SqliteStorage::open_file(&db_path).expect("open sqlite");
    assert_wp1_on_conflict_preserves_immutable_columns(&storage, &db_path);
    assert_wp3_commit_validated_skips_prechecks(&storage);
    drop(storage);

    assert_wp3_doc_change_fast_path(&db_path);
    cleanup_db(&db_path);
}

#[test]
fn validated_doc_change_without_rev_idx_uses_pk_max_lookup_and_skips_replay() {
    let db_path = temp_db_path("validated-max-rev-plan");
    cleanup_db(&db_path);

    let storage = SqliteStorage::open_file_with_options(
        &db_path,
        SqliteOptions {
            synchronous: SqliteSynchronous::Normal,
            managed_checkpoint: true,
        },
    )
    .expect("open sqlite with managed checkpoint");
    let _seq = commit_seq(
        &storage,
        &[
            StorageWrite::Conversation {
                value: ConversationRecord {
                    id: ROOT_CONVERSATION_ID,
                    parent: None,
                    owner: None,
                    root_conversation_id: None,
                },
            },
            StorageWrite::DocumentCreate {
                record: DocumentCreate {
                    id: id_doc(42),
                    kind: "app.stream".to_owned(),
                    key: None,
                    scope: DocumentScope::Conversation {
                        conversation_id: ROOT_CONVERSATION_ID,
                        policy: ConversationDocPolicy::Latest {
                            fork: LatestForkPolicy::Initial,
                        },
                    },
                },
                content: DocumentContent::Base {
                    version: 1,
                    value: json_obj(&json!({ "text": "init" })),
                },
            },
        ],
    );
    drop(storage);

    let conn = Connection::open(&db_path).expect("open raw connection");
    assert_indexed_zero_scan(
        &conn,
        "document_revisions MAX(rev_idx) lookup",
        "EXPLAIN QUERY PLAN SELECT COALESCE(MAX(rev_idx) + 1, 0) FROM document_revisions WHERE doc_id = 42",
        "PRIMARY KEY",
    );
    conn.execute(
        "UPDATE document_revisions SET content_json = '{corrupt' WHERE doc_id = 42 AND rev_idx = 0",
        [],
    )
    .expect("corrupt rev 0");
    drop(conn);

    let reopened = SqliteStorage::open_file(&db_path).expect("reopen sqlite");
    let path = NonEmptyPath::single(Segment::key("text").expect("seg"));
    let res = reopened
        .commit_validated(
            &[&[StorageWrite::DocumentChange {
                id: id_doc(42),
                content: DocumentContent::Delta {
                    version: 1,
                    ops: vec![Op::Set {
                        path,
                        value: json!("updated"),
                    }],
                },
                rev_idx: None,
                prune_prior_revisions: false,
            }]],
            &mut |_, _| {},
        )
        .expect("commit_validated with rev_idx=None skips full delta replay");
    assert_eq!(res, CommitOutcome::Stored { stored: 1 });
    drop(reopened);

    cleanup_db(&db_path);
}
