#![expect(
    clippy::expect_used,
    reason = "integration tests fail loudly with descriptive expectations"
)]

use crate::support::bind_matrix_case;
use pcode_delta::JsonObject;
use pcode_durable_core::{
    CommitOutcome, ConversationDocPolicy, ConversationId, ConversationOwner, ConversationRecord,
    DocumentContent, DocumentCreate, DocumentId, DocumentScope, JoinPolicy, LatestForkPolicy,
    ROOT_CONVERSATION_ID, SmallVec, Storage, StorageError, StorageWrite, TaskEnvelopeState, TaskId,
    TaskRecord,
};
use pcode_durable_sqlite::{SqliteOptions, SqliteStorage, SqliteSynchronous};
use rusqlite::Connection;
use serde_json::json;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

static TEMP_SEQ: AtomicU64 = AtomicU64::new(0);

fn temp_db_path(label: &str) -> PathBuf {
    let n = TEMP_SEQ.fetch_add(1, Ordering::SeqCst);
    std::env::temp_dir().join(format!(
        "pcode-durable-sqlite-{label}-{}-{n}.sqlite",
        std::process::id()
    ))
}

fn cleanup_db(path: &Path) {
    let _db = std::fs::remove_file(path);
    let _wal = std::fs::remove_file(path.with_extension("sqlite-wal"));
    let _shm = std::fs::remove_file(path.with_extension("sqlite-shm"));
}

fn explain_details(conn: &Connection, sql: &str) -> Vec<String> {
    let mut stmt = conn.prepare(sql).expect("prepare EXPLAIN QUERY PLAN");
    let rows = stmt
        .query_map([], |row| row.get::<_, String>(3))
        .expect("query EXPLAIN QUERY PLAN");
    rows.map(|r| r.expect("detail string")).collect()
}

fn assert_no_full_scan(conn: &Connection, label: &str, sql: &str, expected_index: &str) {
    let details = explain_details(conn, sql);
    let joined = details.join(" | ");
    assert!(
        !details
            .iter()
            .any(|d| d.starts_with("SCAN ") && !d.contains("USING ")),
        "{label}: unexpected full-table SCAN: {joined}"
    );
    assert!(
        joined.contains(expected_index),
        "{label}: expected index `{expected_index}` in plan: {joined}"
    );
}

#[test]
fn explain_query_plan_eliminates_all_scans_temp_btrees_and_base_rev_scan() {
    bind_matrix_case("DURABLE-L1-SQLITE-ZERO-SCAN-AND-WAL-TRUNCATE");
    let db_path = temp_db_path("eqp-zero-scan");
    cleanup_db(&db_path);
    let storage = SqliteStorage::open_file(&db_path).expect("open sqlite");
    drop(storage);

    let conn = Connection::open(&db_path).expect("open raw connection");

    assert_no_full_scan(
        &conn,
        "scan_submissions(status=queued)",
        "EXPLAIN QUERY PLAN SELECT id, conversation_id, request_id, kind, status, data_json FROM submissions WHERE status IN ('queued', 'placed') AND status = 'queued' ORDER BY id ASC LIMIT 257",
        "idx_submissions_active_status",
    );
    assert_no_full_scan(
        &conn,
        "scan_submissions(status=placed)",
        "EXPLAIN QUERY PLAN SELECT id, conversation_id, request_id, kind, status, data_json FROM submissions WHERE status IN ('queued', 'placed') AND status = 'placed' ORDER BY id ASC LIMIT 257",
        "idx_submissions_active_status",
    );
    assert_no_full_scan(
        &conn,
        "scan_submissions(conversation_id)",
        "EXPLAIN QUERY PLAN SELECT id, conversation_id, request_id, kind, status, data_json FROM submissions WHERE conversation_id = 1 ORDER BY id ASC LIMIT 257",
        "idx_submissions_conv_id",
    );
    assert_no_full_scan(
        &conn,
        "scan_conversations(owner_task_id)",
        "EXPLAIN QUERY PLAN SELECT id, parent_conv_id, parent_at, owner_conv_id, owner_task_id FROM conversations WHERE owner_task_id = 7 AND owner_task_id IS NOT NULL ORDER BY id ASC LIMIT 257",
        "idx_conversations_owner_task",
    );

    let non_term_sql = "EXPLAIN QUERY PLAN SELECT id, conversation_id, kind, version, input_json, status, state_data_json, sleep_until, join_policy, abandon_on_restart, owner_task_id, background, abort_requested, restarts, started_at, ended_at FROM tasks WHERE conversation_id = 1 AND status != 'terminal' ORDER BY id ASC LIMIT 257";
    assert_no_full_scan(
        &conn,
        "scan_tasks(conv, exclude_terminal)",
        non_term_sql,
        "idx_tasks_conv_non_terminal",
    );
    let non_term_plan = explain_details(&conn, non_term_sql).join(" | ");
    assert!(
        !non_term_plan.contains("USE TEMP B-TREE FOR ORDER BY"),
        "scan_tasks(exclude_terminal) must not temp-sort: {non_term_plan}"
    );

    let exact_status_sql = "EXPLAIN QUERY PLAN SELECT id, conversation_id, kind, version, input_json, status, state_data_json, sleep_until, join_policy, abandon_on_restart, owner_task_id, background, abort_requested, restarts, started_at, ended_at FROM tasks WHERE conversation_id = 1 AND status = 'pending' ORDER BY id ASC LIMIT 257";
    assert_no_full_scan(
        &conn,
        "scan_tasks(conv, status=pending)",
        exact_status_sql,
        "idx_tasks_conv_status",
    );
    let exact_status_plan = explain_details(&conn, exact_status_sql).join(" | ");
    assert!(
        !exact_status_plan.contains("USE TEMP B-TREE FOR ORDER BY"),
        "scan_tasks(conv, status) must not temp-sort: {exact_status_plan}"
    );

    let doc_rev_sql = "EXPLAIN QUERY PLAN SELECT content_json FROM document_revisions WHERE doc_id = 1 AND rev_idx >= COALESCE((SELECT MAX(rev_idx) FROM document_revisions WHERE doc_id = 1 AND is_base = 1), 0) ORDER BY rev_idx ASC";
    assert_no_full_scan(
        &conn,
        "load_doc_revisions(Current)",
        doc_rev_sql,
        "idx_doc_revs_base_latest",
    );

    drop(conn);
    cleanup_db(&db_path);
}

#[test]
fn resolve_root_conversation_uses_recursive_cte_beyond_256_and_rejects_cycles() {
    let db_path = temp_db_path("cte-root-resolution");
    cleanup_db(&db_path);
    let storage = SqliteStorage::open_file(&db_path).expect("open sqlite");

    let mut writes = vec![StorageWrite::Conversation {
        value: ConversationRecord {
            id: ROOT_CONVERSATION_ID,
            parent: None,
            owner: None,
            root_conversation_id: None,
        },
    }];
    let owner_task = TaskId::new(9_999).expect("task id");
    for raw in 2_u64..=300_u64 {
        let cid = ConversationId::new(raw).expect("conv id");
        let prev = ConversationId::new(raw - 1).expect("prev conv id");
        writes.push(StorageWrite::Conversation {
            value: ConversationRecord {
                id: cid,
                parent: None,
                owner: Some(ConversationOwner {
                    conversation_id: prev,
                    task_id: owner_task,
                }),
                root_conversation_id: Some(ROOT_CONVERSATION_ID),
            },
        });
    }
    let outcome = storage
        .commit(&[&writes], &mut |_, _| {})
        .expect("commit deep chain");
    assert_eq!(
        outcome,
        CommitOutcome::Stored { stored: 1 },
        "deep chain committed"
    );

    let leaf = ConversationId::new(300).expect("leaf id");
    let loaded = storage
        .get_conversation(leaf)
        .expect("get leaf conversation")
        .expect("leaf exists");
    assert_eq!(
        loaded.root_conversation_id,
        Some(ROOT_CONVERSATION_ID),
        "recursive CTE must resolve true root past depth 256"
    );
    drop(storage);

    let conn = Connection::open(&db_path).expect("open raw connection");
    conn.execute(
        "UPDATE conversations SET owner_conv_id = 300, owner_task_id = 1 WHERE id = 1",
        [],
    )
    .expect("inject cycle");
    drop(conn);

    let reopened = SqliteStorage::open_file(&db_path).expect("reopen sqlite");
    let cycle_err = reopened.get_conversation(leaf);
    assert!(
        matches!(cycle_err, Err(StorageError::Corrupted { .. })),
        "cycle in conversation lineage must fail closed with Corrupted, got {cycle_err:?}"
    );
    drop(reopened);
    cleanup_db(&db_path);
}

#[test]
fn managed_wal_checkpoint_truncates_wal_file_physically_on_disk() {
    let db_path = temp_db_path("wal-truncate");
    cleanup_db(&db_path);
    let wal_path = db_path.with_extension("sqlite-wal");

    let storage = SqliteStorage::open_file_with_options(
        &db_path,
        SqliteOptions {
            synchronous: SqliteSynchronous::Normal,
            managed_checkpoint: true,
        },
    )
    .expect("open managed sqlite");

    let big_payload = "x".repeat(4_096);
    let mut base_map = JsonObject::new();
    base_map.insert("payload".to_owned(), json!(big_payload));
    drop(
        storage
            .commit(
                &[&[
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
                            id: DocumentId::new(1).expect("doc id"),
                            kind: "app.big".to_owned(),
                            key: None,
                            scope: DocumentScope::Conversation {
                                conversation_id: ROOT_CONVERSATION_ID,
                                policy: ConversationDocPolicy::Latest {
                                    fork: LatestForkPolicy::Current,
                                },
                            },
                        },
                        content: DocumentContent::Base {
                            version: 1,
                            value: base_map,
                        },
                    },
                ]],
                &mut |_, _| {},
            )
            .expect("commit initial big doc"),
    );

    for i in 1_u32..=120_u32 {
        let mut next_map = JsonObject::new();
        next_map.insert(
            "payload".to_owned(),
            json!(format!("{i}-{}", "z".repeat(4_096))),
        );
        drop(
            storage
                .commit(
                    &[&[StorageWrite::DocumentChange {
                        id: DocumentId::new(1).expect("doc id"),
                        content: DocumentContent::Base {
                            version: 1,
                            value: next_map,
                        },
                        rev_idx: Some(0),
                        prune_prior_revisions: true,
                    }]],
                    &mut |_, _| {},
                )
                .expect("commit overwrite"),
        );
    }

    let trunc = storage
        .checkpoint_truncate()
        .expect("explicit checkpoint_truncate succeeds");
    assert_eq!(trunc.busy, 0, "truncate must not be busy without readers");
    let wal_len_after_trunc = std::fs::metadata(&wal_path).map_or(0, |m| m.len());
    assert_eq!(
        wal_len_after_trunc, 0,
        "checkpoint_truncate must physically shrink -wal to 0 bytes (got {wal_len_after_trunc})"
    );

    drop(storage);
    let wal_len_after_drop = std::fs::metadata(&wal_path).map_or(0, |m| m.len());
    assert_eq!(
        wal_len_after_drop, 0,
        "shutdown truncate must leave -wal at 0 bytes (got {wal_len_after_drop})"
    );
    cleanup_db(&db_path);
}

#[test]
fn apply_batch_writes_folds_multiple_task_updates_to_net_effect_with_migration() {
    let db_path = temp_db_path("task-net-effect");
    cleanup_db(&db_path);
    let storage = SqliteStorage::open_file(&db_path).expect("open sqlite");

    let tid = TaskId::new(10).expect("task id");
    let v1 = TaskRecord {
        id: tid,
        conversation_id: ROOT_CONVERSATION_ID,
        kind: "app.fold".to_owned(),
        version: 1,
        input: json!({ "v": 1 }),
        envelope: TaskEnvelopeState::Pending {
            checkpoint: json!({ "s": 1 }),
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
    let mut v2 = v1.clone();
    v2.version = 2;
    v2.input = json!({ "v": 2 });
    v2.envelope = TaskEnvelopeState::Waiting {
        checkpoint: json!({ "s": 2 }),
        on: SmallVec::new(),
        policy: JoinPolicy::AllSettled,
    };

    let outcome = storage
        .commit(
            &[&[
                StorageWrite::Conversation {
                    value: ConversationRecord {
                        id: ROOT_CONVERSATION_ID,
                        parent: None,
                        owner: None,
                        root_conversation_id: None,
                    },
                },
                StorageWrite::Task { value: v1 },
                StorageWrite::Task { value: v2 },
            ]],
            &mut |_, _| {},
        )
        .expect("commit folded task writes");
    assert_eq!(
        outcome,
        CommitOutcome::Stored { stored: 1 },
        "batch committed"
    );

    let loaded = storage.get_task(tid).expect("get task").expect("exists");
    assert_eq!(loaded.version, 2, "net-effect must persist version 2");
    assert_eq!(
        loaded.input,
        json!({ "v": 2 }),
        "net-effect must persist v2 input"
    );
    assert_eq!(
        loaded.envelope.checkpoint(),
        Some(&json!({ "s": 2 })),
        "net-effect must persist v2 checkpoint"
    );
    drop(storage);
    cleanup_db(&db_path);
}
