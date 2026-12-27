#![expect(
    clippy::expect_used,
    reason = "integration tests fail loudly with descriptive expectations"
)]

use pcode_delta::JsonObject;
use pcode_durable_core::{
    ConversationDocPolicy, ConversationRecord, DocumentContent, DocumentCreate, DocumentId,
    DocumentScope, LatestForkPolicy, ROOT_CONVERSATION_ID, Storage, StorageWrite,
};
use pcode_durable_sqlite::{CheckpointResult, SqliteOptions, SqliteStorage, SqliteSynchronous};
use rusqlite::Connection;
use serde_json::json;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

static TEMP_SEQ: AtomicU64 = AtomicU64::new(0);

const CHECKPOINT_COMMIT_THRESHOLD: usize = 32;
const TRUNCATE_HIGH_WATER_FRAMES: i64 = 256;
const TRUNCATE_EVERY_CYCLES: usize = 8;

fn temp_db_path(label: &str) -> PathBuf {
    let n = TEMP_SEQ.fetch_add(1, Ordering::SeqCst);
    std::env::temp_dir().join(format!(
        "pcode-durable-sqlite-ckpt-{label}-{}-{n}.sqlite",
        std::process::id()
    ))
}

fn cleanup_db(path: &Path) {
    let _db = std::fs::remove_file(path);
    let _wal = std::fs::remove_file(path.with_extension("sqlite-wal"));
    let _shm = std::fs::remove_file(path.with_extension("sqlite-shm"));
}

fn wal_len(path: &Path) -> u64 {
    std::fs::metadata(path.with_extension("sqlite-wal")).map_or(0, |m| m.len())
}

fn open_managed(path: &Path) -> SqliteStorage {
    SqliteStorage::open_file_with_options(
        path,
        SqliteOptions {
            synchronous: SqliteSynchronous::Normal,
            managed_checkpoint: true,
        },
    )
    .expect("open managed sqlite")
}

fn seed_doc(storage: &SqliteStorage, doc_id: u64, payload: &str) {
    let mut map = JsonObject::new();
    map.insert("payload".to_owned(), json!(payload));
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
                            id: DocumentId::new(doc_id).expect("doc id"),
                            kind: "app.ckpt".to_owned(),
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
                            value: map,
                        },
                    },
                ]],
                &mut |_, _| {},
            )
            .expect("seed conversation and doc"),
    );
}

fn overwrite_doc(storage: &SqliteStorage, doc_id: u64, payload: &str) {
    let mut map = JsonObject::new();
    map.insert("payload".to_owned(), json!(payload));
    drop(
        storage
            .commit(
                &[&[StorageWrite::DocumentChange {
                    id: DocumentId::new(doc_id).expect("doc id"),
                    content: DocumentContent::Base {
                        version: 1,
                        value: map,
                    },
                    rev_idx: Some(0),
                    prune_prior_revisions: true,
                }]],
                &mut |_, _| {},
            )
            .expect("overwrite doc"),
    );
}

fn create_extra_doc(storage: &SqliteStorage, doc_id: u64, key: &str, payload: &str) {
    let mut map = JsonObject::new();
    map.insert("payload".to_owned(), json!(payload));
    drop(
        storage
            .commit(
                &[&[StorageWrite::DocumentCreate {
                    record: DocumentCreate {
                        id: DocumentId::new(doc_id).expect("doc id"),
                        kind: "app.extra".to_owned(),
                        key: Some(key.to_owned()),
                        scope: DocumentScope::Conversation {
                            conversation_id: ROOT_CONVERSATION_ID,
                            policy: ConversationDocPolicy::Latest {
                                fork: LatestForkPolicy::Current,
                            },
                        },
                    },
                    content: DocumentContent::Base {
                        version: 1,
                        value: map,
                    },
                }]],
                &mut |_, _| {},
            )
            .expect("create extra doc"),
    );
}

fn wait_for_checkpoint(
    storage: &SqliteStorage,
    timeout: Duration,
    predicate: impl Fn(CheckpointResult) -> bool,
) -> Option<CheckpointResult> {
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(res) = storage.last_checkpoint()
            && predicate(res)
        {
            return Some(res);
        }
        if Instant::now() >= deadline {
            return None;
        }
        thread::sleep(Duration::from_millis(2));
    }
}

#[test]
fn managed_checkpoint_fires_passive_on_commit_threshold_and_stays_idle_when_clean() {
    let db_path = temp_db_path("passive-threshold");
    cleanup_db(&db_path);
    let storage = open_managed(&db_path);

    seed_doc(&storage, 1, "seed");
    for i in 1..CHECKPOINT_COMMIT_THRESHOLD {
        overwrite_doc(&storage, 1, &format!("v-{i}"));
    }

    let first = wait_for_checkpoint(&storage, Duration::from_millis(180), |_| true)
        .expect("managed worker must run passive checkpoint promptly at threshold 32");
    assert_eq!(first.busy, 0, "clean passive checkpoint must not be busy");
    assert!(
        first.log > 0 && first.log < TRUNCATE_HIGH_WATER_FRAMES,
        "small threshold batch must stay below high-water mark: {first:?}"
    );
    assert_eq!(
        first.checkpointed, first.log,
        "clean passive checkpoint must checkpoint all WAL frames: {first:?}"
    );
    assert!(
        wal_len(&db_path) > 0,
        "first passive cycle below high-water must not truncate WAL"
    );

    let extra_payload = "p".repeat(16_384);
    overwrite_doc(&storage, 1, &extra_payload);
    thread::sleep(Duration::from_millis(320));
    assert_eq!(
        storage.last_checkpoint(),
        Some(first),
        "clean passive checkpoint must not schedule busy retry loop"
    );

    drop(storage);
    cleanup_db(&db_path);
}

#[test]
fn managed_checkpoint_waits_for_threshold_and_truncates_on_drop() {
    let db_path = temp_db_path("threshold-and-drop");
    cleanup_db(&db_path);
    let storage = open_managed(&db_path);

    seed_doc(&storage, 1, "single-commit");
    thread::sleep(Duration::from_millis(40));
    assert_eq!(
        storage.last_checkpoint(),
        None,
        "single commit below threshold must not trigger immediate busy checkpoint"
    );
    assert!(
        wal_len(&db_path) > 0,
        "single commit must produce non-empty WAL before drop"
    );

    drop(storage);
    assert_eq!(
        wal_len(&db_path),
        0,
        "dropping managed storage must run shutdown truncate and shrink WAL to 0 bytes"
    );
    cleanup_db(&db_path);
}

#[test]
fn managed_checkpoint_retries_after_reader_releases_snapshot() {
    let db_path = temp_db_path("busy-retry");
    cleanup_db(&db_path);
    let storage = open_managed(&db_path);
    seed_doc(&storage, 1, "initial");

    let reader = Connection::open(&db_path).expect("open reader connection");
    reader
        .execute_batch("BEGIN; SELECT id FROM conversations LIMIT 1;")
        .expect("start reader snapshot");
    let held_id: i64 = reader
        .query_row("SELECT id FROM conversations LIMIT 1", [], |row| row.get(0))
        .expect("read snapshot row");
    assert_eq!(held_id, 1, "snapshot must read root conversation");

    for i in 1..CHECKPOINT_COMMIT_THRESHOLD {
        overwrite_doc(&storage, 1, &format!("blocked-{i}"));
    }

    let blocked = wait_for_checkpoint(&storage, Duration::from_millis(200), |r| {
        r.checkpointed < r.log
    })
    .expect("reader snapshot must leave passive checkpoint incomplete");
    assert!(
        blocked.checkpointed < blocked.log,
        "incomplete passive checkpoint must have checkpointed < log: {blocked:?}"
    );

    drop(reader);

    let retried = wait_for_checkpoint(&storage, Duration::from_millis(1_500), |r| {
        r.busy == 0 && r.log > 0 && r.checkpointed == r.log
    })
    .expect("worker must automatically retry after reader releases snapshot without new commits");
    assert_eq!(
        retried.checkpointed, retried.log,
        "retry must finish checkpointing all remaining WAL frames: {retried:?}"
    );

    drop(storage);
    cleanup_db(&db_path);
}

#[test]
fn managed_checkpoint_truncates_on_high_water_frames_and_stays_idle() {
    let db_path = temp_db_path("high-water-truncate");
    cleanup_db(&db_path);
    let storage = open_managed(&db_path);

    seed_doc(&storage, 1, "init");
    let large_payload = "h".repeat(49_152);
    for i in 1..CHECKPOINT_COMMIT_THRESHOLD {
        overwrite_doc(&storage, 1, &format!("{i}-{large_payload}"));
    }

    let truncated = wait_for_checkpoint(&storage, Duration::from_millis(300), |r| {
        r.busy == 0 && r.log == 0 && r.checkpointed == 0
    })
    .expect("high-water WAL frame count must escalate directly to TRUNCATE on cycle 1");
    assert_eq!(
        truncated,
        CheckpointResult {
            busy: 0,
            log: 0,
            checkpointed: 0,
        },
        "truncate checkpoint result must report zero remaining frames"
    );
    assert_eq!(
        wal_len(&db_path),
        0,
        "high-water truncate must shrink WAL file to 0 bytes"
    );

    overwrite_doc(&storage, 1, "after-truncate");
    assert!(
        wal_len(&db_path) > 0,
        "post-truncate write must populate WAL"
    );
    thread::sleep(Duration::from_millis(320));
    assert_eq!(
        storage.last_checkpoint(),
        Some(truncated),
        "clean truncate must clear retry_needed and stay idle"
    );

    drop(storage);
    cleanup_db(&db_path);
}

#[test]
fn managed_checkpoint_truncates_after_eight_passive_cycles() {
    let db_path = temp_db_path("eight-cycles-truncate");
    cleanup_db(&db_path);
    let storage = open_managed(&db_path);

    seed_doc(&storage, 1, "init");
    let mut next_doc_id = 2_u64;
    let mut last_seen: Option<CheckpointResult> = None;

    for cycle in 1..=TRUNCATE_EVERY_CYCLES {
        let mut commits_in_cycle = 0usize;
        if cycle == 1 {
            commits_in_cycle = 1;
        }
        let payload = format!("c{cycle}-{}", "m".repeat(4_200));
        for _ in 0..cycle {
            create_extra_doc(&storage, next_doc_id, &format!("k-{next_doc_id}"), &payload);
            next_doc_id = next_doc_id.saturating_add(1);
            commits_in_cycle = commits_in_cycle.saturating_add(1);
        }
        for i in commits_in_cycle..CHECKPOINT_COMMIT_THRESHOLD {
            overwrite_doc(&storage, 1, &format!("c{cycle}-{i}"));
        }

        let target_cycle = cycle;
        let result = wait_for_checkpoint(&storage, Duration::from_millis(500), |r| {
            if target_cycle == TRUNCATE_EVERY_CYCLES {
                r.busy == 0 && r.log == 0 && r.checkpointed == 0
            } else {
                Some(r) != last_seen && r.log > 0 && r.checkpointed == r.log
            }
        })
        .expect("worker must complete passive checkpoint for each cycle");
        last_seen = Some(result);

        if cycle < TRUNCATE_EVERY_CYCLES {
            assert!(
                result.log < TRUNCATE_HIGH_WATER_FRAMES,
                "cycle {cycle} must stay below high-water mark: {result:?}"
            );
            assert!(
                wal_len(&db_path) > 0,
                "cycle {cycle} must not truncate before cycle {TRUNCATE_EVERY_CYCLES}"
            );
        }
    }

    assert_eq!(
        last_seen,
        Some(CheckpointResult {
            busy: 0,
            log: 0,
            checkpointed: 0,
        }),
        "cycle 8 must escalate to TRUNCATE"
    );
    assert_eq!(
        wal_len(&db_path),
        0,
        "cycle 8 truncate must shrink WAL file to 0 bytes"
    );

    drop(storage);
    cleanup_db(&db_path);
}

#[test]
fn unmanaged_checkpoint_stays_manual_until_explicit_call() {
    let db_path = temp_db_path("unmanaged");
    cleanup_db(&db_path);
    let storage = SqliteStorage::open_file_with_options(
        &db_path,
        SqliteOptions {
            synchronous: SqliteSynchronous::Normal,
            managed_checkpoint: false,
        },
    )
    .expect("open unmanaged sqlite");

    seed_doc(&storage, 1, "seed");
    for i in 1..=CHECKPOINT_COMMIT_THRESHOLD {
        overwrite_doc(&storage, 1, &format!("u-{i}"));
    }
    assert_eq!(
        storage.last_checkpoint(),
        None,
        "unmanaged mode must not record automatic checkpoint"
    );

    let passive = storage
        .checkpoint_passive()
        .expect("explicit passive checkpoint");
    assert_eq!(passive.busy, 0, "explicit passive must succeed unblocked");
    assert_eq!(
        storage.last_checkpoint(),
        Some(passive),
        "explicit passive must update last_checkpoint"
    );

    let trunc = storage
        .checkpoint_truncate()
        .expect("explicit truncate checkpoint");
    assert_eq!(trunc.busy, 0, "explicit truncate must succeed unblocked");
    assert_eq!(
        storage.last_checkpoint(),
        Some(trunc),
        "explicit truncate must update last_checkpoint"
    );
    assert_eq!(
        wal_len(&db_path),
        0,
        "explicit truncate must shrink WAL to 0 bytes"
    );

    drop(storage);
    cleanup_db(&db_path);
}
