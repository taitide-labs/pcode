use pcode_backend_core::SimClock;
use pcode_delta::JsonObject;
use pcode_durable_core::{
    ConversationDocPolicy, ConversationId, ConversationRecord, DocumentId, DocumentScopeKind,
    EntryDraft, EntryId, LatestForkPolicy, ModelMessage, ROOT_CONVERSATION_ID, Storage,
    StorageWrite,
};
use pcode_durable_engine::{DocumentSpec, Session, SessionOptions};
use pcode_durable_sqlite::SqliteStorage;
use serde_json::json;
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::runtime::{Builder, Runtime};

static TEMP_DB_SEQ: AtomicU64 = AtomicU64::new(0);

pub(super) struct TempSqliteDb {
    path: PathBuf,
}

impl TempSqliteDb {
    pub(super) fn new(label: &str) -> Self {
        let seq = TEMP_DB_SEQ.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        let path =
            std::env::temp_dir().join(format!("pcode-sqlite-bench-{label}-{pid}-{seq}.sqlite"));
        let guard = Self { path };
        guard.remove_files();
        guard
    }

    pub(super) fn path(&self) -> &Path {
        &self.path
    }

    fn sidecar_path(&self, suffix: &str) -> PathBuf {
        let mut raw: OsString = self.path.as_os_str().to_owned();
        raw.push(suffix);
        PathBuf::from(raw)
    }

    fn remove_files(&self) {
        let candidates = [
            self.path.clone(),
            self.sidecar_path("-wal"),
            self.sidecar_path("-shm"),
        ];
        for candidate in candidates {
            let _res = std::fs::remove_file(candidate);
        }
    }
}

impl Drop for TempSqliteDb {
    fn drop(&mut self) {
        self.remove_files();
    }
}

pub(super) fn build_current_thread_runtime() -> Runtime {
    Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("build current-thread tokio runtime")
}

pub(super) fn build_multi_thread_runtime(worker_threads: usize) -> Runtime {
    Builder::new_multi_thread()
        .worker_threads(worker_threads)
        .enable_all()
        .build()
        .expect("build multi-thread tokio runtime")
}

pub(super) fn seed_idle_conversations_disk(label: &str, conv_count: usize) -> TempSqliteDb {
    let temp = TempSqliteDb::new(label);
    let sqlite = SqliteStorage::open_file(temp.path()).expect("open file-backed wal sqlite");
    let mut writes = Vec::with_capacity(conv_count.saturating_mul(3));
    let mut next_entry_id = u64::try_from(conv_count).expect("u64").saturating_add(10);
    for i in 0..conv_count {
        let cid =
            ConversationId::new(u64::try_from(i.saturating_add(1)).expect("u64")).expect("cid");
        writes.push(StorageWrite::Conversation {
            value: ConversationRecord {
                id: cid,
                parent: None,
                owner: None,
                root_conversation_id: None,
            },
        });
        for turn in 0..2_u64 {
            let eid = EntryId::new(next_entry_id).expect("eid");
            next_entry_id = next_entry_id.saturating_add(1);
            writes.push(StorageWrite::Entry {
                value: pcode_durable_core::EntryRecord {
                    id: eid,
                    conversation_id: cid,
                    kind: if turn == 0 {
                        "sys.user".to_owned()
                    } else {
                        "sys.assistant".to_owned()
                    },
                    model: Some(vec![ModelMessage::user_text(format!("hist {i}-{turn}"))]),
                    data: None,
                    head: None,
                    edits: Vec::new(),
                    by_task_id: None,
                },
            });
        }
    }
    let _outcome = sqlite
        .commit(&[writes.as_slice()], &mut |_, _| {})
        .expect("seed idle conversations");
    drop(sqlite);
    temp
}

pub(super) fn as_dyn_storage(storage: &Arc<SqliteStorage>) -> Arc<dyn Storage> {
    Arc::<SqliteStorage>::clone(storage)
}

pub(super) fn open_seeded_wal_session(
    label: &str,
    seed_entries: usize,
) -> (Arc<SqliteStorage>, Session, TempSqliteDb) {
    let temp = TempSqliteDb::new(label);
    let sqlite = SqliteStorage::open_file(temp.path()).expect("open file-backed wal sqlite");
    let cid = ROOT_CONVERSATION_ID;
    let mut writes = Vec::with_capacity(seed_entries.saturating_add(1));
    writes.push(StorageWrite::Conversation {
        value: ConversationRecord {
            id: cid,
            parent: None,
            owner: None,
            root_conversation_id: None,
        },
    });
    for i in 0..seed_entries {
        let eid = EntryId::new(u64::try_from(i.saturating_add(2)).expect("u64")).expect("eid");
        writes.push(StorageWrite::Entry {
            value: pcode_durable_core::EntryRecord {
                id: eid,
                conversation_id: cid,
                kind: "sys.user".to_owned(),
                model: Some(vec![ModelMessage::user_text(format!("seed {i}"))]),
                data: None,
                head: None,
                edits: Vec::new(),
                by_task_id: None,
            },
        });
    }
    let _outcome = sqlite
        .commit(&[writes.as_slice()], &mut |_, _| {})
        .expect("seed wal db");
    let storage = Arc::new(sqlite);
    let storage_dyn = as_dyn_storage(&storage);
    let clock = Arc::new(SimClock::new(10_000));
    let session = Session::open(
        storage_dyn,
        SessionOptions {
            clock,
            read_only: false,
            document_retention_ms: 600_000,
            default_persist_within_ms: 500,
        },
    )
    .expect("open wal session");
    (storage, session, temp)
}

pub(super) fn entry_draft(tag: &str) -> EntryDraft {
    EntryDraft {
        kind: "sys.user".to_owned(),
        model: Some(vec![ModelMessage::user_text(tag)]),
        data: None,
        head: None,
        edits: Vec::new(),
        by_task_id: None,
    }
}

pub(super) fn live_doc_spec() -> DocumentSpec {
    let mut initial = JsonObject::new();
    initial.insert("text".to_owned(), json!(""));
    DocumentSpec {
        kind: "sys.live".to_owned(),
        version: 1,
        scope_kind: DocumentScopeKind::Conversation(ConversationDocPolicy::Latest {
            fork: LatestForkPolicy::Initial,
        }),
        initial,
        checkpoint_when: Arc::new(|_, _, info| info.deltas_since_base >= 16),
    }
}

pub(super) fn seed_conv_and_doc(
    storage: &SqliteStorage,
    cid: ConversationId,
    did: DocumentId,
    revisions: usize,
) {
    let mut initial = JsonObject::new();
    initial.insert("text".to_owned(), json!(""));
    let init = [
        StorageWrite::Conversation {
            value: ConversationRecord {
                id: cid,
                parent: None,
                owner: None,
                root_conversation_id: None,
            },
        },
        StorageWrite::DocumentCreate {
            record: pcode_durable_core::DocumentCreate {
                id: did,
                kind: "sys.live".to_owned(),
                key: None,
                scope: pcode_durable_core::DocumentScope::Conversation {
                    conversation_id: cid,
                    policy: ConversationDocPolicy::Latest {
                        fork: LatestForkPolicy::Initial,
                    },
                },
            },
            content: pcode_durable_core::DocumentContent::Base {
                version: 1,
                value: initial,
            },
        },
    ];
    let _outcome = storage.commit(&[&init], &mut |_, _| {}).expect("seed doc");

    let path = pcode_delta::NonEmptyPath::single(pcode_delta::Segment::key("text").expect("key"));
    for i in 0..revisions {
        let content = if i % 16 == 15 {
            let mut snap = JsonObject::new();
            snap.insert("text".to_owned(), json!("x".repeat(i + 1)));
            pcode_durable_core::DocumentContent::Base {
                version: 1,
                value: snap,
            }
        } else {
            pcode_durable_core::DocumentContent::Delta {
                version: 1,
                ops: vec![pcode_delta::Op::AppendString {
                    path: path.clone(),
                    text: "x".to_owned(),
                }],
            }
        };
        let batch = [StorageWrite::DocumentChange {
            id: did,
            content,
            rev_idx: None,
            prune_prior_revisions: false,
        }];
        let _outcome = storage
            .commit(&[&batch], &mut |_, _| {})
            .expect("commit rev");
    }
}
