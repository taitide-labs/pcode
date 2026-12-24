#![expect(
    clippy::expect_used,
    reason = "benchmark setup fails loudly on invalid fixture"
)]

use pcode_backend_core::SimClock;
use pcode_delta::{JsonObject, NonEmptyPath, Op, Segment};
use pcode_durable_core::{
    ConversationDocPolicy, ConversationId, ConversationRecord, DocumentContent, DocumentCreate,
    DocumentId, DocumentPoint, DocumentScope, DocumentScopeKind, DocumentSpec, EntryDraft, EntryId,
    EntryQuery, EntryRecord, LatestForkPolicy, ModelMessage, ROOT_CONVERSATION_ID, ScanOrder,
    Storage, StorageWrite,
};
use pcode_durable_engine::{CommitOptions, Persistence, Session, SessionOptions};
use pcode_durable_sqlite::SqliteStorage;
use serde_json::json;
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::runtime::{Builder, Runtime};

#[global_allocator]
static ALLOC: divan::AllocProfiler = divan::AllocProfiler::system();

static TEMP_DB_SEQ: AtomicU64 = AtomicU64::new(0);

struct TempSqliteDb {
    path: PathBuf,
}

impl TempSqliteDb {
    fn new(label: &str) -> Self {
        let seq = TEMP_DB_SEQ.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        let path =
            std::env::temp_dir().join(format!("pcode-sqlite-bench-{label}-{pid}-{seq}.sqlite"));
        let guard = Self { path };
        guard.remove_files();
        guard
    }

    fn path(&self) -> &Path {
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

fn main() {
    divan::main();
}

#[divan::bench(args = [1, 10, 50])]
fn sqlite_group_commit_entries(bencher: divan::Bencher<'_, '_>, batch_count: usize) {
    let cid = ConversationId::new(1).expect("cid");
    bencher
        .with_inputs(|| {
            let storage = SqliteStorage::open_in_memory().expect("open sqlite");
            let init = [StorageWrite::Conversation {
                value: ConversationRecord {
                    id: cid,
                    parent: None,
                    owner: None,
                },
            }];
            let _outcome = storage.commit(&[&init], &mut |_, _| {}).expect("seed conv");
            let batches: Vec<Vec<StorageWrite>> = (0..batch_count)
                .map(|i| {
                    let eid = EntryId::new(u64::try_from(i + 2).expect("u64")).expect("eid");
                    vec![StorageWrite::Entry {
                        value: EntryRecord {
                            id: eid,
                            conversation_id: cid,
                            kind: "sys.user".to_owned(),
                            model: Some(vec![ModelMessage::user_text("bench")]),
                            data: None,
                            head: None,
                            edits: Vec::new(),
                            by_task_id: None,
                        },
                    }]
                })
                .collect();
            (storage, batches)
        })
        .bench_values(|(storage, batches)| {
            let refs: Vec<&[StorageWrite]> = batches.iter().map(Vec::as_slice).collect();
            storage.commit(&refs, &mut |_, _| {}).expect("commit batch")
        });
}

#[divan::bench(args = [50, 200])]
fn sqlite_materialize_doc_after_revisions(bencher: divan::Bencher<'_, '_>, revisions: usize) {
    let cid = ConversationId::new(1).expect("cid");
    let did = DocumentId::new(2).expect("did");
    let storage = SqliteStorage::open_in_memory().expect("open sqlite");
    let mut initial = JsonObject::new();
    initial.insert("text".to_owned(), json!(""));
    let init = [
        StorageWrite::Conversation {
            value: ConversationRecord {
                id: cid,
                parent: None,
                owner: None,
            },
        },
        StorageWrite::DocumentCreate {
            record: DocumentCreate {
                id: did,
                kind: "sys.live".to_owned(),
                key: None,
                scope: DocumentScope::Conversation {
                    conversation_id: cid,
                    policy: ConversationDocPolicy::Latest {
                        fork: LatestForkPolicy::Initial,
                    },
                },
            },
            content: DocumentContent::Base {
                version: 1,
                value: initial,
            },
        },
    ];
    let _outcome = storage.commit(&[&init], &mut |_, _| {}).expect("seed doc");

    let path = NonEmptyPath::single(Segment::key("text").expect("key"));
    for i in 0..revisions {
        let content = if i % 16 == 15 {
            let mut snap = JsonObject::new();
            snap.insert("text".to_owned(), json!("x".repeat(i + 1)));
            DocumentContent::Base {
                version: 1,
                value: snap,
            }
        } else {
            DocumentContent::Delta {
                version: 1,
                ops: vec![Op::AppendString {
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

    bencher.bench(|| {
        storage
            .get_document(did, DocumentPoint::Current)
            .expect("materialize doc")
    });
}

#[divan::bench(args = [500, 2_000])]
fn sqlite_scan_entries_with_sql_pushdown(bencher: divan::Bencher<'_, '_>, total_entries: usize) {
    let cid = ConversationId::new(1).expect("cid");
    let storage = SqliteStorage::open_in_memory().expect("open sqlite");
    let mut writes = vec![StorageWrite::Conversation {
        value: ConversationRecord {
            id: cid,
            parent: None,
            owner: None,
        },
    }];
    for i in 0..total_entries {
        let eid = EntryId::new(u64::try_from(i + 2).expect("u64")).expect("eid");
        writes.push(StorageWrite::Entry {
            value: EntryRecord {
                id: eid,
                conversation_id: cid,
                kind: "sys.user".to_owned(),
                model: Some(vec![ModelMessage::user_text("msg")]),
                data: None,
                head: None,
                edits: Vec::new(),
                by_task_id: None,
            },
        });
    }
    let _outcome = storage
        .commit(&[writes.as_slice()], &mut |_, _| {})
        .expect("seed");

    let query = EntryQuery {
        conversation_id: cid,
        min_entry_id: None,
        max_entry_id: None,
        order: ScanOrder::Descending,
    };
    bencher.bench(|| storage.scan_entries(&query, 20, None).expect("scan page"));
}

fn build_current_thread_runtime() -> Runtime {
    Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("build current-thread tokio runtime")
}

fn as_dyn_storage(storage: &Arc<SqliteStorage>) -> Arc<dyn Storage> {
    Arc::<SqliteStorage>::clone(storage)
}

fn open_seeded_wal_session(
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
        },
    });
    for i in 0..seed_entries {
        let eid = EntryId::new(u64::try_from(i.saturating_add(2)).expect("u64")).expect("eid");
        writes.push(StorageWrite::Entry {
            value: EntryRecord {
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

fn entry_draft(tag: &str) -> EntryDraft {
    EntryDraft {
        kind: "sys.user".to_owned(),
        model: Some(vec![ModelMessage::user_text(tag)]),
        data: None,
        head: None,
        edits: Vec::new(),
        by_task_id: None,
    }
}

fn live_doc_spec() -> DocumentSpec {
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

#[divan::bench(args = [2, 4], sample_count = 10, sample_size = 1)]
fn sqlite_wal_concurrent_commit_and_read_pool(bencher: divan::Bencher<'_, '_>, concurrency: usize) {
    let cid = ROOT_CONVERSATION_ID;
    let query = EntryQuery {
        conversation_id: cid,
        min_entry_id: None,
        max_entry_id: None,
        order: ScanOrder::Descending,
    };
    bencher
        .with_inputs(|| {
            let rt = build_current_thread_runtime();
            let (storage, session, temp) = open_seeded_wal_session("read-pool", 200);
            (rt, storage, session, temp)
        })
        .bench_values(|(rt, storage, session, temp)| {
            rt.block_on(async {
                let mut handles = Vec::with_capacity(concurrency.saturating_mul(2));
                for writer_idx in 0..concurrency {
                    let s = session.clone();
                    handles.push(tokio::spawn(async move {
                        for step in 0..10_usize {
                            let draft = entry_draft(&format!("wal-w{writer_idx}-{step}"));
                            s.commit(CommitOptions::default(), move |tx| {
                                tx.write(move |w| {
                                    let _eid = w.append_entry(cid, draft)?;
                                    Ok(())
                                })
                            })
                            .await
                            .expect("wal concurrent commit");
                        }
                    }));
                }
                for _reader_idx in 0..concurrency {
                    let st = Arc::clone(&storage);
                    let q = query.clone();
                    handles.push(tokio::spawn(async move {
                        for _step in 0..20_usize {
                            let st_inner = Arc::clone(&st);
                            let q_inner = q.clone();
                            let page = tokio::task::spawn_blocking(move || {
                                st_inner.scan_entries(&q_inner, 20, None)
                            })
                            .await
                            .expect("join read pool task")
                            .expect("read pool scan");
                            std::hint::black_box(page.items.len());
                        }
                    }));
                }
                for handle in handles {
                    handle.await.expect("join wal worker");
                }
                session.close().await.expect("close wal session");
            });
            drop(session);
            drop(storage);
            drop(rt);
            drop(temp);
        });
}

#[divan::bench(args = [2, 4], sample_count = 10, sample_size = 1)]
fn sqlite_wal_session_read_and_commit_contention(
    bencher: divan::Bencher<'_, '_>,
    concurrency: usize,
) {
    let cid = ROOT_CONVERSATION_ID;
    let query = EntryQuery {
        conversation_id: cid,
        min_entry_id: None,
        max_entry_id: None,
        order: ScanOrder::Descending,
    };
    bencher
        .with_inputs(|| {
            let rt = build_current_thread_runtime();
            let (storage, session, temp) = open_seeded_wal_session("session-rw", 200);
            (rt, storage, session, temp)
        })
        .bench_values(|(rt, storage, session, temp)| {
            rt.block_on(async {
                let mut handles = Vec::with_capacity(concurrency.saturating_mul(2));
                for writer_idx in 0..concurrency {
                    let s = session.clone();
                    handles.push(tokio::spawn(async move {
                        for step in 0..10_usize {
                            let draft = entry_draft(&format!("sess-w{writer_idx}-{step}"));
                            s.commit(CommitOptions::default(), move |tx| {
                                tx.write(move |w| {
                                    let _eid = w.append_entry(cid, draft)?;
                                    Ok(())
                                })
                            })
                            .await
                            .expect("session concurrent commit");
                        }
                    }));
                }
                for _reader_idx in 0..concurrency {
                    let s = session.clone();
                    let q = query.clone();
                    handles.push(tokio::spawn(async move {
                        for _step in 0..10_usize {
                            let q_inner = q.clone();
                            let (page, _obs) = s
                                .read_and_observe_commits(move |tx| {
                                    tx.scan_entries(&q_inner, 20, None)
                                })
                                .await
                                .expect("session read and observe");
                            std::hint::black_box(page.items.len());
                        }
                    }));
                }
                for handle in handles {
                    handle.await.expect("join session worker");
                }
                session.close().await.expect("close wal session");
            });
            drop(session);
            drop(storage);
            drop(rt);
            drop(temp);
        });
}

#[divan::bench(args = [100, 400], sample_count = 10, sample_size = 1)]
fn sqlite_wal_deferred_doc_stream_burst(bencher: divan::Bencher<'_, '_>, chunks: usize) {
    let cid = ROOT_CONVERSATION_ID;
    let path = NonEmptyPath::single(Segment::key("text").expect("text key"));
    bencher
        .with_inputs(|| {
            let rt = build_current_thread_runtime();
            let (storage, session, temp) = open_seeded_wal_session("deferred-doc", 0);
            let spec = live_doc_spec();
            let spec_create = spec.clone();
            let doc_id = rt.block_on(async {
                session
                    .commit(CommitOptions::default(), move |tx| {
                        tx.write(move |w| {
                            w.create_doc(
                                &spec_create,
                                DocumentScope::Conversation {
                                    conversation_id: cid,
                                    policy: ConversationDocPolicy::Latest {
                                        fork: LatestForkPolicy::Initial,
                                    },
                                },
                                None,
                            )
                        })
                    })
                    .await
                    .expect("create wal live doc")
            });
            (rt, storage, session, spec, doc_id, temp)
        })
        .bench_values(|(rt, storage, session, spec, doc_id, temp)| {
            rt.block_on(async {
                let opts = CommitOptions {
                    persistence: Persistence::Deferred { within_ms: 500 },
                };
                for _i in 0..chunks {
                    let s_spec = spec.clone();
                    let s_path = path.clone();
                    session
                        .commit(opts, move |tx| {
                            tx.write(move |w| {
                                w.change_doc(doc_id, &s_spec, move |draft| {
                                    draft.append_text(&s_path, "tok ").map_err(|err| {
                                        pcode_durable_engine::SessionError::DocumentMismatch {
                                            kind: err.to_string(),
                                        }
                                    })
                                })
                            })
                        })
                        .await
                        .expect("deferred wal doc chunk");
                }
                session
                    .flush_deferred()
                    .await
                    .expect("flush deferred wal doc");
                session.close().await.expect("close wal session");
            });
            drop(session);
            drop(storage);
            drop(rt);
            drop(temp);
        });
}
