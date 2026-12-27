#![expect(
    clippy::expect_used,
    reason = "benchmark setup fails loudly on invalid fixture"
)]

#[path = "sqlite_bench/support.rs"]
mod support;

use pcode_delta::{NonEmptyPath, Op, Segment};
use pcode_durable_core::{
    ConversationDocPolicy, ConversationId, ConversationRecord, DocumentContent, DocumentId,
    DocumentPoint, DocumentScope, EntryId, EntryQuery, EntryRecord, LatestForkPolicy, ModelMessage,
    ROOT_CONVERSATION_ID, ScanOrder, Storage, StorageWrite, TaskEnvelopeState, TaskId, TaskRecord,
};
use pcode_durable_engine::{CommitOptions, Persistence};
use pcode_durable_sqlite::SqliteStorage;
use serde_json::json;
use std::collections::BTreeMap;
use std::sync::Arc;

use self::support::{
    build_current_thread_runtime, build_multi_thread_runtime, entry_draft, live_doc_spec,
    open_seeded_wal_session, seed_conv_and_doc, seed_idle_conversations_disk,
};

#[global_allocator]
static ALLOC: divan::AllocProfiler = divan::AllocProfiler::system();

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
                    root_conversation_id: None,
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
    seed_conv_and_doc(&storage, cid, did, revisions);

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
            root_conversation_id: None,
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
            let rt = build_multi_thread_runtime(4);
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
            let rt = build_multi_thread_runtime(4);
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

#[divan::bench(args = [50, 200])]
fn sqlite_apply_task_status_updates(bencher: divan::Bencher<'_, '_>, update_count: usize) {
    let cid = ConversationId::new(1).expect("cid");
    let tid = TaskId::new(2).expect("tid");
    let big_input = json!({ "payload": "p".repeat(4_096) });
    bencher
        .with_inputs(|| {
            let storage = SqliteStorage::open_in_memory().expect("open sqlite");
            let task = TaskRecord {
                id: tid,
                conversation_id: cid,
                kind: "bench.task".to_owned(),
                version: 1,
                input: big_input.clone(),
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
            let init = [
                StorageWrite::Conversation {
                    value: ConversationRecord {
                        id: cid,
                        parent: None,
                        owner: None,
                        root_conversation_id: None,
                    },
                },
                StorageWrite::Task {
                    value: task.clone(),
                },
            ];
            let _outcome = storage.commit(&[&init], &mut |_, _| {}).expect("seed task");
            (storage, task)
        })
        .bench_values(|(storage, mut task)| {
            for step in 1..=update_count {
                task.envelope = TaskEnvelopeState::Running {
                    checkpoint: json!({ "step": step }),
                    wake: None,
                };
                let batch = [StorageWrite::Task {
                    value: task.clone(),
                }];
                let _outcome = storage
                    .commit(&[&batch], &mut |_, _| {})
                    .expect("update task");
            }
            storage
        });
}

#[divan::bench(args = [50, 200])]
fn sqlite_doc_change_after_load_no_rev_idx(bencher: divan::Bencher<'_, '_>, revisions: usize) {
    let cid = ConversationId::new(1).expect("cid");
    let did = DocumentId::new(2).expect("did");
    let path = NonEmptyPath::single(Segment::key("text").expect("key"));
    bencher
        .with_inputs(|| {
            let storage = SqliteStorage::open_in_memory().expect("open sqlite");
            seed_conv_and_doc(&storage, cid, did, revisions);
            storage
        })
        .bench_values(|storage| {
            let batch = [StorageWrite::DocumentChange {
                id: did,
                content: DocumentContent::Delta {
                    version: 1,
                    ops: vec![Op::AppendString {
                        path: path.clone(),
                        text: "z".to_owned(),
                    }],
                },
                rev_idx: None,
                prune_prior_revisions: false,
            }];
            storage
                .commit(&[&batch], &mut |_, _| {})
                .expect("doc change no rev_idx")
        });
}

#[divan::bench(sample_count = 10, sample_size = 1)]
fn sqlite_cold_open_500_idle_conversations(bencher: divan::Bencher<'_, '_>) {
    bencher
        .with_inputs(|| {
            let rt = build_current_thread_runtime();
            let temp = seed_idle_conversations_disk("cold-open-500", 500);
            (rt, temp)
        })
        .bench_values(|(rt, temp)| {
            let _enter = rt.enter();
            let storage: Arc<dyn Storage> =
                Arc::new(SqliteStorage::open_file(temp.path()).expect("reopen wal sqlite"));
            let clock = Arc::new(pcode_backend_core::SimClock::new(10_000));
            let session = pcode_durable_engine::Session::open(
                storage,
                pcode_durable_engine::SessionOptions {
                    clock,
                    read_only: false,
                    document_retention_ms: 600_000,
                    default_persist_within_ms: 500,
                },
            )
            .expect("cold open session");
            (rt, temp, session)
        });
}
