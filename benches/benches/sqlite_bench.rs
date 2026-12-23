#![expect(
    clippy::expect_used,
    reason = "benchmark setup fails loudly on invalid fixture"
)]

use pcode_delta::{JsonObject, NonEmptyPath, Op, Segment};
use pcode_durable_core::{
    ConversationDocPolicy, ConversationId, ConversationRecord, DocumentContent, DocumentCreate,
    DocumentId, DocumentPoint, DocumentScope, EntryId, EntryQuery, EntryRecord, LatestForkPolicy,
    ScanOrder, Storage, StorageWrite,
};
use pcode_durable_sqlite::SqliteStorage;
use serde_json::json;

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
            let init = vec![vec![StorageWrite::Conversation {
                value: ConversationRecord {
                    id: cid,
                    parent: None,
                    owner: None,
                },
            }]];
            let _outcome = storage.commit(&init, &mut |_, _| {}).expect("seed conv");
            let batches: Vec<Vec<StorageWrite>> = (0..batch_count)
                .map(|i| {
                    let eid = EntryId::new(u64::try_from(i + 2).expect("u64")).expect("eid");
                    vec![StorageWrite::Entry {
                        value: EntryRecord {
                            id: eid,
                            conversation_id: cid,
                            kind: "sys.user".to_owned(),
                            model: Some(vec![json!({ "role": "user", "content": "bench" })]),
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
            storage
                .commit(&batches, &mut |_, _| {})
                .expect("commit batch")
        });
}

#[divan::bench(args = [50, 200])]
fn sqlite_materialize_doc_after_revisions(bencher: divan::Bencher<'_, '_>, revisions: usize) {
    let cid = ConversationId::new(1).expect("cid");
    let did = DocumentId::new(2).expect("did");
    let storage = SqliteStorage::open_in_memory().expect("open sqlite");
    let mut initial = JsonObject::new();
    initial.insert("text".to_owned(), json!(""));
    let init = vec![vec![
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
    ]];
    let _outcome = storage.commit(&init, &mut |_, _| {}).expect("seed doc");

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
        let batch = vec![vec![StorageWrite::DocumentChange {
            id: did,
            content,
            rev_idx: None,
            prune_prior_revisions: false,
        }]];
        let _outcome = storage.commit(&batch, &mut |_, _| {}).expect("commit rev");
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
                model: Some(vec![json!({ "role": "user", "content": "msg" })]),
                data: None,
                head: None,
                edits: Vec::new(),
                by_task_id: None,
            },
        });
    }
    let _outcome = storage.commit(&[writes], &mut |_, _| {}).expect("seed");

    let query = EntryQuery {
        conversation_id: cid,
        min_entry_id: None,
        max_entry_id: None,
        order: ScanOrder::Descending,
    };
    bencher.bench(|| storage.scan_entries(&query, 20, None).expect("scan page"));
}
