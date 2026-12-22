//! Shared Storage Conformance Suite verifying storage contract invariants across backends.
//! Both `MemoryStorage` and `SqliteStorage` must pass the exact same assertions with zero special cases.

use pcode_backend_infra::SqliteStorage;
use pcode_delta::{JsonObject, NonEmptyPath, Op, Segment};
use pcode_session::{
    CommitOutcome, ConversationDocPolicy, ConversationId, ConversationOwner, ConversationParent,
    ConversationQuery, ConversationRecord, DocumentAddress, DocumentContent, DocumentCreate,
    DocumentId, DocumentPoint, DocumentQuery, DocumentScope, DocumentScopeKey, EntryId, EntryQuery,
    EntryRecord, LatestForkPolicy, MemoryStorage, ROOT_CONVERSATION_ID, RewindableForkPolicy,
    ScanOrder, Seq, Storage, StorageRefusal, StorageWrite, SubmissionId, SubmissionQuery,
    SubmissionRecord, SubmissionStatus, TaskId, TaskQuery, TaskRecord, TaskStatus,
};
use serde_json::json;

fn id_conv(raw: u64) -> ConversationId {
    ConversationId::new(raw).unwrap_or(ROOT_CONVERSATION_ID)
}

fn id_entry(raw: u64) -> EntryId {
    EntryId::new(raw).unwrap_or_else(|| EntryId::new(1).unwrap_or_else(|| unreachable!()))
}

fn id_doc(raw: u64) -> DocumentId {
    DocumentId::new(raw).unwrap_or_else(|| DocumentId::new(1).unwrap_or_else(|| unreachable!()))
}

fn id_task(raw: u64) -> TaskId {
    TaskId::new(raw).unwrap_or_else(|| TaskId::new(1).unwrap_or_else(|| unreachable!()))
}

fn id_sub(raw: u64) -> SubmissionId {
    SubmissionId::new(raw).unwrap_or_else(|| SubmissionId::new(1).unwrap_or_else(|| unreachable!()))
}

fn json_obj(val: &serde_json::Value) -> JsonObject {
    val.as_object().cloned().unwrap_or_default()
}

fn commit_ok(storage: &dyn Storage, batches: &[Vec<StorageWrite>]) -> Vec<(usize, Seq)> {
    let mut receipts = Vec::new();
    let res = storage.commit(batches, &mut |idx, seq| receipts.push((idx, seq)));
    assert_eq!(
        res,
        Ok(CommitOutcome::Stored {
            stored: batches.len()
        })
    );
    assert_eq!(receipts.len(), batches.len());
    receipts
}

fn assert_prefix_atomic_multi_batch_and_id_immutability(storage: &dyn Storage) {
    let mut receipts = Vec::new();
    let empty_res = storage.commit(&[Vec::new()], &mut |i, s| receipts.push((i, s)));
    assert_eq!(
        empty_res,
        Ok(CommitOutcome::Refused {
            stored: 0,
            refused: StorageRefusal::EmptyBatch
        })
    );
    assert!(receipts.is_empty());

    let c1 = ConversationRecord {
        id: ROOT_CONVERSATION_ID,
        parent: None,
        owner: None,
    };
    let c2 = ConversationRecord {
        id: id_conv(2),
        parent: None,
        owner: Some(ConversationOwner {
            conversation_id: ROOT_CONVERSATION_ID,
            task_id: id_task(10),
        }),
    };
    let mut prefix_receipts = Vec::new();
    let outcome = storage.commit(
        &[
            vec![StorageWrite::Conversation { value: c1.clone() }],
            vec![StorageWrite::Conversation { value: c1.clone() }],
            vec![StorageWrite::Conversation { value: c2 }],
        ],
        &mut |idx, seq| prefix_receipts.push((idx, seq)),
    );
    assert_eq!(
        outcome,
        Ok(CommitOutcome::Refused {
            stored: 1,
            refused: StorageRefusal::DuplicateConversationId {
                id: ROOT_CONVERSATION_ID
            }
        })
    );
    assert_eq!(prefix_receipts.len(), 1);
    assert_eq!(storage.get_conversation(ROOT_CONVERSATION_ID), Ok(Some(c1)));
    assert_eq!(storage.get_conversation(id_conv(2)), Ok(None));
}

fn assert_entries_and_cursor_scans(storage: &dyn Storage) {
    let e1 = EntryRecord {
        id: id_entry(1),
        conversation_id: ROOT_CONVERSATION_ID,
        kind: "pcode.user".to_owned(),
        model: Some(vec![json!({"role": "user", "content": "hi"})]),
        data: None,
        head: None,
        edits: Vec::new(),
        by_task_id: None,
    };
    let e2 = EntryRecord {
        id: id_entry(2),
        conversation_id: ROOT_CONVERSATION_ID,
        kind: "pcode.assistant".to_owned(),
        model: Some(vec![json!({"role": "assistant", "content": "hello"})]),
        data: None,
        head: None,
        edits: Vec::new(),
        by_task_id: Some(id_task(1)),
    };
    let e3 = EntryRecord {
        id: id_entry(3),
        conversation_id: ROOT_CONVERSATION_ID,
        kind: "pcode.user".to_owned(),
        model: Some(vec![json!({"role": "user", "content": "next"})]),
        data: None,
        head: None,
        edits: Vec::new(),
        by_task_id: None,
    };
    let r = commit_ok(
        storage,
        &[
            vec![StorageWrite::Entry { value: e1.clone() }],
            vec![
                StorageWrite::Entry { value: e2.clone() },
                StorageWrite::Entry { value: e3.clone() },
            ],
        ],
    );
    assert!(r.first().zip(r.get(1)).is_some_and(|(a, b)| b.1 > a.1));

    let dup = storage.commit(
        &[vec![StorageWrite::Entry { value: e1.clone() }]],
        &mut |_, _| {},
    );
    assert_eq!(
        dup,
        Ok(CommitOutcome::Refused {
            stored: 0,
            refused: StorageRefusal::DuplicateEntryId { id: id_entry(1) }
        })
    );

    let desc_page1 = storage.scan_entries(
        &EntryQuery {
            conversation_id: ROOT_CONVERSATION_ID,
            min_entry_id: None,
            max_entry_id: None,
            order: ScanOrder::Descending,
        },
        2,
        None,
    );
    assert!(desc_page1.is_ok());
    if let Ok(p1) = desc_page1 {
        assert_eq!(p1.items, vec![e3, e2]);
        assert!(p1.next.is_some());
        let desc_page2 = storage.scan_entries(
            &EntryQuery {
                conversation_id: ROOT_CONVERSATION_ID,
                min_entry_id: None,
                max_entry_id: None,
                order: ScanOrder::Descending,
            },
            2,
            p1.next,
        );
        if let Ok(p2) = desc_page2 {
            assert_eq!(p2.items, vec![e1]);
            assert_eq!(p2.next, None);
        }
    }
}

fn assert_documents_delta_and_as_of_copy(storage: &dyn Storage) -> Option<Seq> {
    let rewind_scope = DocumentScope::Conversation {
        conversation_id: ROOT_CONVERSATION_ID,
        policy: ConversationDocPolicy::Rewindable {
            fork: RewindableForkPolicy::AsOf,
        },
    };
    let doc_create = DocumentCreate {
        id: id_doc(1),
        kind: "pcode.agent".to_owned(),
        key: None,
        scope: rewind_scope,
    };
    let r_create = commit_ok(
        storage,
        &[vec![StorageWrite::DocumentCreate {
            record: doc_create,
            content: DocumentContent::Base {
                version: 1,
                value: json_obj(&json!({ "model": "v1", "log": "a" })),
            },
        }]],
    );
    let seq1 = r_create.first().map(|(_, seq)| *seq)?;
    let Ok(lp) = Segment::key("log").map(NonEmptyPath::single) else {
        return None;
    };
    let Ok(mp) = Segment::key("model").map(NonEmptyPath::single) else {
        return None;
    };

    let r_delta = commit_ok(
        storage,
        &[vec![StorageWrite::DocumentChange {
            id: id_doc(1),
            content: DocumentContent::Delta {
                version: 1,
                ops: vec![
                    Op::AppendString {
                        path: lp,
                        text: "b".to_owned(),
                    },
                    Op::Set {
                        path: mp,
                        value: json!("v2"),
                    },
                ],
            },
        }]],
    );
    assert!(r_delta.first().is_some_and(|(_, s)| *s > seq1));

    let cur = storage.get_document(id_doc(1), DocumentPoint::Current);
    assert!(matches!(
        cur,
        Ok(Some(ref d))
            if d.value == json_obj(&json!({ "model": "v2", "log": "ab" })) && d.deltas_since_base == 1
    ));

    let hist = storage.get_document(id_doc(1), DocumentPoint::At(seq1));
    assert!(matches!(
        hist,
        Ok(Some(ref d)) if d.value == json_obj(&json!({ "model": "v1", "log": "a" }))
    ));
    Some(seq1)
}

fn assert_documents_copy_retire_and_reincarnate(storage: &dyn Storage, seq1: Seq) {
    let child_conv = ConversationRecord {
        id: id_conv(2),
        parent: Some(ConversationParent {
            conversation_id: ROOT_CONVERSATION_ID,
            at: id_entry(1),
        }),
        owner: None,
    };
    let copy_create = DocumentCreate {
        id: id_doc(2),
        kind: "pcode.agent".to_owned(),
        key: None,
        scope: DocumentScope::Conversation {
            conversation_id: id_conv(2),
            policy: ConversationDocPolicy::Rewindable {
                fork: RewindableForkPolicy::AsOf,
            },
        },
    };
    commit_ok(
        storage,
        &[vec![
            StorageWrite::Conversation { value: child_conv },
            StorageWrite::DocumentCopy {
                record: copy_create,
                source_id: id_doc(1),
                at: DocumentPoint::At(seq1),
            },
        ]],
    );
    let copied = storage.get_document(id_doc(2), DocumentPoint::Current);
    assert!(matches!(
        copied,
        Ok(Some(ref d))
            if d.value == json_obj(&json!({ "model": "v1", "log": "a" })) && d.deltas_since_base == 0
    ));

    commit_ok(
        storage,
        &[vec![StorageWrite::DocumentRetire { id: id_doc(1) }]],
    );
    let after_retire = storage.commit(
        &[vec![StorageWrite::DocumentRetire { id: id_doc(1) }]],
        &mut |_, _| {},
    );
    assert_eq!(
        after_retire,
        Ok(CommitOutcome::Refused {
            stored: 0,
            refused: StorageRefusal::DocumentRetired { id: id_doc(1) }
        })
    );

    let reincarnate = DocumentCreate {
        id: id_doc(3),
        kind: "pcode.agent".to_owned(),
        key: None,
        scope: DocumentScope::Conversation {
            conversation_id: ROOT_CONVERSATION_ID,
            policy: ConversationDocPolicy::Rewindable {
                fork: RewindableForkPolicy::AsOf,
            },
        },
    };
    commit_ok(
        storage,
        &[vec![StorageWrite::DocumentCreate {
            record: reincarnate,
            content: DocumentContent::Base {
                version: 1,
                value: json_obj(&json!({ "model": "v3", "log": "" })),
            },
        }]],
    );
    let addr = DocumentAddress {
        kind: "pcode.agent".to_owned(),
        scope: DocumentScopeKey::Conversation(ROOT_CONVERSATION_ID),
        key: None,
    };
    assert!(matches!(
        storage.find_document_by_address(&addr, DocumentPoint::Current),
        Ok(Some(ref d)) if d.record.id == id_doc(3)
    ));
    assert!(matches!(
        storage.query_documents(&DocumentQuery {
            scope: DocumentScopeKey::Conversation(ROOT_CONVERSATION_ID),
            at: DocumentPoint::Current,
            kind: Some("pcode.agent".to_owned()),
        }),
        Ok(ref items) if items.len() == 1
    ));
}

fn assert_tasks_submissions_and_counters(storage: &dyn Storage) {
    let task = TaskRecord {
        id: id_task(1),
        conversation_id: ROOT_CONVERSATION_ID,
        kind: "pcode.generation".to_owned(),
        version: 3,
        input: json!({}),
        status: TaskStatus::Pending,
        state_data: json!({"phase": "prepare"}),
        owner_task_id: None,
        background: false,
        abort_requested: false,
        restarts: 0,
        started_at: None,
        ended_at: None,
    };
    let sub = SubmissionRecord {
        id: id_sub(1),
        conversation_id: ROOT_CONVERSATION_ID,
        request_id: Some("req-1".to_owned()),
        kind: "input".to_owned(),
        status: SubmissionStatus::Queued,
        data: json!({"content": "hello"}),
    };
    commit_ok(
        storage,
        &[vec![
            StorageWrite::Task {
                value: task.clone(),
            },
            StorageWrite::Submission { value: sub.clone() },
        ]],
    );

    assert_eq!(storage.get_task(id_task(1)), Ok(Some(task)));
    assert_eq!(storage.get_submission(id_sub(1)), Ok(Some(sub.clone())));
    assert_eq!(
        storage.get_submission_by_request_id(ROOT_CONVERSATION_ID, "req-1"),
        Ok(Some(sub))
    );

    let dup_req = SubmissionRecord {
        id: id_sub(2),
        conversation_id: ROOT_CONVERSATION_ID,
        request_id: Some("req-1".to_owned()),
        kind: "input".to_owned(),
        status: SubmissionStatus::Queued,
        data: json!({"content": "dup"}),
    };
    assert_eq!(
        storage.commit(
            &[vec![StorageWrite::Submission { value: dup_req }]],
            &mut |_, _| {},
        ),
        Ok(CommitOutcome::Refused {
            stored: 0,
            refused: StorageRefusal::DuplicateRequestId {
                conversation_id: ROOT_CONVERSATION_ID,
                request_id: "req-1".to_owned(),
            }
        })
    );

    assert!(matches!(
        storage.scan_tasks(
            &TaskQuery {
                conversation_id: Some(ROOT_CONVERSATION_ID),
                status: Some(TaskStatus::Pending),
                ..TaskQuery::default()
            },
            10,
            None,
        ),
        Ok(ref p) if p.items.len() == 1
    ));
    assert!(matches!(
        storage.scan_submissions(
            &SubmissionQuery {
                conversation_id: Some(ROOT_CONVERSATION_ID),
                status: Some(SubmissionStatus::Queued),
                ..SubmissionQuery::default()
            },
            10,
            None,
        ),
        Ok(ref p) if p.items.len() == 1
    ));
    assert!(matches!(
        storage.scan_conversations(&ConversationQuery::default(), 10, None),
        Ok(ref p) if p.items.len() == 2
    ));

    let counters = storage.next_counters();
    assert!(counters.is_ok());
    if let Ok(c) = counters {
        assert!(c.last_seq >= 6);
        assert_eq!(c.last_conversation_id, 2);
        assert_eq!(c.last_entry_id, 3);
        assert_eq!(c.last_document_id, 3);
        assert_eq!(c.last_task_id, 1);
        assert_eq!(c.last_submission_id, 1);
    }
    let _policy = ConversationDocPolicy::Latest {
        fork: LatestForkPolicy::Initial,
    };
}

fn run_storage_conformance(storage: &dyn Storage) {
    assert_prefix_atomic_multi_batch_and_id_immutability(storage);
    assert_entries_and_cursor_scans(storage);
    let seq1 = assert_documents_delta_and_as_of_copy(storage);
    assert!(seq1.is_some());
    if let Some(s1) = seq1 {
        assert_documents_copy_retire_and_reincarnate(storage, s1);
    }
    assert_tasks_submissions_and_counters(storage);
}

#[test]
fn memory_storage_passes_full_conformance_suite() {
    let storage = MemoryStorage::new();
    run_storage_conformance(&storage);
}

#[test]
fn sqlite_storage_passes_full_conformance_suite() {
    let opened = SqliteStorage::open_in_memory();
    assert!(opened.is_ok());
    if let Ok(storage) = opened {
        run_storage_conformance(&storage);
    }
}
