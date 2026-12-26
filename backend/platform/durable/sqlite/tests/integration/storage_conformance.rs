#![expect(
    clippy::missing_assert_message,
    clippy::expect_used,
    reason = "migrated conformance assertions are self-describing by surrounding test steps"
)]

use pcode_delta::{JsonObject, NonEmptyPath, Op, Segment};
use pcode_durable_core::{
    CommitOutcome, ConversationDocPolicy, ConversationId, ConversationOwner, ConversationParent,
    ConversationQuery, ConversationRecord, DocumentAddress, DocumentContent, DocumentCreate,
    DocumentId, DocumentPoint, DocumentQuery, DocumentScope, DocumentScopeKey, EntryId, EntryQuery,
    EntryRecord, ModelMessage, ROOT_CONVERSATION_ID, RewindableForkPolicy, ScanOrder, Seq, Storage,
    StorageRefusal, StorageWrite, SubmissionId, SubmissionQuery, SubmissionRecord,
    SubmissionStatus, TaskEnvelopeState, TaskId, TaskQuery, TaskRecord, TaskStatus,
};
use pcode_durable_sqlite::SqliteStorage;
use serde_json::json;
use std::collections::BTreeMap;
use std::sync::Arc;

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

fn commit_ok(storage: &dyn Storage, batches: &[&[StorageWrite]]) -> Vec<(usize, Seq)> {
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
    let empty_batch: &[StorageWrite] = &[];
    let empty_res = storage.commit(&[empty_batch], &mut |i, s| receipts.push((i, s)));
    assert_eq!(
        empty_res,
        Ok(CommitOutcome::Refused {
            stored: 0,
            refused: StorageRefusal::EmptyBatch
        })
    );
    assert_eq!(receipts, []);

    let c1 = ConversationRecord {
        id: ROOT_CONVERSATION_ID,
        parent: None,
        owner: None,
        root_conversation_id: None,
    };
    let c2 = ConversationRecord {
        id: id_conv(2),
        parent: None,
        owner: Some(ConversationOwner {
            conversation_id: ROOT_CONVERSATION_ID,
            task_id: id_task(10),
        }),
        root_conversation_id: None,
    };
    let mut prefix_receipts = Vec::new();
    let b0 = [StorageWrite::Conversation { value: c1.clone() }];
    let b1 = [StorageWrite::Conversation { value: c1.clone() }];
    let b2 = [StorageWrite::Conversation { value: c2 }];
    let outcome = storage.commit(
        &[b0.as_slice(), b1.as_slice(), b2.as_slice()],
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

fn assistant_text(text: &str) -> ModelMessage {
    serde_json::from_value(json!({
        "role": "assistant",
        "content": [{ "type": "text", "text": text }]
    }))
    .expect("valid assistant ModelMessage")
}

fn assert_entries_and_cursor_scans(storage: &dyn Storage) {
    let e1 = EntryRecord {
        id: id_entry(1),
        conversation_id: ROOT_CONVERSATION_ID,
        kind: "sys.user".to_owned(),
        model: Some(vec![ModelMessage::user_text("hi")]),
        data: None,
        head: None,
        edits: Vec::new(),
        by_task_id: None,
    };
    let e2 = EntryRecord {
        id: id_entry(2),
        conversation_id: ROOT_CONVERSATION_ID,
        kind: "sys.assistant".to_owned(),
        model: Some(vec![assistant_text("hello")]),
        data: None,
        head: None,
        edits: Vec::new(),
        by_task_id: Some(id_task(1)),
    };
    let e3 = EntryRecord {
        id: id_entry(3),
        conversation_id: ROOT_CONVERSATION_ID,
        kind: "sys.user".to_owned(),
        model: Some(vec![ModelMessage::user_text("next")]),
        data: None,
        head: None,
        edits: Vec::new(),
        by_task_id: None,
    };
    let eb0 = [StorageWrite::Entry { value: e1.clone() }];
    let eb1 = [
        StorageWrite::Entry { value: e2.clone() },
        StorageWrite::Entry { value: e3.clone() },
    ];
    let r = commit_ok(storage, &[eb0.as_slice(), eb1.as_slice()]);
    assert!(r.first().zip(r.get(1)).is_some_and(|(a, b)| b.1 > a.1));

    let dup_batch = [StorageWrite::Entry { value: e1.clone() }];
    let dup = storage.commit(&[dup_batch.as_slice()], &mut |_, _| {});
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
        kind: "sys.agent".to_owned(),
        key: None,
        scope: rewind_scope,
    };
    let create_batch = [StorageWrite::DocumentCreate {
        record: doc_create,
        content: DocumentContent::Base {
            version: 1,
            value: json_obj(&json!({ "model": "v1", "log": "a" })),
        },
    }];
    let r_create = commit_ok(storage, &[create_batch.as_slice()]);
    let seq1 = r_create.first().map(|(_, seq)| *seq)?;
    let Ok(lp) = Segment::key("log").map(NonEmptyPath::single) else {
        return None;
    };
    let Ok(mp) = Segment::key("model").map(NonEmptyPath::single) else {
        return None;
    };

    let delta_batch = [StorageWrite::DocumentChange {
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
        rev_idx: None,
        prune_prior_revisions: false,
    }];
    let r_delta = commit_ok(storage, &[delta_batch.as_slice()]);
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
        root_conversation_id: None,
    };
    let copy_create = DocumentCreate {
        id: id_doc(2),
        kind: "sys.agent".to_owned(),
        key: None,
        scope: DocumentScope::Conversation {
            conversation_id: id_conv(2),
            policy: ConversationDocPolicy::Rewindable {
                fork: RewindableForkPolicy::AsOf,
            },
        },
    };
    let copy_batch = [
        StorageWrite::Conversation { value: child_conv },
        StorageWrite::DocumentCopy {
            record: copy_create,
            source_id: id_doc(1),
            at: DocumentPoint::At(seq1),
        },
    ];
    commit_ok(storage, &[copy_batch.as_slice()]);
    let copied = storage.get_document(id_doc(2), DocumentPoint::Current);
    assert!(matches!(
        copied,
        Ok(Some(ref d))
            if d.value == json_obj(&json!({ "model": "v1", "log": "a" })) && d.deltas_since_base == 0
    ));

    let retire_batch = [StorageWrite::DocumentRetire { id: id_doc(1) }];
    commit_ok(storage, &[retire_batch.as_slice()]);
    let after_retire = storage.commit(&[retire_batch.as_slice()], &mut |_, _| {});
    assert_eq!(
        after_retire,
        Ok(CommitOutcome::Refused {
            stored: 0,
            refused: StorageRefusal::DocumentRetired { id: id_doc(1) }
        })
    );

    let reincarnate = DocumentCreate {
        id: id_doc(3),
        kind: "sys.agent".to_owned(),
        key: None,
        scope: DocumentScope::Conversation {
            conversation_id: ROOT_CONVERSATION_ID,
            policy: ConversationDocPolicy::Rewindable {
                fork: RewindableForkPolicy::AsOf,
            },
        },
    };
    let reincarnate_batch = [StorageWrite::DocumentCreate {
        record: reincarnate,
        content: DocumentContent::Base {
            version: 1,
            value: json_obj(&json!({ "model": "v3", "log": "" })),
        },
    }];
    commit_ok(storage, &[reincarnate_batch.as_slice()]);
    let addr = DocumentAddress::try_new(
        "sys.agent",
        DocumentScopeKey::Conversation(ROOT_CONVERSATION_ID),
        None,
    )
    .expect("valid document address");
    assert!(matches!(
        storage.find_document_by_address(&addr, DocumentPoint::Current),
        Ok(Some(ref d)) if d.record.id == id_doc(3)
    ));
    assert!(matches!(
        storage.query_documents(&DocumentQuery {
            scope: DocumentScopeKey::Conversation(ROOT_CONVERSATION_ID),
            at: DocumentPoint::Current,
            kind: Some("sys.agent".to_owned()),
        }),
        Ok(ref items) if items.len() == 1
    ));
}

fn assert_tasks_submissions_and_counters(storage: &dyn Storage) {
    let task = TaskRecord {
        id: id_task(1),
        conversation_id: ROOT_CONVERSATION_ID,
        kind: "sys.generation".to_owned(),
        version: 3,
        input: json!({}),
        envelope: TaskEnvelopeState::Pending {
            checkpoint: json!({"phase": "prepare"}),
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
    let sub = SubmissionRecord {
        id: id_sub(1),
        conversation_id: ROOT_CONVERSATION_ID,
        request_id: Some("req-1".to_owned()),
        kind: "input".to_owned(),
        status: SubmissionStatus::Queued,
        data: json!({"content": "hello"}),
    };
    let task_sub_batch = [
        StorageWrite::Task {
            value: task.clone(),
        },
        StorageWrite::Submission { value: sub.clone() },
    ];
    commit_ok(storage, &[task_sub_batch.as_slice()]);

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
    let dup_req_batch = [StorageWrite::Submission { value: dup_req }];
    assert_eq!(
        storage.commit(&[dup_req_batch.as_slice()], &mut |_, _| {}),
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
fn sqlite_storage_passes_full_conformance_suite() {
    let opened = SqliteStorage::open_in_memory();
    assert!(opened.is_ok());
    if let Ok(storage) = opened {
        run_storage_conformance(&storage);
    }
}
