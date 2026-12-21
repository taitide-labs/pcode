//! Deterministic in-memory Storage implementation conforming to the full storage contract.

use pcode_delta::{JsonObject, JsonValue, apply};
use std::collections::BTreeMap;
use std::sync::Mutex;

use crate::{
    CommitOutcome, ConversationId, ConversationQuery, ConversationRecord, Cursor, DocumentAddress,
    DocumentContent, DocumentCreate, DocumentId, DocumentPoint, DocumentQuery, DocumentRecord,
    EntryId, EntryQuery, EntryRecord, Page, ScanOrder, Seq, Storage, StorageCounters, StorageError,
    StorageRefusal, StorageWrite, StoredDocument, SubmissionId, SubmissionQuery, SubmissionRecord,
    TaskId, TaskQuery, TaskRecord,
};

#[derive(Debug, Clone)]
struct StoredDocLog {
    record: DocumentRecord,
    revisions: Vec<(Seq, DocumentContent)>,
}

#[derive(Debug, Default, Clone)]
struct MemoryState {
    last_seq: u64,
    conversations: BTreeMap<ConversationId, ConversationRecord>,
    entries: BTreeMap<EntryId, (Seq, EntryRecord)>,
    tasks: BTreeMap<TaskId, TaskRecord>,
    submissions: BTreeMap<SubmissionId, SubmissionRecord>,
    submission_req_index: BTreeMap<(ConversationId, String), SubmissionId>,
    docs: BTreeMap<DocumentId, StoredDocLog>,
    live_addresses: BTreeMap<DocumentAddress, DocumentId>,
}

/// In-memory [`Storage`] backend suitable for fast unit, property, and simulation tests.
#[derive(Debug, Default)]
pub struct MemoryStorage {
    state: Mutex<MemoryState>,
}

impl MemoryStorage {
    /// Creates an empty in-memory storage instance.
    #[must_use]
    pub fn new() -> Self {
        Self {
            state: Mutex::new(MemoryState::default()),
        }
    }

    fn lock_state(&self) -> Result<std::sync::MutexGuard<'_, MemoryState>, StorageError> {
        self.state.lock().map_err(|_| StorageError::Backend {
            detail: "in-memory storage mutex poisoned".to_owned(),
        })
    }
}

fn lock_err(detail: &str) -> StorageError {
    StorageError::Corrupted {
        detail: detail.to_owned(),
    }
}

fn materialize_revisions(
    record: &DocumentRecord,
    revisions: &[(Seq, DocumentContent)],
    at: DocumentPoint,
) -> Result<Option<StoredDocument>, StorageError> {
    if let DocumentPoint::At(target) = at
        && target < record.created_at
    {
        return Ok(None);
    }

    let cutoff_len = match at {
        DocumentPoint::Current => revisions.len(),
        DocumentPoint::At(target) => revisions.partition_point(|(seq, _)| *seq <= target),
    };
    let Some(slice) = revisions.get(..cutoff_len) else {
        return Ok(None);
    };
    if slice.is_empty() {
        return Ok(None);
    }

    let Some(base_idx) = slice
        .iter()
        .rposition(|(_, c)| matches!(c, DocumentContent::Base { .. }))
    else {
        return Err(lock_err("stored document missing base checkpoint"));
    };
    let Some((_, DocumentContent::Base { version, value })) = slice.get(base_idx) else {
        return Err(lock_err("stored document base index invalid"));
    };

    let mut current = JsonValue::Object(value.clone());
    let mut current_version = *version;
    let mut deltas_since_base = 0usize;

    if let Some(tail) = slice.get(base_idx.saturating_add(1)..) {
        for (_, content) in tail {
            match content {
                DocumentContent::Base { version, value } => {
                    current = JsonValue::Object(value.clone());
                    current_version = *version;
                    deltas_since_base = 0;
                }
                DocumentContent::Delta { version, ops } => {
                    current = apply(Some(current), ops).map_err(|err| StorageError::Corrupted {
                        detail: err.to_string(),
                    })?;
                    current_version = *version;
                    deltas_since_base = deltas_since_base.saturating_add(1);
                }
            }
        }
    }

    let JsonValue::Object(obj) = current else {
        return Err(lock_err("materialized document root is not a JSON object"));
    };
    Ok(Some(StoredDocument {
        record: record.clone(),
        version: current_version,
        value: obj,
        deltas_since_base,
    }))
}

fn validate_delta_on_doc(
    log: &StoredDocLog,
    content: &DocumentContent,
) -> Result<(), StorageRefusal> {
    match content {
        DocumentContent::Base { .. } => Ok(()),
        DocumentContent::Delta { ops, .. } => {
            let current =
                materialize_revisions(&log.record, &log.revisions, DocumentPoint::Current)
                    .map_err(|err| StorageRefusal::InvalidReference {
                        detail: err.to_string(),
                    })?;
            let Some(stored) = current else {
                return Err(StorageRefusal::DocumentNotFound { id: log.record.id });
            };
            let next = apply(Some(JsonValue::Object(stored.value)), ops)?;
            if !next.is_object() {
                return Err(StorageRefusal::InvalidReference {
                    detail: "document delta must produce a JSON object".to_owned(),
                });
            }
            Ok(())
        }
    }
}

fn apply_doc_create(
    state: &mut MemoryState,
    seq: Seq,
    record: &DocumentCreate,
    content: &DocumentContent,
) -> Result<(), StorageRefusal> {
    if state.docs.contains_key(&record.id) {
        return Err(StorageRefusal::DuplicateDocumentId { id: record.id });
    }
    let addr = record.address();
    if state.live_addresses.contains_key(&addr) {
        return Err(StorageRefusal::DuplicateDocumentAddress {
            kind: record.kind.clone(),
        });
    }
    if !matches!(content, DocumentContent::Base { .. }) {
        return Err(StorageRefusal::InvalidReference {
            detail: "document creation requires a base checkpoint".to_owned(),
        });
    }
    let doc_record = DocumentRecord {
        id: record.id,
        kind: record.kind.clone(),
        key: record.key.clone(),
        scope: record.scope.clone(),
        created_at: seq,
        retired_at: None,
    };
    state.docs.insert(
        record.id,
        StoredDocLog {
            record: doc_record,
            revisions: vec![(seq, content.clone())],
        },
    );
    state.live_addresses.insert(addr, record.id);
    Ok(())
}

fn apply_doc_copy(
    state: &mut MemoryState,
    seq: Seq,
    record: &DocumentCreate,
    source_id: DocumentId,
    at: DocumentPoint,
) -> Result<(), StorageRefusal> {
    if state.docs.contains_key(&record.id) {
        return Err(StorageRefusal::DuplicateDocumentId { id: record.id });
    }
    let addr = record.address();
    if state.live_addresses.contains_key(&addr) {
        return Err(StorageRefusal::DuplicateDocumentAddress {
            kind: record.kind.clone(),
        });
    }
    let Some(source_log) = state.docs.get(&source_id) else {
        return Err(StorageRefusal::CopySourceNotFound { source_id });
    };
    let materialized = materialize_revisions(&source_log.record, &source_log.revisions, at)
        .map_err(|err| StorageRefusal::InvalidReference {
            detail: err.to_string(),
        })?;
    let Some(stored) = materialized else {
        return Err(StorageRefusal::CopySourceNotFound { source_id });
    };
    let base_content = DocumentContent::Base {
        version: stored.version,
        value: stored.value,
    };
    apply_doc_create(state, seq, record, &base_content)
}

fn apply_doc_change(
    state: &mut MemoryState,
    seq: Seq,
    id: DocumentId,
    content: &DocumentContent,
) -> Result<(), StorageRefusal> {
    let Some(log) = state.docs.get_mut(&id) else {
        return Err(StorageRefusal::DocumentNotFound { id });
    };
    if log.record.retired_at.is_some() {
        return Err(StorageRefusal::DocumentRetired { id });
    }
    validate_delta_on_doc(log, content)?;
    let keep_history = matches!(
        log.record.scope,
        crate::DocumentScope::Conversation { policy, .. } if policy.is_rewindable()
    );
    if !keep_history && matches!(content, DocumentContent::Base { .. }) {
        log.revisions.clear();
    }
    log.revisions.push((seq, content.clone()));
    Ok(())
}

fn apply_doc_retire(
    state: &mut MemoryState,
    seq: Seq,
    id: DocumentId,
) -> Result<(), StorageRefusal> {
    let Some(log) = state.docs.get_mut(&id) else {
        return Err(StorageRefusal::DocumentNotFound { id });
    };
    if log.record.retired_at.is_some() {
        return Err(StorageRefusal::DocumentRetired { id });
    }
    let addr = log.record.address();
    log.record.retired_at = Some(seq);
    let _removed = state.live_addresses.remove(&addr);
    Ok(())
}

fn apply_submission(
    state: &mut MemoryState,
    value: &SubmissionRecord,
) -> Result<(), StorageRefusal> {
    if let Some(ref req_id) = value.request_id {
        let key = (value.conversation_id, req_id.clone());
        if let Some(existing_id) = state.submission_req_index.get(&key)
            && *existing_id != value.id
        {
            return Err(StorageRefusal::DuplicateRequestId {
                conversation_id: value.conversation_id,
                request_id: req_id.clone(),
            });
        }
    }
    if let Some(prev) = state.submissions.get(&value.id)
        && let Some(ref old_req) = prev.request_id
    {
        let _removed = state
            .submission_req_index
            .remove(&(prev.conversation_id, old_req.clone()));
    }
    if let Some(ref req_id) = value.request_id {
        state
            .submission_req_index
            .insert((value.conversation_id, req_id.clone()), value.id);
    }
    state.submissions.insert(value.id, value.clone());
    Ok(())
}

fn apply_write(
    state: &mut MemoryState,
    seq: Seq,
    write: &StorageWrite,
) -> Result<(), StorageRefusal> {
    match write {
        StorageWrite::Conversation { value } => {
            if state.conversations.contains_key(&value.id) {
                return Err(StorageRefusal::DuplicateConversationId { id: value.id });
            }
            if let Some(ref parent) = value.parent
                && !state.conversations.contains_key(&parent.conversation_id)
            {
                return Err(StorageRefusal::InvalidReference {
                    detail: format!(
                        "parent conversation {} does not exist",
                        parent.conversation_id.get()
                    ),
                });
            }
            state.conversations.insert(value.id, value.clone());
            Ok(())
        }
        StorageWrite::Entry { value } => {
            if state.entries.contains_key(&value.id) {
                return Err(StorageRefusal::DuplicateEntryId { id: value.id });
            }
            if !state.conversations.contains_key(&value.conversation_id) {
                return Err(StorageRefusal::InvalidReference {
                    detail: format!(
                        "entry conversation {} does not exist",
                        value.conversation_id.get()
                    ),
                });
            }
            state.entries.insert(value.id, (seq, value.clone()));
            Ok(())
        }
        StorageWrite::Task { value } => {
            state.tasks.insert(value.id, value.clone());
            Ok(())
        }
        StorageWrite::Submission { value } => apply_submission(state, value),
        StorageWrite::DocumentCreate { record, content } => {
            apply_doc_create(state, seq, record, content)
        }
        StorageWrite::DocumentCopy {
            record,
            source_id,
            at,
        } => apply_doc_copy(state, seq, record, *source_id, *at),
        StorageWrite::DocumentChange { id, content } => apply_doc_change(state, seq, *id, content),
        StorageWrite::DocumentRetire { id } => apply_doc_retire(state, seq, *id),
    }
}

fn apply_batch(
    state: &MemoryState,
    batch: &[StorageWrite],
) -> Result<(MemoryState, Seq), StorageRefusal> {
    if batch.is_empty() {
        return Err(StorageRefusal::EmptyBatch);
    }
    let next_raw = state.last_seq.saturating_add(1);
    let Some(seq) = Seq::new(next_raw) else {
        return Err(StorageRefusal::InvalidReference {
            detail: "sequence number overflow".to_owned(),
        });
    };
    let mut staged = state.clone();
    staged.last_seq = next_raw;
    for write in batch {
        apply_write(&mut staged, seq, write)?;
    }
    Ok((staged, seq))
}

fn paginate<T, F>(
    mut matched: Vec<T>,
    order: ScanOrder,
    limit: usize,
    cursor: Option<Cursor>,
    id_of: F,
) -> Page<T>
where
    F: Fn(&T) -> u64,
{
    if limit == 0 {
        return Page {
            items: Vec::new(),
            next: None,
        };
    }
    if matches!(order, ScanOrder::Descending) {
        matched.reverse();
    }
    let filtered: Vec<T> = matched
        .into_iter()
        .filter(|item| match (order, cursor) {
            (_, None) => true,
            (ScanOrder::Ascending, Some(c)) => id_of(item) > c.0,
            (ScanOrder::Descending, Some(c)) => id_of(item) < c.0,
        })
        .collect();
    let has_more = filtered.len() > limit;
    let items: Vec<T> = filtered.into_iter().take(limit).collect();
    let next = if has_more {
        items.last().map(|item| Cursor(id_of(item)))
    } else {
        None
    };
    Page { items, next }
}

fn is_active_at(record: &DocumentRecord, at: DocumentPoint) -> bool {
    match at {
        DocumentPoint::Current => record.retired_at.is_none(),
        DocumentPoint::At(seq) => {
            record.created_at <= seq && record.retired_at.is_none_or(|ret| seq < ret)
        }
    }
}

impl Storage for MemoryStorage {
    fn commit(
        &self,
        batches: &[Vec<StorageWrite>],
        receive: &mut dyn FnMut(usize, Seq),
    ) -> Result<CommitOutcome, StorageError> {
        let mut receipts = Vec::new();
        let mut refusal = None;
        {
            let mut guard = self.lock_state()?;
            for (idx, batch) in batches.iter().enumerate() {
                match apply_batch(&guard, batch) {
                    Ok((next_state, seq)) => {
                        *guard = next_state;
                        receipts.push((idx, seq));
                    }
                    Err(err) => {
                        refusal = Some(err);
                        break;
                    }
                }
            }
        }
        for (idx, seq) in &receipts {
            receive(*idx, *seq);
        }
        match refusal {
            None => Ok(CommitOutcome::Stored {
                stored: receipts.len(),
            }),
            Some(refused) => Ok(CommitOutcome::Refused {
                stored: receipts.len(),
                refused,
            }),
        }
    }

    fn get_conversation(
        &self,
        id: ConversationId,
    ) -> Result<Option<ConversationRecord>, StorageError> {
        let guard = self.lock_state()?;
        Ok(guard.conversations.get(&id).cloned())
    }

    fn scan_conversations(
        &self,
        query: &ConversationQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Result<Page<ConversationRecord>, StorageError> {
        let guard = self.lock_state()?;
        let matched: Vec<ConversationRecord> = guard
            .conversations
            .values()
            .filter(|conv| {
                let conv_ok = query
                    .owner_conversation_id
                    .is_none_or(|oc| conv.owner.as_ref().is_some_and(|o| o.conversation_id == oc));
                let task_ok = query.owner_task_id.is_none_or(|owner_task| {
                    conv.owner.as_ref().is_some_and(|o| o.task_id == owner_task)
                });
                conv_ok && task_ok
            })
            .cloned()
            .collect();
        Ok(paginate(matched, query.order, limit, cursor, |c| {
            c.id.get()
        }))
    }

    fn get_entry(&self, id: EntryId) -> Result<Option<EntryRecord>, StorageError> {
        let guard = self.lock_state()?;
        Ok(guard.entries.get(&id).map(|(_, entry)| entry.clone()))
    }

    fn get_entry_seq(&self, id: EntryId) -> Result<Option<Seq>, StorageError> {
        let guard = self.lock_state()?;
        Ok(guard.entries.get(&id).map(|(seq, _)| *seq))
    }

    fn scan_entries(
        &self,
        query: &EntryQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Result<Page<EntryRecord>, StorageError> {
        let guard = self.lock_state()?;
        let matched: Vec<EntryRecord> = guard
            .entries
            .values()
            .filter(|(_, entry)| {
                entry.conversation_id == query.conversation_id
                    && query.min_entry_id.is_none_or(|min| entry.id >= min)
                    && query.max_entry_id.is_none_or(|max| entry.id <= max)
            })
            .map(|(_, entry)| entry.clone())
            .collect();
        Ok(paginate(matched, query.order, limit, cursor, |e| {
            e.id.get()
        }))
    }

    fn get_task(&self, id: TaskId) -> Result<Option<TaskRecord>, StorageError> {
        let guard = self.lock_state()?;
        Ok(guard.tasks.get(&id).cloned())
    }

    fn scan_tasks(
        &self,
        query: &TaskQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Result<Page<TaskRecord>, StorageError> {
        let guard = self.lock_state()?;
        let matched: Vec<TaskRecord> = guard
            .tasks
            .values()
            .filter(|task| {
                query
                    .conversation_id
                    .is_none_or(|cid| task.conversation_id == cid)
                    && query.kind.as_ref().is_none_or(|k| task.kind == *k)
                    && query.status.is_none_or(|s| task.status == s)
                    && query
                        .abort_requested
                        .is_none_or(|a| task.abort_requested == a)
                    && query.background.is_none_or(|b| task.background == b)
            })
            .cloned()
            .collect();
        Ok(paginate(matched, query.order, limit, cursor, |t| {
            t.id.get()
        }))
    }

    fn get_submission(&self, id: SubmissionId) -> Result<Option<SubmissionRecord>, StorageError> {
        let guard = self.lock_state()?;
        Ok(guard.submissions.get(&id).cloned())
    }

    fn get_submission_by_request_id(
        &self,
        conversation_id: ConversationId,
        request_id: &str,
    ) -> Result<Option<SubmissionRecord>, StorageError> {
        let guard = self.lock_state()?;
        let Some(sub_id) = guard
            .submission_req_index
            .get(&(conversation_id, request_id.to_owned()))
        else {
            return Ok(None);
        };
        Ok(guard.submissions.get(sub_id).cloned())
    }

    fn scan_submissions(
        &self,
        query: &SubmissionQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Result<Page<SubmissionRecord>, StorageError> {
        let guard = self.lock_state()?;
        let matched: Vec<SubmissionRecord> = guard
            .submissions
            .values()
            .filter(|sub| {
                query
                    .conversation_id
                    .is_none_or(|cid| sub.conversation_id == cid)
                    && query.status.is_none_or(|s| sub.status == s)
            })
            .cloned()
            .collect();
        Ok(paginate(matched, query.order, limit, cursor, |s| {
            s.id.get()
        }))
    }

    fn get_document(
        &self,
        id: DocumentId,
        at: DocumentPoint,
    ) -> Result<Option<StoredDocument>, StorageError> {
        let guard = self.lock_state()?;
        let Some(log) = guard.docs.get(&id) else {
            return Ok(None);
        };
        materialize_revisions(&log.record, &log.revisions, at)
    }

    fn find_document_by_address(
        &self,
        address: &DocumentAddress,
        at: DocumentPoint,
    ) -> Result<Option<StoredDocument>, StorageError> {
        let guard = self.lock_state()?;
        match at {
            DocumentPoint::Current => {
                let Some(id) = guard.live_addresses.get(address) else {
                    return Ok(None);
                };
                let Some(log) = guard.docs.get(id) else {
                    return Ok(None);
                };
                materialize_revisions(&log.record, &log.revisions, at)
            }
            DocumentPoint::At(_) => {
                let found = guard
                    .docs
                    .values()
                    .find(|log| log.record.address() == *address && is_active_at(&log.record, at));
                match found {
                    Some(log) => materialize_revisions(&log.record, &log.revisions, at),
                    None => Ok(None),
                }
            }
        }
    }

    fn query_documents(&self, query: &DocumentQuery) -> Result<Vec<StoredDocument>, StorageError> {
        let guard = self.lock_state()?;
        let mut out = Vec::new();
        for log in guard.docs.values() {
            if log.record.scope.key() != query.scope {
                continue;
            }
            if let Some(ref kind) = query.kind
                && log.record.kind != *kind
            {
                continue;
            }
            if !is_active_at(&log.record, query.at) {
                continue;
            }
            if let Some(doc) = materialize_revisions(&log.record, &log.revisions, query.at)? {
                out.push(doc);
            }
        }
        Ok(out)
    }

    fn next_counters(&self) -> Result<StorageCounters, StorageError> {
        let guard = self.lock_state()?;
        Ok(StorageCounters {
            last_seq: guard.last_seq,
            last_conversation_id: guard
                .conversations
                .keys()
                .next_back()
                .map_or(0, |id| id.get()),
            last_entry_id: guard.entries.keys().next_back().map_or(0, |id| id.get()),
            last_task_id: guard.tasks.keys().next_back().map_or(0, |id| id.get()),
            last_submission_id: guard
                .submissions
                .keys()
                .next_back()
                .map_or(0, |id| id.get()),
            last_document_id: guard.docs.keys().next_back().map_or(0, |id| id.get()),
        })
    }
}

/// Ensures [`JsonObject`] stays imported cleanly if needed by callers.
const _: Option<JsonObject> = None;
