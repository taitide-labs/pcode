use pcode_delta::{JsonValue, apply};
use pcode_durable_core::{
    ConversationRecord, DocumentContent, DocumentCreate, DocumentId, DocumentPoint, DocumentScope,
    EntryRecord, Seq, StorageError, StorageRefusal, StorageWrite, SubmissionRecord, TaskRecord,
};
use rusqlite::{Connection, OptionalExtension, Savepoint, TransactionBehavior, params};

use super::queries;
use crate::schema::{db_err, decode_sub_id, encode_json, from_sql_u64, to_sql_i64};

enum WriteFailure {
    Refusal(StorageRefusal),
    Fatal(StorageError),
}

impl From<StorageError> for WriteFailure {
    fn from(value: StorageError) -> Self {
        Self::Fatal(value)
    }
}

impl From<StorageRefusal> for WriteFailure {
    fn from(value: StorageRefusal) -> Self {
        Self::Refusal(value)
    }
}

pub(super) struct BatchCommitResult {
    pub(super) receipts: Vec<(usize, Seq)>,
    pub(super) refusal: Option<StorageRefusal>,
}

pub(super) fn commit_batches(
    conn: &mut Connection,
    batches: &[Vec<StorageWrite>],
) -> Result<BatchCommitResult, StorageError> {
    let mut tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(db_err)?;

    let last_seq_raw: i64 = {
        let mut stmt = tx
            .prepare_cached("SELECT value FROM meta WHERE key = 'last_seq'")
            .map_err(db_err)?;
        stmt.query_row([], |r| r.get(0)).map_err(db_err)?
    };
    let mut last_seq = from_sql_u64(last_seq_raw)?;
    let mut receipts = Vec::with_capacity(batches.len());
    let mut refusal = None;

    for (idx, batch) in batches.iter().enumerate() {
        if batch.is_empty() {
            refusal = Some(StorageRefusal::EmptyBatch);
            break;
        }
        let Some(next_raw) = last_seq.checked_add(1) else {
            refusal = Some(StorageRefusal::InvalidReference {
                detail: "sequence number overflow".to_owned(),
            });
            break;
        };
        let Some(seq) = Seq::new(next_raw) else {
            refusal = Some(StorageRefusal::InvalidReference {
                detail: "sequence number overflow".to_owned(),
            });
            break;
        };

        let sp = tx.savepoint().map_err(db_err)?;
        {
            let mut stmt = sp
                .prepare_cached("UPDATE meta SET value = ?1 WHERE key = 'last_seq'")
                .map_err(db_err)?;
            stmt.execute(params![to_sql_i64(next_raw)?])
                .map_err(db_err)?;
        }

        let mut batch_refusal = None;
        for write in batch {
            match apply_write_sql(&sp, seq, write) {
                Ok(()) => {}
                Err(WriteFailure::Refusal(err)) => {
                    batch_refusal = Some(err);
                    break;
                }
                Err(WriteFailure::Fatal(err)) => return Err(err),
            }
        }

        if let Some(err) = batch_refusal {
            drop(sp);
            refusal = Some(err);
            break;
        }
        sp.commit().map_err(db_err)?;
        last_seq = next_raw;
        receipts.push((idx, seq));
    }

    tx.commit().map_err(db_err)?;
    Ok(BatchCommitResult { receipts, refusal })
}

fn row_exists(sp: &Savepoint<'_>, sql: &str, id: u64) -> Result<bool, WriteFailure> {
    let mut stmt = sp.prepare_cached(sql).map_err(db_err)?;
    let exists: Option<i64> = stmt
        .query_row(params![to_sql_i64(id)?], |r| r.get(0))
        .optional()
        .map_err(db_err)?;
    Ok(exists.is_some())
}

fn apply_conversation(sp: &Savepoint<'_>, value: &ConversationRecord) -> Result<(), WriteFailure> {
    if row_exists(
        sp,
        "SELECT 1 FROM conversations WHERE id = ?1",
        value.id.get(),
    )? {
        return Err(StorageRefusal::DuplicateConversationId { id: value.id }.into());
    }
    if let Some(ref parent) = value.parent
        && !row_exists(
            sp,
            "SELECT 1 FROM conversations WHERE id = ?1",
            parent.conversation_id.get(),
        )?
    {
        return Err(StorageRefusal::InvalidReference {
            detail: format!(
                "parent conversation {} does not exist",
                parent.conversation_id.get()
            ),
        }
        .into());
    }
    let parent_conv = value
        .parent
        .as_ref()
        .map(|p| to_sql_i64(p.conversation_id.get()))
        .transpose()?;
    let parent_at = value
        .parent
        .as_ref()
        .map(|p| to_sql_i64(p.at.get()))
        .transpose()?;
    let owner_conv = value
        .owner
        .as_ref()
        .map(|o| to_sql_i64(o.conversation_id.get()))
        .transpose()?;
    let owner_task = value
        .owner
        .as_ref()
        .map(|o| to_sql_i64(o.task_id.get()))
        .transpose()?;

    let mut stmt = sp
        .prepare_cached(
            "INSERT INTO conversations (id, parent_conv_id, parent_at, owner_conv_id, owner_task_id)
         VALUES (?1, ?2, ?3, ?4, ?5)",
        )
        .map_err(db_err)?;
    stmt.execute(params![
        to_sql_i64(value.id.get())?,
        parent_conv,
        parent_at,
        owner_conv,
        owner_task,
    ])
    .map_err(db_err)?;
    Ok(())
}

fn apply_entry(sp: &Savepoint<'_>, seq: Seq, value: &EntryRecord) -> Result<(), WriteFailure> {
    if row_exists(sp, "SELECT 1 FROM entries WHERE id = ?1", value.id.get())? {
        return Err(StorageRefusal::DuplicateEntryId { id: value.id }.into());
    }
    if !row_exists(
        sp,
        "SELECT 1 FROM conversations WHERE id = ?1",
        value.conversation_id.get(),
    )? {
        return Err(StorageRefusal::InvalidReference {
            detail: format!(
                "entry conversation {} does not exist",
                value.conversation_id.get()
            ),
        }
        .into());
    }
    let model_json = value.model.as_ref().map(encode_json).transpose()?;
    let data_json = value.data.as_ref().map(encode_json).transpose()?;
    let head = value.head.map(|h| to_sql_i64(h.get())).transpose()?;
    let edits_owned = if value.edits.is_empty() {
        None
    } else {
        Some(encode_json(&value.edits)?)
    };
    let edits_json = edits_owned.as_deref().unwrap_or("[]");
    let by_task = value.by_task_id.map(|t| to_sql_i64(t.get())).transpose()?;

    let mut stmt = sp
        .prepare_cached(
            "INSERT INTO entries (id, seq, conversation_id, kind, model_json, data_json, head, edits_json, by_task_id)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
        )
        .map_err(db_err)?;
    stmt.execute(params![
        to_sql_i64(value.id.get())?,
        to_sql_i64(seq.get())?,
        to_sql_i64(value.conversation_id.get())?,
        value.kind,
        model_json,
        data_json,
        head,
        edits_json,
        by_task,
    ])
    .map_err(db_err)?;
    Ok(())
}

fn apply_task(sp: &Savepoint<'_>, value: &TaskRecord) -> Result<(), WriteFailure> {
    let status_json = encode_json(&value.status)?;
    let input_json = encode_json(&value.input)?;
    let state_data_json = encode_json(&value.state_data)?;
    let owner_task = value
        .owner_task_id
        .map(|t| to_sql_i64(t.get()))
        .transpose()?;
    let started_at = value.started_at.map(to_sql_i64).transpose()?;
    let ended_at = value.ended_at.map(to_sql_i64).transpose()?;

    let mut stmt = sp
        .prepare_cached(
            "INSERT OR REPLACE INTO tasks (
            id, conversation_id, kind, version, input_json, status, state_data_json,
            owner_task_id, background, abort_requested, restarts, started_at, ended_at
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
        )
        .map_err(db_err)?;
    stmt.execute(params![
        to_sql_i64(value.id.get())?,
        to_sql_i64(value.conversation_id.get())?,
        value.kind,
        i64::from(value.version),
        input_json,
        status_json,
        state_data_json,
        owner_task,
        i64::from(value.background),
        i64::from(value.abort_requested),
        i64::from(value.restarts),
        started_at,
        ended_at,
    ])
    .map_err(db_err)?;
    Ok(())
}

fn apply_submission(sp: &Savepoint<'_>, value: &SubmissionRecord) -> Result<(), WriteFailure> {
    if let Some(ref req_id) = value.request_id {
        let mut stmt = sp
            .prepare_cached(
                "SELECT id FROM submissions WHERE conversation_id = ?1 AND request_id = ?2",
            )
            .map_err(db_err)?;
        let existing: Option<i64> = stmt
            .query_row(
                params![to_sql_i64(value.conversation_id.get())?, req_id],
                |r| r.get(0),
            )
            .optional()
            .map_err(db_err)?;
        if let Some(existing_raw) = existing {
            let existing_id = decode_sub_id(existing_raw)?;
            if existing_id != value.id {
                return Err(StorageRefusal::DuplicateRequestId {
                    conversation_id: value.conversation_id,
                    request_id: req_id.clone(),
                }
                .into());
            }
        }
    }
    let status_json = encode_json(&value.status)?;
    let data_json = encode_json(&value.data)?;
    let mut stmt = sp
        .prepare_cached(
            "INSERT OR REPLACE INTO submissions (id, conversation_id, request_id, kind, status, data_json)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        )
        .map_err(db_err)?;
    stmt.execute(params![
        to_sql_i64(value.id.get())?,
        to_sql_i64(value.conversation_id.get())?,
        value.request_id,
        value.kind,
        status_json,
        data_json,
    ])
    .map_err(db_err)?;
    Ok(())
}

fn live_doc_exists_at_addr(
    sp: &Savepoint<'_>,
    record: &DocumentCreate,
) -> Result<bool, WriteFailure> {
    let scope_key_json = encode_json(&record.scope.key())?;
    let exists: Option<i64> = if let Some(doc_key) = &record.key {
        let mut stmt = sp
            .prepare_cached(
                "SELECT 1 FROM documents
                 WHERE kind = ?1 AND scope_key_json = ?2 AND doc_key = ?3 AND retired_at IS NULL",
            )
            .map_err(db_err)?;
        stmt.query_row(params![record.kind, scope_key_json, doc_key], |r| r.get(0))
            .optional()
            .map_err(db_err)?
    } else {
        let mut stmt = sp
            .prepare_cached(
                "SELECT 1 FROM documents
                 WHERE kind = ?1 AND scope_key_json = ?2 AND doc_key IS NULL AND retired_at IS NULL",
            )
            .map_err(db_err)?;
        stmt.query_row(params![record.kind, scope_key_json], |r| r.get(0))
            .optional()
            .map_err(db_err)?
    };
    Ok(exists.is_some())
}

fn apply_doc_create(
    sp: &Savepoint<'_>,
    seq: Seq,
    record: &DocumentCreate,
    content: &DocumentContent,
) -> Result<(), WriteFailure> {
    if row_exists(sp, "SELECT 1 FROM documents WHERE id = ?1", record.id.get())? {
        return Err(StorageRefusal::DuplicateDocumentId { id: record.id }.into());
    }
    if live_doc_exists_at_addr(sp, record)? {
        return Err(StorageRefusal::DuplicateDocumentAddress {
            kind: record.kind.clone(),
        }
        .into());
    }
    if !matches!(content, DocumentContent::Base { .. }) {
        return Err(StorageRefusal::InvalidReference {
            detail: "document creation requires a base checkpoint".to_owned(),
        }
        .into());
    }
    let scope_json = encode_json(&record.scope)?;
    let scope_key_json = encode_json(&record.scope.key())?;
    let content_json = encode_json(content)?;
    let id_sql = to_sql_i64(record.id.get())?;
    let seq_sql = to_sql_i64(seq.get())?;

    {
        let mut stmt = sp
            .prepare_cached(
                "INSERT INTO documents (id, kind, doc_key, scope_json, scope_key_json, created_at, retired_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, NULL)",
            )
            .map_err(db_err)?;
        stmt.execute(params![
            id_sql,
            record.kind,
            record.key,
            scope_json,
            scope_key_json,
            seq_sql,
        ])
        .map_err(db_err)?;
    }
    {
        let mut stmt = sp
            .prepare_cached(
                "INSERT INTO document_revisions (doc_id, rev_idx, seq, is_base, content_json)
         VALUES (?1, 0, ?2, 1, ?3)",
            )
            .map_err(db_err)?;
        stmt.execute(params![id_sql, seq_sql, content_json])
            .map_err(db_err)?;
    }
    Ok(())
}

fn apply_doc_copy(
    sp: &Savepoint<'_>,
    seq: Seq,
    record: &DocumentCreate,
    source_id: DocumentId,
    at: DocumentPoint,
) -> Result<(), WriteFailure> {
    if row_exists(sp, "SELECT 1 FROM documents WHERE id = ?1", record.id.get())? {
        return Err(StorageRefusal::DuplicateDocumentId { id: record.id }.into());
    }
    if live_doc_exists_at_addr(sp, record)? {
        return Err(StorageRefusal::DuplicateDocumentAddress {
            kind: record.kind.clone(),
        }
        .into());
    }
    let Some(source) = queries::get_document(sp, source_id, at)? else {
        return Err(StorageRefusal::CopySourceNotFound { source_id }.into());
    };
    let base = DocumentContent::Base {
        version: source.version,
        value: source.value,
    };
    apply_doc_create(sp, seq, record, &base)
}

fn apply_doc_change(
    sp: &Savepoint<'_>,
    seq: Seq,
    id: DocumentId,
    content: &DocumentContent,
) -> Result<(), WriteFailure> {
    let Some(current) = queries::get_document(sp, id, DocumentPoint::Current)? else {
        return Err(StorageRefusal::DocumentNotFound { id }.into());
    };
    if current.record.retired_at.is_some() {
        return Err(StorageRefusal::DocumentRetired { id }.into());
    }
    if let DocumentContent::Delta { ops, .. } = content {
        let next =
            apply(Some(JsonValue::Object(current.value)), ops).map_err(StorageRefusal::from)?;
        if !next.is_object() {
            return Err(StorageRefusal::InvalidReference {
                detail: "document delta must produce a JSON object".to_owned(),
            }
            .into());
        }
    }

    let id_sql = to_sql_i64(id.get())?;
    let keep_history = matches!(
        current.record.scope,
        DocumentScope::Conversation { policy, .. } if policy.is_rewindable()
    );
    if !keep_history && matches!(content, DocumentContent::Base { .. }) {
        let mut stmt = sp
            .prepare_cached("DELETE FROM document_revisions WHERE doc_id = ?1")
            .map_err(db_err)?;
        stmt.execute(params![id_sql]).map_err(db_err)?;
    }
    let next_rev: i64 = {
        let mut stmt = sp
            .prepare_cached(
                "SELECT COALESCE(MAX(rev_idx) + 1, 0) FROM document_revisions WHERE doc_id = ?1",
            )
            .map_err(db_err)?;
        stmt.query_row(params![id_sql], |r| r.get(0))
            .map_err(db_err)?
    };
    let is_base: i64 = i64::from(matches!(content, DocumentContent::Base { .. }));
    {
        let mut stmt = sp
            .prepare_cached(
                "INSERT INTO document_revisions (doc_id, rev_idx, seq, is_base, content_json)
         VALUES (?1, ?2, ?3, ?4, ?5)",
            )
            .map_err(db_err)?;
        stmt.execute(params![
            id_sql,
            next_rev,
            to_sql_i64(seq.get())?,
            is_base,
            encode_json(content)?
        ])
        .map_err(db_err)?;
    }
    Ok(())
}

fn apply_doc_retire(sp: &Savepoint<'_>, seq: Seq, id: DocumentId) -> Result<(), WriteFailure> {
    let retired: Option<Option<i64>> = {
        let mut stmt = sp
            .prepare_cached("SELECT retired_at FROM documents WHERE id = ?1")
            .map_err(db_err)?;
        stmt.query_row(params![to_sql_i64(id.get())?], |r| r.get(0))
            .optional()
            .map_err(db_err)?
    };
    match retired {
        None => return Err(StorageRefusal::DocumentNotFound { id }.into()),
        Some(Some(_)) => return Err(StorageRefusal::DocumentRetired { id }.into()),
        Some(None) => {}
    }
    {
        let mut stmt = sp
            .prepare_cached("UPDATE documents SET retired_at = ?1 WHERE id = ?2")
            .map_err(db_err)?;
        stmt.execute(params![to_sql_i64(seq.get())?, to_sql_i64(id.get())?])
            .map_err(db_err)?;
    }
    Ok(())
}

fn apply_write_sql(sp: &Savepoint<'_>, seq: Seq, write: &StorageWrite) -> Result<(), WriteFailure> {
    match write {
        StorageWrite::Conversation { value } => apply_conversation(sp, value),
        StorageWrite::Entry { value } => apply_entry(sp, seq, value),
        StorageWrite::Task { value } => apply_task(sp, value),
        StorageWrite::Submission { value } => apply_submission(sp, value),
        StorageWrite::DocumentCreate { record, content } => {
            apply_doc_create(sp, seq, record, content)
        }
        StorageWrite::DocumentCopy {
            record,
            source_id,
            at,
        } => apply_doc_copy(sp, seq, record, *source_id, *at),
        StorageWrite::DocumentChange { id, content, .. } => apply_doc_change(sp, seq, *id, content),
        StorageWrite::DocumentRetire { id } => apply_doc_retire(sp, seq, *id),
    }
}
