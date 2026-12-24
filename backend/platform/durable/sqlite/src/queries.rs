use pcode_delta::{JsonValue, apply};
use pcode_durable_core::{
    ConversationId, ConversationOwner, ConversationParent, ConversationQuery, ConversationRecord,
    Cursor, DocumentAddress, DocumentContent, DocumentId, DocumentPoint, DocumentQuery,
    DocumentRecord, EntryId, EntryQuery, EntryRecord, Page, ScanOrder, Seq, StorageCounters,
    StorageError, StoredDocument, SubmissionId, SubmissionQuery, SubmissionRecord, TaskId,
    TaskQuery, TaskRecord,
};
use rusqlite::types::Value as SqlValue;
use rusqlite::{Connection, OptionalExtension, Row, params, params_from_iter};

use crate::schema::{
    corrupt_err, db_err, decode_conv_id, decode_doc_id, decode_entry_id, decode_json, decode_seq,
    decode_sub_id, decode_submission_status, decode_task_id, decode_task_status, encode_json,
    from_sql_u64, to_sql_i64,
};

fn build_page<T, F>(mut items: Vec<T>, limit: usize, id_of: F) -> Page<T>
where
    F: Fn(&T) -> u64,
{
    let has_more = items.len() > limit;
    if has_more {
        items.truncate(limit);
    }
    let next = if has_more {
        items.last().map(|item| Cursor(id_of(item)))
    } else {
        None
    };
    Page { items, next }
}

fn push_cursor_clause(
    clauses: &mut Vec<String>,
    bind: &mut Vec<SqlValue>,
    order: ScanOrder,
    cursor: Option<Cursor>,
) -> Result<(), StorageError> {
    if let Some(c) = cursor {
        let op = match order {
            ScanOrder::Ascending => ">",
            ScanOrder::Descending => "<",
        };
        bind.push(SqlValue::Integer(to_sql_i64(c.0)?));
        clauses.push(format!("id {op} ?{}", bind.len()));
    }
    Ok(())
}

fn order_sql(order: ScanOrder) -> &'static str {
    match order {
        ScanOrder::Ascending => "ASC",
        ScanOrder::Descending => "DESC",
    }
}

fn limit_plus_one_sql(limit: usize) -> i64 {
    let capped = limit.saturating_add(1);
    i64::try_from(capped).unwrap_or(i64::MAX)
}

fn row_to_conversation(row: &Row<'_>) -> Result<ConversationRecord, StorageError> {
    let id = decode_conv_id(row.get(0).map_err(db_err)?)?;
    let p_conv: Option<i64> = row.get(1).map_err(db_err)?;
    let p_at: Option<i64> = row.get(2).map_err(db_err)?;
    let o_conv: Option<i64> = row.get(3).map_err(db_err)?;
    let o_task: Option<i64> = row.get(4).map_err(db_err)?;

    let parent = match (p_conv, p_at) {
        (Some(c), Some(a)) => Some(ConversationParent {
            conversation_id: decode_conv_id(c)?,
            at: decode_entry_id(a)?,
        }),
        (None, None) => None,
        (Some(_), None) | (None, Some(_)) => {
            return Err(corrupt_err("partial parent columns in conversations"));
        }
    };
    let owner = match (o_conv, o_task) {
        (Some(c), Some(t)) => Some(ConversationOwner {
            conversation_id: decode_conv_id(c)?,
            task_id: decode_task_id(t)?,
        }),
        (None, None) => None,
        (Some(_), None) | (None, Some(_)) => {
            return Err(corrupt_err("partial owner columns in conversations"));
        }
    };
    Ok(ConversationRecord { id, parent, owner })
}

fn row_str<'a>(row: &'a Row<'_>, idx: usize) -> Result<&'a str, StorageError> {
    row.get_ref(idx).map_err(db_err)?.as_str().map_err(|err| {
        db_err(rusqlite::Error::FromSqlConversionFailure(
            idx,
            rusqlite::types::Type::Text,
            Box::new(err),
        ))
    })
}

fn row_opt_str<'a>(row: &'a Row<'_>, idx: usize) -> Result<Option<&'a str>, StorageError> {
    row.get_ref(idx)
        .map_err(db_err)?
        .as_str_or_null()
        .map_err(|err| {
            db_err(rusqlite::Error::FromSqlConversionFailure(
                idx,
                rusqlite::types::Type::Text,
                Box::new(err),
            ))
        })
}

pub(super) fn get_conversation(
    conn: &Connection,
    id: ConversationId,
) -> Result<Option<ConversationRecord>, StorageError> {
    let mut stmt = conn
        .prepare_cached(
            "SELECT id, parent_conv_id, parent_at, owner_conv_id, owner_task_id
             FROM conversations WHERE id = ?1",
        )
        .map_err(db_err)?;
    let mut rows = stmt.query(params![to_sql_i64(id.get())?]).map_err(db_err)?;
    match rows.next().map_err(db_err)? {
        Some(row) => Ok(Some(row_to_conversation(row)?)),
        None => Ok(None),
    }
}

pub(super) fn scan_conversations(
    conn: &Connection,
    query: &ConversationQuery,
    limit: usize,
    cursor: Option<Cursor>,
) -> Result<Page<ConversationRecord>, StorageError> {
    if limit == 0 {
        return Ok(Page {
            items: Vec::new(),
            next: None,
        });
    }
    let mut clauses = Vec::new();
    let mut bind = Vec::new();
    if let Some(oc) = query.owner_conversation_id {
        bind.push(SqlValue::Integer(to_sql_i64(oc.get())?));
        clauses.push(format!("owner_conv_id = ?{}", bind.len()));
    }
    if let Some(owner_task) = query.owner_task_id {
        bind.push(SqlValue::Integer(to_sql_i64(owner_task.get())?));
        clauses.push(format!("owner_task_id = ?{}", bind.len()));
    }
    push_cursor_clause(&mut clauses, &mut bind, query.order, cursor)?;
    bind.push(SqlValue::Integer(limit_plus_one_sql(limit)));
    let limit_idx = bind.len();
    let where_sql = if clauses.is_empty() {
        String::new()
    } else {
        format!("WHERE {}", clauses.join(" AND "))
    };
    let sql = format!(
        "SELECT id, parent_conv_id, parent_at, owner_conv_id, owner_task_id
         FROM conversations {where_sql} ORDER BY id {} LIMIT ?{limit_idx}",
        order_sql(query.order)
    );
    let mut stmt = conn.prepare_cached(&sql).map_err(db_err)?;
    let mut rows = stmt.query(params_from_iter(bind)).map_err(db_err)?;
    let mut items = Vec::with_capacity(limit.min(256));
    while let Some(row) = rows.next().map_err(db_err)? {
        items.push(row_to_conversation(row)?);
    }
    Ok(build_page(items, limit, |c| c.id.get()))
}

fn row_to_entry(row: &Row<'_>) -> Result<EntryRecord, StorageError> {
    let id = decode_entry_id(row.get(0).map_err(db_err)?)?;
    let conversation_id = decode_conv_id(row.get(1).map_err(db_err)?)?;
    let kind: String = row.get(2).map_err(db_err)?;
    let model_json = row_opt_str(row, 3)?;
    let data_json = row_opt_str(row, 4)?;
    let head_raw: Option<i64> = row.get(5).map_err(db_err)?;
    let edits_json = row_str(row, 6)?;
    let by_task_raw: Option<i64> = row.get(7).map_err(db_err)?;

    Ok(EntryRecord {
        id,
        conversation_id,
        kind,
        model: model_json.map(decode_json).transpose()?,
        data: data_json.map(decode_json).transpose()?,
        head: head_raw.map(decode_entry_id).transpose()?,
        edits: if edits_json == "[]" {
            Vec::new()
        } else {
            decode_json(edits_json)?
        },
        by_task_id: by_task_raw.map(decode_task_id).transpose()?,
    })
}

pub(super) fn get_entry(
    conn: &Connection,
    id: EntryId,
) -> Result<Option<EntryRecord>, StorageError> {
    let mut stmt = conn
        .prepare_cached(
            "SELECT id, conversation_id, kind, model_json, data_json, head, edits_json, by_task_id
             FROM entries WHERE id = ?1",
        )
        .map_err(db_err)?;
    let mut rows = stmt.query(params![to_sql_i64(id.get())?]).map_err(db_err)?;
    match rows.next().map_err(db_err)? {
        Some(row) => Ok(Some(row_to_entry(row)?)),
        None => Ok(None),
    }
}

pub(super) fn get_entry_seq(conn: &Connection, id: EntryId) -> Result<Option<Seq>, StorageError> {
    let mut stmt = conn
        .prepare_cached("SELECT seq FROM entries WHERE id = ?1")
        .map_err(db_err)?;
    let raw: Option<i64> = stmt
        .query_row(params![to_sql_i64(id.get())?], |r| r.get(0))
        .optional()
        .map_err(db_err)?;
    raw.map(decode_seq).transpose()
}

pub(super) fn scan_entries(
    conn: &Connection,
    query: &EntryQuery,
    limit: usize,
    cursor: Option<Cursor>,
) -> Result<Page<EntryRecord>, StorageError> {
    if limit == 0 {
        return Ok(Page {
            items: Vec::new(),
            next: None,
        });
    }
    let mut clauses = Vec::with_capacity(4);
    let mut bind = Vec::with_capacity(5);
    bind.push(SqlValue::Integer(to_sql_i64(query.conversation_id.get())?));
    clauses.push("conversation_id = ?1".to_owned());
    if let Some(min_id) = query.min_entry_id {
        bind.push(SqlValue::Integer(to_sql_i64(min_id.get())?));
        clauses.push(format!("id >= ?{}", bind.len()));
    }
    if let Some(max_id) = query.max_entry_id {
        bind.push(SqlValue::Integer(to_sql_i64(max_id.get())?));
        clauses.push(format!("id <= ?{}", bind.len()));
    }
    push_cursor_clause(&mut clauses, &mut bind, query.order, cursor)?;
    bind.push(SqlValue::Integer(limit_plus_one_sql(limit)));
    let limit_idx = bind.len();
    let sql = format!(
        "SELECT id, conversation_id, kind, model_json, data_json, head, edits_json, by_task_id
         FROM entries WHERE {} ORDER BY id {} LIMIT ?{limit_idx}",
        clauses.join(" AND "),
        order_sql(query.order)
    );
    let mut stmt = conn.prepare_cached(&sql).map_err(db_err)?;
    let mut rows = stmt.query(params_from_iter(bind)).map_err(db_err)?;
    let mut items = Vec::with_capacity(limit.min(256));
    while let Some(row) = rows.next().map_err(db_err)? {
        items.push(row_to_entry(row)?);
    }
    Ok(build_page(items, limit, |e| e.id.get()))
}

pub(super) fn latest_active_head(
    conn: &Connection,
    conversation_id: ConversationId,
) -> Result<Option<EntryId>, StorageError> {
    let mut stmt = conn
        .prepare_cached(
            "SELECT head FROM entries
             WHERE conversation_id = ?1 AND head IS NOT NULL
             ORDER BY id DESC
             LIMIT 1",
        )
        .map_err(db_err)?;
    let raw: Option<i64> = stmt
        .query_row(params![to_sql_i64(conversation_id.get())?], |r| r.get(0))
        .optional()
        .map_err(db_err)?;
    raw.map(decode_entry_id).transpose()
}

fn row_to_task(row: &Row<'_>) -> Result<TaskRecord, StorageError> {
    let id = decode_task_id(row.get(0).map_err(db_err)?)?;
    let conversation_id = decode_conv_id(row.get(1).map_err(db_err)?)?;
    let kind: String = row.get(2).map_err(db_err)?;
    let version_raw: i64 = row.get(3).map_err(db_err)?;
    let input_json = row_str(row, 4)?;
    let status_json = row_str(row, 5)?;
    let state_data_json = row_str(row, 6)?;
    let owner_task_raw: Option<i64> = row.get(7).map_err(db_err)?;
    let bg_raw: i64 = row.get(8).map_err(db_err)?;
    let abort_raw: i64 = row.get(9).map_err(db_err)?;
    let restarts_raw: i64 = row.get(10).map_err(db_err)?;
    let started_raw: Option<i64> = row.get(11).map_err(db_err)?;
    let ended_raw: Option<i64> = row.get(12).map_err(db_err)?;

    Ok(TaskRecord {
        id,
        conversation_id,
        kind,
        version: u32::try_from(version_raw)
            .map_err(|err| corrupt_err(format!("invalid task version: {err}")))?,
        input: decode_json(input_json)?,
        status: decode_task_status(status_json)?,
        state_data: decode_json(state_data_json)?,
        owner_task_id: owner_task_raw.map(decode_task_id).transpose()?,
        background: bg_raw != 0,
        abort_requested: abort_raw != 0,
        restarts: u32::try_from(restarts_raw)
            .map_err(|err| corrupt_err(format!("invalid task restarts: {err}")))?,
        started_at: started_raw.map(from_sql_u64).transpose()?,
        ended_at: ended_raw.map(from_sql_u64).transpose()?,
    })
}

pub(super) fn get_task(conn: &Connection, id: TaskId) -> Result<Option<TaskRecord>, StorageError> {
    let mut stmt = conn
        .prepare_cached(
            "SELECT id, conversation_id, kind, version, input_json, status, state_data_json,
                    owner_task_id, background, abort_requested, restarts, started_at, ended_at
             FROM tasks WHERE id = ?1",
        )
        .map_err(db_err)?;
    let mut rows = stmt.query(params![to_sql_i64(id.get())?]).map_err(db_err)?;
    match rows.next().map_err(db_err)? {
        Some(row) => Ok(Some(row_to_task(row)?)),
        None => Ok(None),
    }
}

pub(super) fn scan_tasks(
    conn: &Connection,
    query: &TaskQuery,
    limit: usize,
    cursor: Option<Cursor>,
) -> Result<Page<TaskRecord>, StorageError> {
    if limit == 0 {
        return Ok(Page {
            items: Vec::new(),
            next: None,
        });
    }
    let mut clauses = Vec::new();
    let mut bind = Vec::new();
    if let Some(cid) = query.conversation_id {
        bind.push(SqlValue::Integer(to_sql_i64(cid.get())?));
        clauses.push(format!("conversation_id = ?{}", bind.len()));
    }
    if let Some(ref kind) = query.kind {
        bind.push(SqlValue::Text(kind.clone()));
        clauses.push(format!("kind = ?{}", bind.len()));
    }
    if let Some(status) = query.status {
        bind.push(SqlValue::Text(status.as_str().to_owned()));
        clauses.push(format!("status = ?{}", bind.len()));
    }
    if query.exclude_terminal {
        clauses.push("status != 'terminal'".to_owned());
    }
    if let Some(abort) = query.abort_requested {
        bind.push(SqlValue::Integer(i64::from(abort)));
        clauses.push(format!("abort_requested = ?{}", bind.len()));
    }
    if let Some(bg) = query.background {
        bind.push(SqlValue::Integer(i64::from(bg)));
        clauses.push(format!("background = ?{}", bind.len()));
    }
    push_cursor_clause(&mut clauses, &mut bind, query.order, cursor)?;
    bind.push(SqlValue::Integer(limit_plus_one_sql(limit)));
    let limit_idx = bind.len();
    let where_sql = if clauses.is_empty() {
        String::new()
    } else {
        format!("WHERE {}", clauses.join(" AND "))
    };
    let sql = format!(
        "SELECT id, conversation_id, kind, version, input_json, status, state_data_json,
                owner_task_id, background, abort_requested, restarts, started_at, ended_at
         FROM tasks {where_sql} ORDER BY id {} LIMIT ?{limit_idx}",
        order_sql(query.order)
    );
    let mut stmt = conn.prepare_cached(&sql).map_err(db_err)?;
    let mut rows = stmt.query(params_from_iter(bind)).map_err(db_err)?;
    let mut items = Vec::with_capacity(limit.min(256));
    while let Some(row) = rows.next().map_err(db_err)? {
        items.push(row_to_task(row)?);
    }
    Ok(build_page(items, limit, |t| t.id.get()))
}

fn row_to_submission(row: &Row<'_>) -> Result<SubmissionRecord, StorageError> {
    let id = decode_sub_id(row.get(0).map_err(db_err)?)?;
    let conversation_id = decode_conv_id(row.get(1).map_err(db_err)?)?;
    let request_id: Option<String> = row.get(2).map_err(db_err)?;
    let kind: String = row.get(3).map_err(db_err)?;
    let status_json = row_str(row, 4)?;
    let data_json = row_str(row, 5)?;

    Ok(SubmissionRecord {
        id,
        conversation_id,
        request_id,
        kind,
        status: decode_submission_status(status_json)?,
        data: decode_json(data_json)?,
    })
}

pub(super) fn get_submission(
    conn: &Connection,
    id: SubmissionId,
) -> Result<Option<SubmissionRecord>, StorageError> {
    let mut stmt = conn
        .prepare_cached(
            "SELECT id, conversation_id, request_id, kind, status, data_json
             FROM submissions WHERE id = ?1",
        )
        .map_err(db_err)?;
    let mut rows = stmt.query(params![to_sql_i64(id.get())?]).map_err(db_err)?;
    match rows.next().map_err(db_err)? {
        Some(row) => Ok(Some(row_to_submission(row)?)),
        None => Ok(None),
    }
}

pub(super) fn get_submission_by_request_id(
    conn: &Connection,
    conversation_id: ConversationId,
    request_id: &str,
) -> Result<Option<SubmissionRecord>, StorageError> {
    let mut stmt = conn
        .prepare_cached(
            "SELECT id, conversation_id, request_id, kind, status, data_json
             FROM submissions WHERE conversation_id = ?1 AND request_id = ?2",
        )
        .map_err(db_err)?;
    let mut rows = stmt
        .query(params![to_sql_i64(conversation_id.get())?, request_id])
        .map_err(db_err)?;
    match rows.next().map_err(db_err)? {
        Some(row) => Ok(Some(row_to_submission(row)?)),
        None => Ok(None),
    }
}

pub(super) fn scan_submissions(
    conn: &Connection,
    query: &SubmissionQuery,
    limit: usize,
    cursor: Option<Cursor>,
) -> Result<Page<SubmissionRecord>, StorageError> {
    if limit == 0 {
        return Ok(Page {
            items: Vec::new(),
            next: None,
        });
    }
    let mut clauses = Vec::new();
    let mut bind = Vec::new();
    if let Some(cid) = query.conversation_id {
        bind.push(SqlValue::Integer(to_sql_i64(cid.get())?));
        clauses.push(format!("conversation_id = ?{}", bind.len()));
    }
    if let Some(status) = query.status {
        bind.push(SqlValue::Text(status.as_str().to_owned()));
        clauses.push(format!("status = ?{}", bind.len()));
    }
    push_cursor_clause(&mut clauses, &mut bind, query.order, cursor)?;
    bind.push(SqlValue::Integer(limit_plus_one_sql(limit)));
    let limit_idx = bind.len();
    let where_sql = if clauses.is_empty() {
        String::new()
    } else {
        format!("WHERE {}", clauses.join(" AND "))
    };
    let sql = format!(
        "SELECT id, conversation_id, request_id, kind, status, data_json
         FROM submissions {where_sql} ORDER BY id {} LIMIT ?{limit_idx}",
        order_sql(query.order)
    );
    let mut stmt = conn.prepare_cached(&sql).map_err(db_err)?;
    let mut rows = stmt.query(params_from_iter(bind)).map_err(db_err)?;
    let mut items = Vec::with_capacity(limit.min(256));
    while let Some(row) = rows.next().map_err(db_err)? {
        items.push(row_to_submission(row)?);
    }
    Ok(build_page(items, limit, |s| s.id.get()))
}

fn row_to_doc_record(row: &Row<'_>) -> Result<DocumentRecord, StorageError> {
    let id = decode_doc_id(row.get(0).map_err(db_err)?)?;
    let kind: String = row.get(1).map_err(db_err)?;
    let key: Option<String> = row.get(2).map_err(db_err)?;
    let scope_json = row_str(row, 3)?;
    let created_at = decode_seq(row.get(4).map_err(db_err)?)?;
    let retired_raw: Option<i64> = row.get(5).map_err(db_err)?;
    Ok(DocumentRecord {
        id,
        kind,
        key,
        scope: decode_json(scope_json)?,
        created_at,
        retired_at: retired_raw.map(decode_seq).transpose()?,
    })
}

fn materialize_doc_record(
    conn: &Connection,
    record: DocumentRecord,
    at: DocumentPoint,
) -> Result<Option<StoredDocument>, StorageError> {
    if let DocumentPoint::At(target) = at
        && target < record.created_at
    {
        return Ok(None);
    }

    let id_sql = to_sql_i64(record.id.get())?;
    let revisions: Vec<DocumentContent> = match at {
        DocumentPoint::Current => {
            let mut stmt = conn
                .prepare_cached(
                    "SELECT content_json FROM document_revisions
                     WHERE doc_id = ?1
                       AND rev_idx >= COALESCE(
                           (SELECT MAX(rev_idx) FROM document_revisions
                            WHERE doc_id = ?1 AND is_base = 1),
                           0
                       )
                     ORDER BY rev_idx ASC",
                )
                .map_err(db_err)?;
            let mut rows = stmt.query(params![id_sql]).map_err(db_err)?;
            let mut list = Vec::new();
            while let Some(row) = rows.next().map_err(db_err)? {
                list.push(decode_json(row_str(row, 0)?)?);
            }
            list
        }
        DocumentPoint::At(target) => {
            let target_sql = to_sql_i64(target.get())?;
            let mut stmt = conn
                .prepare_cached(
                    "SELECT content_json FROM document_revisions
                     WHERE doc_id = ?1
                       AND seq <= ?2
                       AND rev_idx >= COALESCE(
                           (SELECT MAX(rev_idx) FROM document_revisions
                            WHERE doc_id = ?1 AND is_base = 1 AND seq <= ?2),
                           0
                       )
                     ORDER BY rev_idx ASC",
                )
                .map_err(db_err)?;
            let mut rows = stmt.query(params![id_sql, target_sql]).map_err(db_err)?;
            let mut list = Vec::new();
            while let Some(row) = rows.next().map_err(db_err)? {
                list.push(decode_json(row_str(row, 0)?)?);
            }
            list
        }
    };

    let Some(base_idx) = revisions
        .iter()
        .rposition(|c| matches!(c, DocumentContent::Base { .. }))
    else {
        return Ok(None);
    };

    let mut iter = revisions.into_iter().skip(base_idx);
    let Some(DocumentContent::Base {
        version: mut current_version,
        value: base_obj,
    }) = iter.next()
    else {
        return Err(corrupt_err("invalid base revision index"));
    };

    let mut current = JsonValue::Object(base_obj);
    let mut deltas_since_base = 0usize;

    for content in iter {
        match content {
            DocumentContent::Base { version, value } => {
                current = JsonValue::Object(value);
                current_version = version;
                deltas_since_base = 0;
            }
            DocumentContent::Delta { version, ops } => {
                current = apply(Some(current), &ops).map_err(|err| corrupt_err(err.to_string()))?;
                current_version = version;
                deltas_since_base = deltas_since_base.saturating_add(1);
            }
        }
    }

    let JsonValue::Object(obj) = current else {
        return Err(corrupt_err("materialized document is not a JSON object"));
    };
    Ok(Some(StoredDocument {
        record,
        version: current_version,
        value: obj,
        deltas_since_base,
    }))
}

pub(super) fn get_document(
    conn: &Connection,
    id: DocumentId,
    at: DocumentPoint,
) -> Result<Option<StoredDocument>, StorageError> {
    let mut stmt = conn
        .prepare_cached(
            "SELECT id, kind, doc_key, scope_json, created_at, retired_at
             FROM documents WHERE id = ?1",
        )
        .map_err(db_err)?;
    let mut rows = stmt.query(params![to_sql_i64(id.get())?]).map_err(db_err)?;
    let Some(row) = rows.next().map_err(db_err)? else {
        return Ok(None);
    };
    let record = row_to_doc_record(row)?;
    materialize_doc_record(conn, record, at)
}

fn is_active_at(record: &DocumentRecord, at: DocumentPoint) -> bool {
    match at {
        DocumentPoint::Current => record.retired_at.is_none(),
        DocumentPoint::At(seq) => {
            record.created_at <= seq && record.retired_at.is_none_or(|ret| seq < ret)
        }
    }
}

pub(super) fn find_document_by_address(
    conn: &Connection,
    address: &DocumentAddress,
    at: DocumentPoint,
) -> Result<Option<StoredDocument>, StorageError> {
    let scope_key_json = encode_json(&address.scope)?;
    let mut records = Vec::new();
    if let Some(doc_key) = &address.key {
        let mut stmt = conn
            .prepare_cached(
                "SELECT id, kind, doc_key, scope_json, created_at, retired_at
                 FROM documents WHERE kind = ?1 AND scope_key_json = ?2 AND doc_key = ?3 ORDER BY id ASC",
            )
            .map_err(db_err)?;
        let mut rows = stmt
            .query(params![address.kind, scope_key_json, doc_key])
            .map_err(db_err)?;
        while let Some(row) = rows.next().map_err(db_err)? {
            records.push(row_to_doc_record(row)?);
        }
    } else {
        let mut stmt = conn
            .prepare_cached(
                "SELECT id, kind, doc_key, scope_json, created_at, retired_at
                 FROM documents WHERE kind = ?1 AND scope_key_json = ?2 AND doc_key IS NULL ORDER BY id ASC",
            )
            .map_err(db_err)?;
        let mut rows = stmt
            .query(params![address.kind, scope_key_json])
            .map_err(db_err)?;
        while let Some(row) = rows.next().map_err(db_err)? {
            records.push(row_to_doc_record(row)?);
        }
    }
    let found = records.into_iter().find(|rec| is_active_at(rec, at));
    match found {
        Some(record) => materialize_doc_record(conn, record, at),
        None => Ok(None),
    }
}

pub(super) fn query_documents(
    conn: &Connection,
    query: &DocumentQuery,
) -> Result<Vec<StoredDocument>, StorageError> {
    let scope_key_json = encode_json(&query.scope)?;
    let mut out = Vec::new();
    if let Some(ref kind) = query.kind {
        let mut stmt = conn
            .prepare_cached(
                "SELECT id, kind, doc_key, scope_json, created_at, retired_at
                 FROM documents WHERE scope_key_json = ?1 AND kind = ?2 ORDER BY id ASC",
            )
            .map_err(db_err)?;
        let mut rows = stmt.query(params![scope_key_json, kind]).map_err(db_err)?;
        while let Some(row) = rows.next().map_err(db_err)? {
            let record = row_to_doc_record(row)?;
            if is_active_at(&record, query.at)
                && let Some(doc) = materialize_doc_record(conn, record, query.at)?
            {
                out.push(doc);
            }
        }
    } else {
        let mut stmt = conn
            .prepare_cached(
                "SELECT id, kind, doc_key, scope_json, created_at, retired_at
                 FROM documents WHERE scope_key_json = ?1 ORDER BY id ASC",
            )
            .map_err(db_err)?;
        let mut rows = stmt.query(params![scope_key_json]).map_err(db_err)?;
        while let Some(row) = rows.next().map_err(db_err)? {
            let record = row_to_doc_record(row)?;
            if is_active_at(&record, query.at)
                && let Some(doc) = materialize_doc_record(conn, record, query.at)?
            {
                out.push(doc);
            }
        }
    }
    Ok(out)
}

fn max_id(conn: &Connection, sql: &str) -> Result<u64, StorageError> {
    let mut stmt = conn.prepare_cached(sql).map_err(db_err)?;
    let raw: i64 = stmt.query_row([], |r| r.get(0)).map_err(db_err)?;
    from_sql_u64(raw)
}

pub(super) fn next_counters(conn: &Connection) -> Result<StorageCounters, StorageError> {
    Ok(StorageCounters {
        last_seq: max_id(conn, "SELECT value FROM meta WHERE key = 'last_seq'")?,
        last_conversation_id: max_id(conn, "SELECT COALESCE(MAX(id), 0) FROM conversations")?,
        last_entry_id: max_id(conn, "SELECT COALESCE(MAX(id), 0) FROM entries")?,
        last_task_id: max_id(conn, "SELECT COALESCE(MAX(id), 0) FROM tasks")?,
        last_submission_id: max_id(conn, "SELECT COALESCE(MAX(id), 0) FROM submissions")?,
        last_document_id: max_id(conn, "SELECT COALESCE(MAX(id), 0) FROM documents")?,
    })
}
