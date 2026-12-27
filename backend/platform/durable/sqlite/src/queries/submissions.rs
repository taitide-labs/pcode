use pcode_durable_core::{
    ConversationId, Cursor, Page, StorageError, SubmissionId, SubmissionQuery, SubmissionRecord,
    SubmissionStatus,
};
use rusqlite::types::Value as SqlValue;
use rusqlite::{Connection, Row, params, params_from_iter};

use super::{build_page, limit_plus_one_sql, order_sql, push_cursor_clause, row_str};
use crate::schema::{
    db_err, decode_conv_id, decode_json, decode_sub_id, decode_submission_status, to_sql_i64,
};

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

pub(crate) fn get_submission(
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

pub(crate) fn get_submission_by_request_id(
    conn: &Connection,
    conversation_id: ConversationId,
    request_id: &str,
) -> Result<Option<SubmissionRecord>, StorageError> {
    let mut stmt = conn
        .prepare_cached(
            "SELECT id, conversation_id, request_id, kind, status, data_json
             FROM submissions
             WHERE conversation_id = ?1 AND request_id = ?2 AND request_id IS NOT NULL",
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

pub(crate) fn scan_submissions(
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
        match status {
            SubmissionStatus::Queued => {
                clauses.push("status IN ('queued', 'placed') AND status = 'queued'".to_owned());
            }
            SubmissionStatus::Placed => {
                clauses.push("status IN ('queued', 'placed') AND status = 'placed'".to_owned());
            }
            SubmissionStatus::Done | SubmissionStatus::Unanswered => {
                bind.push(SqlValue::Text(status.as_str().to_owned()));
                clauses.push(format!("status = ?{}", bind.len()));
            }
        }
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
