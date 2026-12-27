mod documents;
mod records;
mod submissions;

use pcode_durable_core::{Cursor, Page, ScanOrder, StorageCounters, StorageError};
use rusqlite::types::Value as SqlValue;
use rusqlite::{Connection, Row};

use crate::schema::{db_err, from_sql_u64, to_sql_i64};

pub(super) use documents::{find_document_by_address, get_document, query_documents};
pub(super) use records::{
    earliest_sleeping_task_deadline, get_conversation, get_entry, get_entry_seq, get_task,
    latest_active_head, scan_conversations, scan_entries, scan_tasks,
};
pub(super) use submissions::{get_submission, get_submission_by_request_id, scan_submissions};

pub(super) fn build_page<T, F>(mut items: Vec<T>, limit: usize, id_of: F) -> Page<T>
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

pub(super) fn push_cursor_clause(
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

pub(super) const fn order_sql(order: ScanOrder) -> &'static str {
    match order {
        ScanOrder::Ascending => "ASC",
        ScanOrder::Descending => "DESC",
    }
}

pub(super) fn limit_plus_one_sql(limit: usize) -> i64 {
    let capped = limit.saturating_add(1);
    i64::try_from(capped).unwrap_or(i64::MAX)
}

pub(super) fn row_str<'a>(row: &'a Row<'_>, idx: usize) -> Result<&'a str, StorageError> {
    row.get_ref(idx).map_err(db_err)?.as_str().map_err(|err| {
        db_err(rusqlite::Error::FromSqlConversionFailure(
            idx,
            rusqlite::types::Type::Text,
            Box::new(err),
        ))
    })
}

pub(super) fn row_opt_str<'a>(
    row: &'a Row<'_>,
    idx: usize,
) -> Result<Option<&'a str>, StorageError> {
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
