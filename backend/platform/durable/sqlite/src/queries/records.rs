use pcode_durable_core::{
    ConversationId, ConversationOwner, ConversationParent, ConversationQuery, ConversationRecord,
    Cursor, EntryId, EntryQuery, EntryRecord, Page, Seq, StorageError, TaskId, TaskQuery,
    TaskRecord,
};
use rusqlite::types::Value as SqlValue;
use rusqlite::{Connection, OptionalExtension, Row, params, params_from_iter};
use std::collections::BTreeMap;
use std::sync::Arc;

use super::{build_page, limit_plus_one_sql, order_sql, push_cursor_clause, row_opt_str, row_str};
use crate::schema::{
    PersistedTaskState, corrupt_err, db_err, decode_conv_id, decode_entry_id, decode_join_policy,
    decode_json, decode_seq, decode_task_id, decode_task_status, from_sql_u64, to_sql_i64,
};

const MAX_ROOT_TRAVERSAL_DEPTH: i64 = 1024;

fn resolve_root_conversation_id(
    conn: &Connection,
    start_id: ConversationId,
    initial_ancestor: Option<ConversationId>,
    cache: &mut BTreeMap<ConversationId, Option<ConversationId>>,
) -> Result<Option<ConversationId>, StorageError> {
    let Some(first_ancestor) = initial_ancestor else {
        cache.insert(start_id, None);
        return Ok(None);
    };
    if let Some(&cached_root) = cache.get(&first_ancestor) {
        let resolved = Some(cached_root.unwrap_or(first_ancestor));
        cache.insert(start_id, resolved);
        return Ok(resolved);
    }

    let mut stmt = conn
        .prepare_cached(
            "WITH RECURSIVE lineage(id, ancestor, depth) AS (
                 SELECT id, COALESCE(parent_conv_id, owner_conv_id), 0
                 FROM conversations
                 WHERE id = ?1
                 UNION ALL
                 SELECT c.id, COALESCE(c.parent_conv_id, c.owner_conv_id), l.depth + 1
                 FROM conversations c
                 JOIN lineage l ON c.id = l.ancestor
                 WHERE l.ancestor IS NOT NULL AND l.depth < ?2
             )
             SELECT id, ancestor, depth FROM lineage ORDER BY depth DESC LIMIT 1",
        )
        .map_err(db_err)?;
    let row: Option<(i64, Option<i64>, i64)> = stmt
        .query_row(
            params![to_sql_i64(first_ancestor.get())?, MAX_ROOT_TRAVERSAL_DEPTH],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()
        .map_err(db_err)?;

    let root_id = match row {
        None => first_ancestor,
        Some((_node_id, Some(_ancestor), depth)) if depth >= MAX_ROOT_TRAVERSAL_DEPTH => {
            return Err(corrupt_err(format!(
                "conversation lineage exceeded max depth {MAX_ROOT_TRAVERSAL_DEPTH} from conversation {}",
                start_id.get()
            )));
        }
        Some((_node_id, Some(missing_ancestor), _depth)) => decode_conv_id(missing_ancestor)?,
        Some((node_id, None, _depth)) => decode_conv_id(node_id)?,
    };

    let resolved = (root_id != start_id).then_some(root_id);
    cache.insert(
        first_ancestor,
        (root_id != first_ancestor).then_some(root_id),
    );
    cache.insert(start_id, resolved);
    Ok(resolved)
}

fn row_to_conversation(
    conn: &Connection,
    row: &Row<'_>,
    root_cache: &mut BTreeMap<ConversationId, Option<ConversationId>>,
) -> Result<ConversationRecord, StorageError> {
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
    let initial_ancestor = parent
        .as_ref()
        .map(|p| p.conversation_id)
        .or_else(|| owner.as_ref().map(|o| o.conversation_id));
    let root_conversation_id =
        resolve_root_conversation_id(conn, id, initial_ancestor, root_cache)?;
    Ok(ConversationRecord {
        id,
        parent,
        owner,
        root_conversation_id,
    })
}

pub(crate) fn get_conversation(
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
    let mut root_cache = BTreeMap::new();
    match rows.next().map_err(db_err)? {
        Some(row) => Ok(Some(row_to_conversation(conn, row, &mut root_cache)?)),
        None => Ok(None),
    }
}

pub(crate) fn scan_conversations(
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
        clauses.push(format!(
            "owner_conv_id = ?{} AND owner_conv_id IS NOT NULL",
            bind.len()
        ));
    }
    if let Some(owner_task) = query.owner_task_id {
        bind.push(SqlValue::Integer(to_sql_i64(owner_task.get())?));
        clauses.push(format!(
            "owner_task_id = ?{} AND owner_task_id IS NOT NULL",
            bind.len()
        ));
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
    let mut root_cache = BTreeMap::new();
    while let Some(row) = rows.next().map_err(db_err)? {
        items.push(row_to_conversation(conn, row, &mut root_cache)?);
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
    let edits_json = row_opt_str(row, 6)?;
    let by_task_raw: Option<i64> = row.get(7).map_err(db_err)?;

    let edits = match edits_json {
        None | Some("[]") => Vec::new(),
        Some(raw) => decode_json(raw)?,
    };

    Ok(EntryRecord {
        id,
        conversation_id,
        kind,
        model: model_json.map(decode_json).transpose()?,
        data: data_json.map(decode_json).transpose()?,
        head: head_raw.map(decode_entry_id).transpose()?,
        edits,
        by_task_id: by_task_raw.map(decode_task_id).transpose()?,
    })
}

pub(crate) fn get_entry(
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

pub(crate) fn get_entry_seq(conn: &Connection, id: EntryId) -> Result<Option<Seq>, StorageError> {
    let mut stmt = conn
        .prepare_cached("SELECT seq FROM entries WHERE id = ?1")
        .map_err(db_err)?;
    let raw: Option<i64> = stmt
        .query_row(params![to_sql_i64(id.get())?], |r| r.get(0))
        .optional()
        .map_err(db_err)?;
    raw.map(decode_seq).transpose()
}

pub(crate) fn scan_entries(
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

pub(crate) fn latest_active_head(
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
    let status = decode_task_status(row_str(row, 5)?)?;
    let persisted: PersistedTaskState = decode_json(row_str(row, 6)?)?;
    if persisted.envelope.status() != status {
        return Err(corrupt_err(format!(
            "task {} status column `{}` disagrees with envelope status `{}`",
            id.get(),
            status.as_str(),
            persisted.envelope.status().as_str()
        )));
    }
    let sleep_until_raw: Option<i64> = row.get(7).map_err(db_err)?;
    if let Some(raw) = sleep_until_raw {
        let _ = from_sql_u64(raw)?;
    }
    let join_policy_raw: Option<i64> = row.get(8).map_err(db_err)?;
    if let Some(raw) = join_policy_raw {
        let _ = decode_join_policy(raw)?;
    }
    let abandon_raw: i64 = row.get(9).map_err(db_err)?;
    let owner_task_raw: Option<i64> = row.get(10).map_err(db_err)?;
    let bg_raw: i64 = row.get(11).map_err(db_err)?;
    let abort_raw: i64 = row.get(12).map_err(db_err)?;
    let restarts_raw: i64 = row.get(13).map_err(db_err)?;
    let started_raw: Option<i64> = row.get(14).map_err(db_err)?;
    let ended_raw: Option<i64> = row.get(15).map_err(db_err)?;

    Ok(TaskRecord {
        id,
        conversation_id,
        kind,
        version: u32::try_from(version_raw)
            .map_err(|err| corrupt_err(format!("invalid task version: {err}")))?,
        input: decode_json(input_json)?,
        envelope: persisted.envelope,
        memos: Arc::new(persisted.memos),
        abort_reason: persisted.abort_reason,
        abandon_on_restart: abandon_raw != 0,
        owner_task_id: owner_task_raw.map(decode_task_id).transpose()?,
        background: bg_raw != 0,
        abort_requested: abort_raw != 0,
        restarts: u32::try_from(restarts_raw)
            .map_err(|err| corrupt_err(format!("invalid task restarts: {err}")))?,
        started_at: started_raw.map(from_sql_u64).transpose()?,
        ended_at: ended_raw.map(from_sql_u64).transpose()?,
    })
}

pub(crate) fn get_task(conn: &Connection, id: TaskId) -> Result<Option<TaskRecord>, StorageError> {
    let mut stmt = conn
        .prepare_cached(
            "SELECT id, conversation_id, kind, version, input_json, status, state_data_json,
                    sleep_until, join_policy, abandon_on_restart,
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

pub(crate) fn scan_tasks(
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
                sleep_until, join_policy, abandon_on_restart,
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

pub(crate) fn earliest_sleeping_task_deadline(
    conn: &Connection,
) -> Result<Option<u64>, StorageError> {
    let mut stmt = conn
        .prepare_cached(
            "SELECT sleep_until FROM tasks
             WHERE status = 'sleeping' AND sleep_until IS NOT NULL
             ORDER BY sleep_until ASC, id ASC
             LIMIT 1",
        )
        .map_err(db_err)?;
    let raw: Option<i64> = stmt
        .query_row([], |r| r.get(0))
        .optional()
        .map_err(db_err)?;
    raw.map(from_sql_u64).transpose()
}
