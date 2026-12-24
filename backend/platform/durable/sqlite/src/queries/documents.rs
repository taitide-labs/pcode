use pcode_delta::{JsonValue, apply};
use pcode_durable_core::{
    DocumentAddress, DocumentContent, DocumentId, DocumentPoint, DocumentQuery, DocumentRecord,
    StorageError, StoredDocument,
};
use rusqlite::{Connection, Row, params};

use super::row_str;
use crate::schema::{
    corrupt_err, db_err, decode_doc_id, decode_json, decode_seq, encode_scope_key, to_sql_i64,
};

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

fn load_doc_revisions(
    conn: &Connection,
    id_sql: i64,
    at: DocumentPoint,
) -> Result<Vec<DocumentContent>, StorageError> {
    let mut list = Vec::new();
    match at {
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
            while let Some(row) = rows.next().map_err(db_err)? {
                list.push(decode_json(row_str(row, 0)?)?);
            }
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
            while let Some(row) = rows.next().map_err(db_err)? {
                list.push(decode_json(row_str(row, 0)?)?);
            }
        }
    }
    Ok(list)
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
    let revisions = load_doc_revisions(conn, id_sql, at)?;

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

pub(crate) fn get_document(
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

pub(crate) fn find_document_by_address(
    conn: &Connection,
    address: &DocumentAddress,
    at: DocumentPoint,
) -> Result<Option<StoredDocument>, StorageError> {
    let (scope_kind, scope_id) = encode_scope_key(address.scope())?;
    let kind = address.kind();
    let record = match (address.key(), at) {
        (Some(doc_key), DocumentPoint::Current) => {
            let mut stmt = conn
                .prepare_cached(
                    "SELECT id, kind, doc_key, scope_json, created_at, retired_at
                     FROM documents
                     WHERE kind = ?1 AND scope_kind = ?2 AND scope_id = ?3
                       AND doc_key = ?4 AND doc_key IS NOT NULL AND retired_at IS NULL
                     ORDER BY id ASC LIMIT 1",
                )
                .map_err(db_err)?;
            let mut rows = stmt
                .query(params![kind, scope_kind, scope_id, doc_key])
                .map_err(db_err)?;
            rows.next()
                .map_err(db_err)?
                .map(row_to_doc_record)
                .transpose()?
        }
        (None, DocumentPoint::Current) => {
            let mut stmt = conn
                .prepare_cached(
                    "SELECT id, kind, doc_key, scope_json, created_at, retired_at
                     FROM documents INDEXED BY idx_documents_active_singleton
                     WHERE kind = ?1 AND scope_kind = ?2 AND scope_id = ?3
                       AND doc_key IS NULL AND retired_at IS NULL
                     ORDER BY id ASC LIMIT 1",
                )
                .map_err(db_err)?;
            let mut rows = stmt
                .query(params![kind, scope_kind, scope_id])
                .map_err(db_err)?;
            rows.next()
                .map_err(db_err)?
                .map(row_to_doc_record)
                .transpose()?
        }
        (Some(doc_key), DocumentPoint::At(seq)) => {
            let seq_sql = to_sql_i64(seq.get())?;
            let mut stmt = conn
                .prepare_cached(
                    "SELECT id, kind, doc_key, scope_json, created_at, retired_at
                     FROM documents
                     WHERE kind = ?1 AND scope_kind = ?2 AND scope_id = ?3
                       AND doc_key = ?4
                       AND created_at <= ?5 AND (retired_at IS NULL OR ?5 < retired_at)
                     ORDER BY id ASC LIMIT 1",
                )
                .map_err(db_err)?;
            let mut rows = stmt
                .query(params![kind, scope_kind, scope_id, doc_key, seq_sql])
                .map_err(db_err)?;
            rows.next()
                .map_err(db_err)?
                .map(row_to_doc_record)
                .transpose()?
        }
        (None, DocumentPoint::At(seq)) => {
            let seq_sql = to_sql_i64(seq.get())?;
            let mut stmt = conn
                .prepare_cached(
                    "SELECT id, kind, doc_key, scope_json, created_at, retired_at
                     FROM documents
                     WHERE kind = ?1 AND scope_kind = ?2 AND scope_id = ?3
                       AND doc_key IS NULL
                       AND created_at <= ?4 AND (retired_at IS NULL OR ?4 < retired_at)
                     ORDER BY id ASC LIMIT 1",
                )
                .map_err(db_err)?;
            let mut rows = stmt
                .query(params![kind, scope_kind, scope_id, seq_sql])
                .map_err(db_err)?;
            rows.next()
                .map_err(db_err)?
                .map(row_to_doc_record)
                .transpose()?
        }
    };
    match record {
        Some(rec) => materialize_doc_record(conn, rec, at),
        None => Ok(None),
    }
}

pub(crate) fn query_documents(
    conn: &Connection,
    query: &DocumentQuery,
) -> Result<Vec<StoredDocument>, StorageError> {
    let (scope_kind, scope_id) = encode_scope_key(query.scope)?;
    let mut records = Vec::new();
    match (query.kind.as_deref(), query.at) {
        (Some(kind), DocumentPoint::Current) => {
            let mut stmt = conn
                .prepare_cached(
                    "SELECT id, kind, doc_key, scope_json, created_at, retired_at
                     FROM documents
                     WHERE scope_kind = ?1 AND scope_id = ?2 AND kind = ?3 AND retired_at IS NULL
                     ORDER BY id ASC",
                )
                .map_err(db_err)?;
            let mut rows = stmt
                .query(params![scope_kind, scope_id, kind])
                .map_err(db_err)?;
            while let Some(row) = rows.next().map_err(db_err)? {
                records.push(row_to_doc_record(row)?);
            }
        }
        (None, DocumentPoint::Current) => {
            let mut stmt = conn
                .prepare_cached(
                    "SELECT id, kind, doc_key, scope_json, created_at, retired_at
                     FROM documents
                     WHERE scope_kind = ?1 AND scope_id = ?2 AND retired_at IS NULL
                     ORDER BY id ASC",
                )
                .map_err(db_err)?;
            let mut rows = stmt.query(params![scope_kind, scope_id]).map_err(db_err)?;
            while let Some(row) = rows.next().map_err(db_err)? {
                records.push(row_to_doc_record(row)?);
            }
        }
        (Some(kind), DocumentPoint::At(seq)) => {
            let seq_sql = to_sql_i64(seq.get())?;
            let mut stmt = conn
                .prepare_cached(
                    "SELECT id, kind, doc_key, scope_json, created_at, retired_at
                     FROM documents
                     WHERE scope_kind = ?1 AND scope_id = ?2 AND kind = ?3
                       AND created_at <= ?4 AND (retired_at IS NULL OR ?4 < retired_at)
                     ORDER BY id ASC",
                )
                .map_err(db_err)?;
            let mut rows = stmt
                .query(params![scope_kind, scope_id, kind, seq_sql])
                .map_err(db_err)?;
            while let Some(row) = rows.next().map_err(db_err)? {
                records.push(row_to_doc_record(row)?);
            }
        }
        (None, DocumentPoint::At(seq)) => {
            let seq_sql = to_sql_i64(seq.get())?;
            let mut stmt = conn
                .prepare_cached(
                    "SELECT id, kind, doc_key, scope_json, created_at, retired_at
                     FROM documents
                     WHERE scope_kind = ?1 AND scope_id = ?2
                       AND created_at <= ?3 AND (retired_at IS NULL OR ?3 < retired_at)
                     ORDER BY id ASC",
                )
                .map_err(db_err)?;
            let mut rows = stmt
                .query(params![scope_kind, scope_id, seq_sql])
                .map_err(db_err)?;
            while let Some(row) = rows.next().map_err(db_err)? {
                records.push(row_to_doc_record(row)?);
            }
        }
    }

    let mut out = Vec::with_capacity(records.len());
    for record in records {
        if let Some(doc) = materialize_doc_record(conn, record, query.at)? {
            out.push(doc);
        }
    }
    Ok(out)
}
