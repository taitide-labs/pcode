use pcode_delta::{JsonValue, apply};
use pcode_durable_core::{
    DocumentContent, DocumentCreate, DocumentId, DocumentPoint, DocumentScope, Seq, StorageRefusal,
};
use rusqlite::{Connection, OptionalExtension, params};

use super::{ValidationMode, WriteFailure, row_exists};
use crate::queries;
use crate::schema::{
    db_err, encode_json, encode_scope_key, is_primary_key_violation, is_unique_violation,
    to_sql_i64,
};

pub(super) fn apply_doc_create(
    conn: &Connection,
    seq: Seq,
    record: &DocumentCreate,
    content: &DocumentContent,
) -> Result<(), WriteFailure> {
    if !matches!(content, DocumentContent::Base { .. }) {
        return Err(StorageRefusal::InvalidReference {
            detail: "document creation requires a base checkpoint".to_owned(),
        }
        .into());
    }
    let scope_json = encode_json(&record.scope)?;
    let (scope_kind, scope_id) = encode_scope_key(record.scope.key())?;
    let content_json = encode_json(content)?;
    let id_sql = to_sql_i64(record.id.get())?;
    let seq_sql = to_sql_i64(seq.get())?;

    {
        let mut stmt = conn
            .prepare_cached(
                "INSERT INTO documents (
                    id, kind, doc_key, scope_json, scope_kind, scope_id, created_at, retired_at
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, NULL)",
            )
            .map_err(db_err)?;
        stmt.execute(params![
            id_sql,
            record.kind,
            record.key,
            scope_json,
            scope_kind,
            scope_id,
            seq_sql,
        ])
        .map_err(|err| {
            if is_primary_key_violation(&err) {
                WriteFailure::Refusal(StorageRefusal::DuplicateDocumentId { id: record.id })
            } else if is_unique_violation(&err) {
                WriteFailure::Refusal(StorageRefusal::DuplicateDocumentAddress {
                    kind: record.kind.clone(),
                })
            } else {
                WriteFailure::Fatal(db_err(err))
            }
        })?;
    }
    {
        let mut stmt = conn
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

pub(super) fn apply_doc_copy(
    conn: &Connection,
    seq: Seq,
    record: &DocumentCreate,
    source_id: DocumentId,
    at: DocumentPoint,
) -> Result<(), WriteFailure> {
    let Some(source) = queries::get_document(conn, source_id, at)? else {
        return Err(StorageRefusal::CopySourceNotFound { source_id }.into());
    };
    let base = DocumentContent::Base {
        version: source.version,
        value: source.value,
    };
    apply_doc_create(conn, seq, record, &base)
}

fn insert_doc_revision(
    conn: &Connection,
    id_sql: i64,
    rev_idx: i64,
    seq: Seq,
    content: &DocumentContent,
) -> Result<(), WriteFailure> {
    let is_base = i64::from(matches!(content, DocumentContent::Base { .. }));
    let mut stmt = conn
        .prepare_cached(
            "INSERT INTO document_revisions (doc_id, rev_idx, seq, is_base, content_json)
             VALUES (?1, ?2, ?3, ?4, ?5)",
        )
        .map_err(db_err)?;
    stmt.execute(params![
        id_sql,
        rev_idx,
        to_sql_i64(seq.get())?,
        is_base,
        encode_json(content)?
    ])
    .map_err(db_err)?;
    Ok(())
}

fn delete_doc_revisions(conn: &Connection, id_sql: i64) -> Result<(), WriteFailure> {
    let mut stmt = conn
        .prepare_cached("DELETE FROM document_revisions WHERE doc_id = ?1")
        .map_err(db_err)?;
    stmt.execute(params![id_sql]).map_err(db_err)?;
    Ok(())
}

fn verify_doc_active(conn: &Connection, id: DocumentId, id_sql: i64) -> Result<(), WriteFailure> {
    let mut stmt = conn
        .prepare_cached("SELECT retired_at FROM documents WHERE id = ?1")
        .map_err(db_err)?;
    let retired: Option<Option<i64>> = stmt
        .query_row(params![id_sql], |r| r.get(0))
        .optional()
        .map_err(db_err)?;
    match retired {
        None => Err(StorageRefusal::DocumentNotFound { id }.into()),
        Some(Some(_)) => Err(StorageRefusal::DocumentRetired { id }.into()),
        Some(None) => Ok(()),
    }
}

pub(super) fn apply_doc_change(
    conn: &Connection,
    seq: Seq,
    id: DocumentId,
    content: &DocumentContent,
    rev_idx: Option<u32>,
    prune_prior_revisions: bool,
    mode: ValidationMode,
) -> Result<(), WriteFailure> {
    let id_sql = to_sql_i64(id.get())?;

    if let Some(target_rev) = rev_idx {
        if mode == ValidationMode::Strict {
            verify_doc_active(conn, id, id_sql)?;
        }
        if prune_prior_revisions {
            delete_doc_revisions(conn, id_sql)?;
        }
        return insert_doc_revision(conn, id_sql, i64::from(target_rev), seq, content);
    }

    if mode == ValidationMode::Validated {
        if prune_prior_revisions {
            delete_doc_revisions(conn, id_sql)?;
        }
        let next_rev: i64 = {
            let mut stmt = conn
                .prepare_cached(
                    "SELECT COALESCE(MAX(rev_idx) + 1, 0) FROM document_revisions WHERE doc_id = ?1",
                )
                .map_err(db_err)?;
            stmt.query_row(params![id_sql], |r| r.get(0))
                .map_err(db_err)?
        };
        return insert_doc_revision(conn, id_sql, next_rev, seq, content);
    }

    let Some(current) = queries::get_document(conn, id, DocumentPoint::Current)? else {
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

    let keep_history = matches!(
        current.record.scope,
        DocumentScope::Conversation { policy, .. } if policy.is_rewindable()
    );
    if (!keep_history && matches!(content, DocumentContent::Base { .. })) || prune_prior_revisions {
        delete_doc_revisions(conn, id_sql)?;
    }
    let next_rev: i64 = {
        let mut stmt = conn
            .prepare_cached(
                "SELECT COALESCE(MAX(rev_idx) + 1, 0) FROM document_revisions WHERE doc_id = ?1",
            )
            .map_err(db_err)?;
        stmt.query_row(params![id_sql], |r| r.get(0))
            .map_err(db_err)?
    };
    insert_doc_revision(conn, id_sql, next_rev, seq, content)
}

pub(super) fn apply_doc_retire(
    conn: &Connection,
    seq: Seq,
    id: DocumentId,
) -> Result<(), WriteFailure> {
    let id_sql = to_sql_i64(id.get())?;
    let updated = {
        let mut stmt = conn
            .prepare_cached(
                "UPDATE documents SET retired_at = ?1 WHERE id = ?2 AND retired_at IS NULL",
            )
            .map_err(db_err)?;
        stmt.execute(params![to_sql_i64(seq.get())?, id_sql])
            .map_err(db_err)?
    };
    if updated == 0 {
        if row_exists(conn, "SELECT 1 FROM documents WHERE id = ?1", id.get())? {
            return Err(StorageRefusal::DocumentRetired { id }.into());
        }
        return Err(StorageRefusal::DocumentNotFound { id }.into());
    }
    Ok(())
}
