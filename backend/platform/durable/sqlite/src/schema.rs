use pcode_delta::JsonValue;
use pcode_durable_core::{
    AbortReason, ConversationId, DocumentId, DocumentScopeKey, EntryId, JoinPolicy, Seq,
    StorageError, SubmissionId, SubmissionStatus, TaskEnvelopeState, TaskId, TaskStatus,
};
use rusqlite::types::Value as SqlValue;
use rusqlite::{Connection, OptionalExtension, params};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

use crate::sqlite::{SqliteOptions, SqliteSynchronous};

const SCHEMA_VERSION: i64 = 1;

const SCHEMA_SQL: &str = "
CREATE TABLE IF NOT EXISTS meta (
    key TEXT PRIMARY KEY,
    value INTEGER NOT NULL
) WITHOUT ROWID, STRICT;
INSERT OR IGNORE INTO meta (key, value) VALUES ('last_seq', 0);
INSERT OR IGNORE INTO meta (key, value) VALUES ('schema_version', 1);

CREATE TABLE IF NOT EXISTS conversations (
    id INTEGER PRIMARY KEY,
    parent_conv_id INTEGER,
    parent_at INTEGER,
    owner_conv_id INTEGER,
    owner_task_id INTEGER
) STRICT;
CREATE INDEX IF NOT EXISTS idx_conversations_owner
    ON conversations (owner_conv_id, id)
    WHERE owner_conv_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_conversations_owner_task
    ON conversations (owner_task_id, id)
    WHERE owner_task_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS entries (
    id INTEGER PRIMARY KEY,
    seq INTEGER NOT NULL,
    conversation_id INTEGER NOT NULL,
    kind TEXT NOT NULL,
    model_json TEXT,
    data_json TEXT,
    head INTEGER,
    edits_json TEXT,
    by_task_id INTEGER
) STRICT;
CREATE INDEX IF NOT EXISTS idx_entries_conv_id ON entries (conversation_id, id);
CREATE INDEX IF NOT EXISTS idx_entries_active_heads
    ON entries (conversation_id, id DESC)
    WHERE head IS NOT NULL;

CREATE TABLE IF NOT EXISTS tasks (
    id INTEGER PRIMARY KEY,
    conversation_id INTEGER NOT NULL,
    kind TEXT NOT NULL,
    version INTEGER NOT NULL,
    input_json TEXT NOT NULL,
    status TEXT NOT NULL,
    state_data_json TEXT NOT NULL,
    sleep_until INTEGER,
    join_policy INTEGER,
    abandon_on_restart INTEGER NOT NULL DEFAULT 0,
    owner_task_id INTEGER,
    background INTEGER NOT NULL,
    abort_requested INTEGER NOT NULL,
    restarts INTEGER NOT NULL,
    started_at INTEGER,
    ended_at INTEGER
) STRICT;
CREATE INDEX IF NOT EXISTS idx_tasks_conv_status ON tasks (conversation_id, status);
CREATE INDEX IF NOT EXISTS idx_tasks_conv_non_terminal
    ON tasks (conversation_id, id)
    WHERE status != 'terminal';
CREATE INDEX IF NOT EXISTS idx_tasks_owner
    ON tasks (owner_task_id)
    WHERE owner_task_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_tasks_non_terminal ON tasks (id) WHERE status != 'terminal';
CREATE INDEX IF NOT EXISTS idx_tasks_kind_id ON tasks (kind, id);
CREATE INDEX IF NOT EXISTS idx_tasks_bg_abort ON tasks (background, abort_requested, id);
CREATE INDEX IF NOT EXISTS idx_tasks_sleep_until
    ON tasks (sleep_until, id)
    WHERE status = 'sleeping' AND sleep_until IS NOT NULL;

CREATE TABLE IF NOT EXISTS submissions (
    id INTEGER PRIMARY KEY,
    conversation_id INTEGER NOT NULL,
    request_id TEXT,
    kind TEXT NOT NULL,
    status TEXT NOT NULL,
    data_json TEXT NOT NULL
) STRICT;
CREATE UNIQUE INDEX IF NOT EXISTS idx_submissions_conv_req_unique
    ON submissions (conversation_id, request_id)
    WHERE request_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_submissions_conv_id
    ON submissions (conversation_id, id);
CREATE INDEX IF NOT EXISTS idx_submissions_active_status
    ON submissions (status, id)
    WHERE status IN ('queued', 'placed');

CREATE TABLE IF NOT EXISTS documents (
    id INTEGER PRIMARY KEY,
    kind TEXT NOT NULL,
    doc_key TEXT,
    scope_json TEXT NOT NULL,
    scope_kind INTEGER NOT NULL,
    scope_id INTEGER NOT NULL,
    created_at INTEGER NOT NULL,
    retired_at INTEGER,
    CHECK ((scope_kind = 0 AND scope_id = 0) OR (scope_kind IN (1, 2) AND scope_id > 0))
) STRICT;
CREATE UNIQUE INDEX IF NOT EXISTS idx_documents_active_keyed
    ON documents (kind, scope_kind, scope_id, doc_key)
    WHERE retired_at IS NULL AND doc_key IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS idx_documents_active_singleton
    ON documents (kind, scope_kind, scope_id)
    WHERE retired_at IS NULL AND doc_key IS NULL;
CREATE INDEX IF NOT EXISTS idx_documents_scope_id ON documents (scope_kind, scope_id, id);
CREATE INDEX IF NOT EXISTS idx_documents_addr_history
    ON documents (kind, scope_kind, scope_id, doc_key, id);

CREATE TABLE IF NOT EXISTS document_revisions (
    doc_id INTEGER NOT NULL,
    rev_idx INTEGER NOT NULL,
    seq INTEGER NOT NULL,
    is_base INTEGER NOT NULL DEFAULT 0,
    content_json TEXT NOT NULL,
    PRIMARY KEY (doc_id, rev_idx)
) WITHOUT ROWID, STRICT;
CREATE INDEX IF NOT EXISTS idx_doc_revs_seq ON document_revisions (doc_id, seq, rev_idx);
CREATE INDEX IF NOT EXISTS idx_doc_revs_base ON document_revisions (doc_id, is_base, seq, rev_idx);
CREATE INDEX IF NOT EXISTS idx_doc_revs_base_latest
    ON document_revisions (doc_id, is_base, rev_idx DESC, seq);
";

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct PersistedTaskStateRef<'a> {
    pub(super) envelope: &'a TaskEnvelopeState,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub(super) memos: &'a BTreeMap<String, JsonValue>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) abort_reason: Option<AbortReason>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct PersistedTaskState {
    pub(super) envelope: TaskEnvelopeState,
    #[serde(default)]
    pub(super) memos: BTreeMap<String, JsonValue>,
    #[serde(default)]
    pub(super) abort_reason: Option<AbortReason>,
}

fn table_exists(conn: &Connection, name: &str) -> Result<bool, StorageError> {
    let mut stmt = conn
        .prepare("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1")
        .map_err(db_err)?;
    let found: Option<i64> = stmt
        .query_row(params![name], |row| row.get(0))
        .optional()
        .map_err(db_err)?;
    Ok(found.is_some())
}

fn any_user_table_exists(conn: &Connection) -> Result<bool, StorageError> {
    let mut stmt = conn
        .prepare(
            "SELECT 1 FROM sqlite_master
             WHERE type = 'table' AND name NOT LIKE 'sqlite_%'
             LIMIT 1",
        )
        .map_err(db_err)?;
    let found: Option<i64> = stmt
        .query_row([], |row| row.get(0))
        .optional()
        .map_err(db_err)?;
    Ok(found.is_some())
}

fn verify_schema_version(conn: &Connection) -> Result<(), StorageError> {
    let mut stmt = conn
        .prepare("SELECT value FROM meta WHERE key = 'schema_version'")
        .map_err(|err| corrupt_err(format!("failed to read meta.schema_version: {err}")))?;
    let version_opt: Option<SqlValue> = stmt
        .query_row([], |row| row.get(0))
        .optional()
        .map_err(|err| corrupt_err(format!("failed to query meta.schema_version: {err}")))?;
    match version_opt {
        Some(SqlValue::Integer(version)) if version == SCHEMA_VERSION => Ok(()),
        Some(SqlValue::Integer(version)) => Err(corrupt_err(format!(
            "unsupported schema_version {version}; expected {SCHEMA_VERSION}"
        ))),
        Some(other) => Err(corrupt_err(format!(
            "invalid non-integer schema_version in meta: {other:?}"
        ))),
        None => Err(corrupt_err("missing schema_version in meta table")),
    }
}

pub(super) fn init_schema(
    conn: &Connection,
    wal: bool,
    options: SqliteOptions,
) -> Result<(), StorageError> {
    if wal {
        let sync_pragma = match options.synchronous {
            SqliteSynchronous::Normal => "PRAGMA synchronous = NORMAL;",
            SqliteSynchronous::Full => "PRAGMA synchronous = FULL;",
        };
        let checkpoint_pragma = if options.managed_checkpoint {
            "PRAGMA wal_autocheckpoint = 0;"
        } else {
            ""
        };
        let pragma_sql = format!(
            "PRAGMA journal_mode = WAL;
             {sync_pragma}
             {checkpoint_pragma}
             PRAGMA busy_timeout = 5000;
             PRAGMA temp_store = MEMORY;
             PRAGMA cache_size = -16384;
             PRAGMA mmap_size = 268435456;"
        );
        conn.execute_batch(&pragma_sql).map_err(db_err)?;
    } else {
        conn.execute_batch("PRAGMA temp_store = MEMORY;")
            .map_err(db_err)?;
    }

    if table_exists(conn, "meta")? {
        verify_schema_version(conn)?;
    } else if any_user_table_exists(conn)? {
        return Err(corrupt_err("existing database is missing meta table"));
    }

    conn.execute_batch(SCHEMA_SQL).map_err(db_err)?;
    verify_schema_version(conn)
}

pub(super) fn init_read_conn(conn: &Connection) -> Result<(), StorageError> {
    conn.execute_batch(
        "PRAGMA busy_timeout = 5000;
         PRAGMA query_only = ON;
         PRAGMA temp_store = MEMORY;
         PRAGMA cache_size = -16384;
         PRAGMA mmap_size = 268435456;",
    )
    .map_err(db_err)
}

pub(super) fn init_checkpoint_conn(conn: &Connection) -> Result<(), StorageError> {
    conn.execute_batch("PRAGMA busy_timeout = 5000;")
        .map_err(db_err)
}

#[expect(
    clippy::needless_pass_by_value,
    reason = "used directly as Result::map_err function pointer"
)]
pub(super) fn db_err(err: rusqlite::Error) -> StorageError {
    StorageError::Backend {
        detail: err.to_string(),
    }
}

pub(super) fn corrupt_err(detail: impl Into<String>) -> StorageError {
    StorageError::Corrupted {
        detail: detail.into(),
    }
}

pub(super) fn is_primary_key_violation(err: &rusqlite::Error) -> bool {
    matches!(
        err,
        rusqlite::Error::SqliteFailure(ffi_err, _)
            if ffi_err.extended_code.get() == rusqlite::ffi::SQLITE_CONSTRAINT_PRIMARYKEY
    )
}

pub(super) fn is_unique_violation(err: &rusqlite::Error) -> bool {
    matches!(
        err,
        rusqlite::Error::SqliteFailure(ffi_err, _)
            if ffi_err.extended_code.get() == rusqlite::ffi::SQLITE_CONSTRAINT_UNIQUE
    )
}

pub(super) fn to_sql_i64(value: u64) -> Result<i64, StorageError> {
    i64::try_from(value)
        .map_err(|err| corrupt_err(format!("u64 exceeds SQLite i64 ({value}): {err}")))
}

pub(super) fn from_sql_u64(value: i64) -> Result<u64, StorageError> {
    u64::try_from(value)
        .map_err(|err| corrupt_err(format!("negative integer in storage ({value}): {err}")))
}

pub(super) fn encode_scope_key(scope: DocumentScopeKey) -> Result<(i64, i64), StorageError> {
    match scope {
        DocumentScopeKey::Session => Ok((0, 0)),
        DocumentScopeKey::Conversation(id) => Ok((1, to_sql_i64(id.get())?)),
        DocumentScopeKey::Task(id) => Ok((2, to_sql_i64(id.get())?)),
    }
}

pub(super) const fn encode_join_policy(policy: JoinPolicy) -> i64 {
    match policy {
        JoinPolicy::FailFast => 0,
        JoinPolicy::AllSettled => 1,
        JoinPolicy::Any => 2,
    }
}

pub(super) fn decode_join_policy(raw: i64) -> Result<JoinPolicy, StorageError> {
    match raw {
        0 => Ok(JoinPolicy::FailFast),
        1 => Ok(JoinPolicy::AllSettled),
        2 => Ok(JoinPolicy::Any),
        other => Err(corrupt_err(format!(
            "invalid task join_policy in storage: {other}"
        ))),
    }
}

pub(super) fn decode_conv_id(value: i64) -> Result<ConversationId, StorageError> {
    ConversationId::new(from_sql_u64(value)?)
        .ok_or_else(|| corrupt_err("zero conversation id in storage"))
}

pub(super) fn decode_entry_id(value: i64) -> Result<EntryId, StorageError> {
    EntryId::new(from_sql_u64(value)?).ok_or_else(|| corrupt_err("zero entry id in storage"))
}

pub(super) fn decode_task_id(value: i64) -> Result<TaskId, StorageError> {
    TaskId::new(from_sql_u64(value)?).ok_or_else(|| corrupt_err("zero task id in storage"))
}

pub(super) fn decode_sub_id(value: i64) -> Result<SubmissionId, StorageError> {
    SubmissionId::new(from_sql_u64(value)?)
        .ok_or_else(|| corrupt_err("zero submission id in storage"))
}

pub(super) fn decode_doc_id(value: i64) -> Result<DocumentId, StorageError> {
    DocumentId::new(from_sql_u64(value)?).ok_or_else(|| corrupt_err("zero document id in storage"))
}

pub(super) fn decode_seq(value: i64) -> Result<Seq, StorageError> {
    Seq::new(from_sql_u64(value)?).ok_or_else(|| corrupt_err("zero seq in storage"))
}

pub(super) fn decode_task_status(raw: &str) -> Result<TaskStatus, StorageError> {
    if let Some(status) = TaskStatus::parse(raw) {
        return Ok(status);
    }
    raw.strip_prefix('"')
        .and_then(|s| s.strip_suffix('"'))
        .and_then(TaskStatus::parse)
        .ok_or_else(|| corrupt_err(format!("invalid task status in storage: {raw}")))
}

pub(super) fn decode_submission_status(raw: &str) -> Result<SubmissionStatus, StorageError> {
    if let Some(status) = SubmissionStatus::parse(raw) {
        return Ok(status);
    }
    raw.strip_prefix('"')
        .and_then(|s| s.strip_suffix('"'))
        .and_then(SubmissionStatus::parse)
        .ok_or_else(|| corrupt_err(format!("invalid submission status in storage: {raw}")))
}

pub(super) fn encode_json<T: Serialize>(value: &T) -> Result<String, StorageError> {
    serde_json::to_string(value).map_err(|err| corrupt_err(err.to_string()))
}

pub(super) fn decode_json<T: DeserializeOwned>(raw: &str) -> Result<T, StorageError> {
    serde_json::from_str(raw).map_err(|err| corrupt_err(err.to_string()))
}
