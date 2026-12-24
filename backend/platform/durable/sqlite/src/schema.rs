use pcode_durable_core::{
    ConversationId, DocumentId, EntryId, Seq, StorageError, SubmissionId, SubmissionStatus, TaskId,
    TaskStatus,
};
use rusqlite::Connection;
use serde::Serialize;
use serde::de::DeserializeOwned;

const SCHEMA_SQL: &str = "
CREATE TABLE IF NOT EXISTS meta (
    key TEXT PRIMARY KEY,
    value INTEGER NOT NULL
) WITHOUT ROWID;
INSERT OR IGNORE INTO meta (key, value) VALUES ('last_seq', 0);
INSERT OR IGNORE INTO meta (key, value) VALUES ('schema_version', 1);

CREATE TABLE IF NOT EXISTS conversations (
    id INTEGER PRIMARY KEY,
    parent_conv_id INTEGER,
    parent_at INTEGER,
    owner_conv_id INTEGER,
    owner_task_id INTEGER
);

CREATE TABLE IF NOT EXISTS entries (
    id INTEGER PRIMARY KEY,
    seq INTEGER NOT NULL,
    conversation_id INTEGER NOT NULL,
    kind TEXT NOT NULL,
    model_json TEXT,
    data_json TEXT,
    head INTEGER,
    edits_json TEXT NOT NULL,
    by_task_id INTEGER
);
CREATE INDEX IF NOT EXISTS idx_entries_conv_id ON entries (conversation_id, id);
CREATE INDEX IF NOT EXISTS idx_entries_active_heads ON entries (conversation_id, id DESC) WHERE head IS NOT NULL;

CREATE TABLE IF NOT EXISTS tasks (
    id INTEGER PRIMARY KEY,
    conversation_id INTEGER NOT NULL,
    kind TEXT NOT NULL,
    version INTEGER NOT NULL,
    input_json TEXT NOT NULL,
    status TEXT NOT NULL,
    state_data_json TEXT NOT NULL,
    owner_task_id INTEGER,
    background INTEGER NOT NULL,
    abort_requested INTEGER NOT NULL,
    restarts INTEGER NOT NULL,
    started_at INTEGER,
    ended_at INTEGER
);
CREATE INDEX IF NOT EXISTS idx_tasks_conv_status ON tasks (conversation_id, status);
CREATE INDEX IF NOT EXISTS idx_tasks_owner ON tasks (owner_task_id);
CREATE INDEX IF NOT EXISTS idx_tasks_non_terminal ON tasks (id) WHERE status != 'terminal';

CREATE TABLE IF NOT EXISTS submissions (
    id INTEGER PRIMARY KEY,
    conversation_id INTEGER NOT NULL,
    request_id TEXT,
    kind TEXT NOT NULL,
    status TEXT NOT NULL,
    data_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_submissions_conv_req ON submissions (conversation_id, request_id);

CREATE TABLE IF NOT EXISTS documents (
    id INTEGER PRIMARY KEY,
    kind TEXT NOT NULL,
    doc_key TEXT,
    scope_json TEXT NOT NULL,
    scope_key_json TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    retired_at INTEGER
);
CREATE INDEX IF NOT EXISTS idx_documents_addr ON documents (kind, scope_key_json, doc_key);
CREATE INDEX IF NOT EXISTS idx_documents_scope ON documents (scope_key_json, id);

CREATE TABLE IF NOT EXISTS document_revisions (
    doc_id INTEGER NOT NULL,
    rev_idx INTEGER NOT NULL,
    seq INTEGER NOT NULL,
    is_base INTEGER NOT NULL DEFAULT 0,
    content_json TEXT NOT NULL,
    PRIMARY KEY (doc_id, rev_idx)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS idx_doc_revs_seq ON document_revisions (doc_id, seq, rev_idx);
CREATE INDEX IF NOT EXISTS idx_doc_revs_base ON document_revisions (doc_id, is_base, seq, rev_idx);
";

pub(super) fn init_schema(conn: &Connection, wal: bool) -> Result<(), StorageError> {
    if wal {
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = NORMAL;
             PRAGMA busy_timeout = 5000;
             PRAGMA temp_store = MEMORY;
             PRAGMA cache_size = -16384;
             PRAGMA mmap_size = 268435456;",
        )
        .map_err(db_err)?;
    } else {
        conn.execute_batch("PRAGMA temp_store = MEMORY;")
            .map_err(db_err)?;
    }
    conn.execute_batch(SCHEMA_SQL).map_err(db_err)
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

pub(super) fn to_sql_i64(value: u64) -> Result<i64, StorageError> {
    i64::try_from(value)
        .map_err(|err| corrupt_err(format!("u64 exceeds SQLite i64 ({value}): {err}")))
}

pub(super) fn from_sql_u64(value: i64) -> Result<u64, StorageError> {
    u64::try_from(value)
        .map_err(|err| corrupt_err(format!("negative integer in storage ({value}): {err}")))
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
