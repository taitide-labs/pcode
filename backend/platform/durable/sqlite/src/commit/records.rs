use pcode_durable_core::{
    ConversationRecord, EntryRecord, Seq, StorageRefusal, SubmissionRecord, TaskEnvelopeState,
    TaskRecord,
};
use rusqlite::{Connection, params};

use super::{ValidationMode, WriteFailure, row_exists};
use crate::schema::{
    PersistedTaskStateRef, db_err, encode_join_policy, encode_json, is_primary_key_violation,
    is_unique_violation, to_sql_i64,
};

pub(super) fn apply_conversation(
    conn: &Connection,
    value: &ConversationRecord,
    mode: ValidationMode,
) -> Result<(), WriteFailure> {
    if mode == ValidationMode::Strict
        && let Some(ref parent) = value.parent
        && !row_exists(
            conn,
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

    let mut stmt = conn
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
    .map_err(|err| {
        if is_primary_key_violation(&err) {
            WriteFailure::Refusal(StorageRefusal::DuplicateConversationId { id: value.id })
        } else {
            WriteFailure::Fatal(db_err(err))
        }
    })?;
    Ok(())
}

pub(super) fn apply_entry(
    conn: &Connection,
    seq: Seq,
    value: &EntryRecord,
    mode: ValidationMode,
) -> Result<(), WriteFailure> {
    if mode == ValidationMode::Strict
        && !row_exists(
            conn,
            "SELECT 1 FROM conversations WHERE id = ?1",
            value.conversation_id.get(),
        )?
    {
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
    let edits_json = if value.edits.is_empty() {
        None
    } else {
        Some(encode_json(&value.edits)?)
    };
    let by_task = value.by_task_id.map(|t| to_sql_i64(t.get())).transpose()?;

    let mut stmt = conn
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
    .map_err(|err| {
        if is_primary_key_violation(&err) {
            WriteFailure::Refusal(StorageRefusal::DuplicateEntryId { id: value.id })
        } else {
            WriteFailure::Fatal(db_err(err))
        }
    })?;
    Ok(())
}

struct EncodedTaskRow {
    id_sql: i64,
    status_text: &'static str,
    state_data_json: String,
    sleep_until: Option<i64>,
    join_policy: Option<i64>,
    owner_task: Option<i64>,
    started_at: Option<i64>,
    ended_at: Option<i64>,
}

fn encode_task_row(value: &TaskRecord) -> Result<EncodedTaskRow, WriteFailure> {
    let sleep_until = match &value.envelope {
        TaskEnvelopeState::Sleeping {
            until: Some(ts), ..
        } => Some(to_sql_i64(*ts)?),
        TaskEnvelopeState::Pending { .. }
        | TaskEnvelopeState::Running { .. }
        | TaskEnvelopeState::Waiting { .. }
        | TaskEnvelopeState::Sleeping { until: None, .. }
        | TaskEnvelopeState::Completing { .. }
        | TaskEnvelopeState::Terminal { .. } => None,
    };
    let join_policy = match &value.envelope {
        TaskEnvelopeState::Waiting { policy, .. } => Some(encode_join_policy(*policy)),
        TaskEnvelopeState::Pending { .. }
        | TaskEnvelopeState::Running { .. }
        | TaskEnvelopeState::Sleeping { .. }
        | TaskEnvelopeState::Completing { .. }
        | TaskEnvelopeState::Terminal { .. } => None,
    };
    Ok(EncodedTaskRow {
        id_sql: to_sql_i64(value.id.get())?,
        status_text: value.status().as_str(),
        state_data_json: encode_json(&PersistedTaskStateRef {
            envelope: &value.envelope,
            memos: value.memos.as_ref(),
            abort_reason: value.abort_reason,
        })?,
        sleep_until,
        join_policy,
        owner_task: value
            .owner_task_id
            .map(|t| to_sql_i64(t.get()))
            .transpose()?,
        started_at: value.started_at.map(to_sql_i64).transpose()?,
        ended_at: value.ended_at.map(to_sql_i64).transpose()?,
    })
}

pub(super) fn apply_task(conn: &Connection, value: &TaskRecord) -> Result<(), WriteFailure> {
    let row = encode_task_row(value)?;
    let updated = {
        let mut update_stmt = conn
            .prepare_cached(
                "UPDATE tasks SET
                    status = ?2,
                    state_data_json = ?3,
                    sleep_until = ?4,
                    join_policy = ?5,
                    abandon_on_restart = ?6,
                    owner_task_id = ?7,
                    background = ?8,
                    abort_requested = ?9,
                    restarts = ?10,
                    started_at = ?11,
                    ended_at = ?12
                 WHERE id = ?1",
            )
            .map_err(db_err)?;
        update_stmt
            .execute(params![
                row.id_sql,
                row.status_text,
                row.state_data_json,
                row.sleep_until,
                row.join_policy,
                i64::from(value.abandon_on_restart),
                row.owner_task,
                i64::from(value.background),
                i64::from(value.abort_requested),
                i64::from(value.restarts),
                row.started_at,
                row.ended_at,
            ])
            .map_err(db_err)?
    };
    if updated > 0 {
        return Ok(());
    }

    let input_json = encode_json(&value.input)?;
    let mut insert_stmt = conn
        .prepare_cached(
            "INSERT INTO tasks (
                id, conversation_id, kind, version, input_json,
                status, state_data_json, sleep_until, join_policy, abandon_on_restart,
                owner_task_id, background, abort_requested, restarts, started_at, ended_at
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16)",
        )
        .map_err(db_err)?;
    insert_stmt
        .execute(params![
            row.id_sql,
            to_sql_i64(value.conversation_id.get())?,
            value.kind,
            i64::from(value.version),
            input_json,
            row.status_text,
            row.state_data_json,
            row.sleep_until,
            row.join_policy,
            i64::from(value.abandon_on_restart),
            row.owner_task,
            i64::from(value.background),
            i64::from(value.abort_requested),
            i64::from(value.restarts),
            row.started_at,
            row.ended_at,
        ])
        .map_err(db_err)?;
    Ok(())
}

pub(super) fn apply_submission(
    conn: &Connection,
    value: &SubmissionRecord,
) -> Result<(), WriteFailure> {
    let status_text = value.status.as_str();
    let data_json = encode_json(&value.data)?;
    let mut stmt = conn
        .prepare_cached(
            "INSERT INTO submissions (id, conversation_id, request_id, kind, status, data_json)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(id) DO UPDATE SET
                status = excluded.status,
                data_json = excluded.data_json",
        )
        .map_err(db_err)?;
    stmt.execute(params![
        to_sql_i64(value.id.get())?,
        to_sql_i64(value.conversation_id.get())?,
        value.request_id,
        value.kind,
        status_text,
        data_json,
    ])
    .map_err(|err| {
        if is_unique_violation(&err)
            && let Some(ref req_id) = value.request_id
        {
            WriteFailure::Refusal(StorageRefusal::DuplicateRequestId {
                conversation_id: value.conversation_id,
                request_id: req_id.clone(),
            })
        } else {
            WriteFailure::Fatal(db_err(err))
        }
    })?;
    Ok(())
}
