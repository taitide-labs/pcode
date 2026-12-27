mod documents;
mod records;

use pcode_durable_core::{Seq, StorageError, StorageRefusal, StorageWrite, TaskId};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use std::collections::BTreeMap;

use crate::schema::{db_err, from_sql_u64, to_sql_i64};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ValidationMode {
    Strict,
    Validated,
}

pub(super) enum WriteFailure {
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

enum FastPathResult {
    Committed(BatchCommitResult),
    NeedsSlowReplay,
}

fn read_last_seq(conn: &Connection) -> Result<u64, StorageError> {
    let mut stmt = conn
        .prepare_cached("SELECT value FROM meta WHERE key = 'last_seq'")
        .map_err(db_err)?;
    let raw: i64 = stmt.query_row([], |r| r.get(0)).map_err(db_err)?;
    from_sql_u64(raw)
}

fn update_last_seq(conn: &Connection, last_seq: u64) -> Result<(), StorageError> {
    let mut stmt = conn
        .prepare_cached("UPDATE meta SET value = ?1 WHERE key = 'last_seq'")
        .map_err(db_err)?;
    stmt.execute(params![to_sql_i64(last_seq)?])
        .map_err(db_err)?;
    Ok(())
}

fn next_batch_seq(last_seq: u64) -> Result<(u64, Seq), StorageRefusal> {
    let Some(next_raw) = last_seq.checked_add(1) else {
        return Err(StorageRefusal::InvalidReference {
            detail: "sequence number overflow".to_owned(),
        });
    };
    let Some(seq) = Seq::new(next_raw) else {
        return Err(StorageRefusal::InvalidReference {
            detail: "sequence number overflow".to_owned(),
        });
    };
    Ok((next_raw, seq))
}

fn apply_batch_writes(
    conn: &Connection,
    seq: Seq,
    batch: &[StorageWrite],
    mode: ValidationMode,
) -> Result<(), WriteFailure> {
    if batch.len() <= 1 {
        for write in batch {
            apply_write_sql(conn, seq, write, mode)?;
        }
        return Ok(());
    }
    let mut last_task_idx: BTreeMap<TaskId, usize> = BTreeMap::new();
    for (idx, write) in batch.iter().enumerate() {
        if let StorageWrite::Task { value } = write {
            last_task_idx.insert(value.id, idx);
        }
    }
    for (idx, write) in batch.iter().enumerate() {
        if let StorageWrite::Task { value } = write
            && last_task_idx.get(&value.id) != Some(&idx)
        {
            continue;
        }
        apply_write_sql(conn, seq, write, mode)?;
    }
    Ok(())
}

fn commit_batches_fast(
    conn: &mut Connection,
    batches: &[&[StorageWrite]],
    mode: ValidationMode,
) -> Result<FastPathResult, StorageError> {
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(db_err)?;

    let mut last_seq = read_last_seq(&tx)?;
    let mut receipts = Vec::with_capacity(batches.len());

    for (idx, batch) in batches.iter().enumerate() {
        if batch.is_empty() {
            if idx == 0 {
                return Ok(FastPathResult::Committed(BatchCommitResult {
                    receipts: Vec::new(),
                    refusal: Some(StorageRefusal::EmptyBatch),
                }));
            }
            drop(tx);
            return Ok(FastPathResult::NeedsSlowReplay);
        }
        let (next_raw, seq) = match next_batch_seq(last_seq) {
            Ok(pair) => pair,
            Err(err) => {
                if idx == 0 {
                    return Ok(FastPathResult::Committed(BatchCommitResult {
                        receipts: Vec::new(),
                        refusal: Some(err),
                    }));
                }
                drop(tx);
                return Ok(FastPathResult::NeedsSlowReplay);
            }
        };

        match apply_batch_writes(&tx, seq, batch, mode) {
            Ok(()) => {
                last_seq = next_raw;
                receipts.push((idx, seq));
            }
            Err(WriteFailure::Refusal(err)) => {
                if idx == 0 {
                    return Ok(FastPathResult::Committed(BatchCommitResult {
                        receipts: Vec::new(),
                        refusal: Some(err),
                    }));
                }
                drop(tx);
                return Ok(FastPathResult::NeedsSlowReplay);
            }
            Err(WriteFailure::Fatal(err)) => return Err(err),
        }
    }

    if !receipts.is_empty() {
        update_last_seq(&tx, last_seq)?;
    }
    tx.commit().map_err(db_err)?;
    Ok(FastPathResult::Committed(BatchCommitResult {
        receipts,
        refusal: None,
    }))
}

fn commit_batches_slow(
    conn: &mut Connection,
    batches: &[&[StorageWrite]],
    mode: ValidationMode,
) -> Result<BatchCommitResult, StorageError> {
    let mut tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(db_err)?;

    let mut last_seq = read_last_seq(&tx)?;
    let mut receipts = Vec::with_capacity(batches.len());
    let mut refusal = None;

    for (idx, batch) in batches.iter().enumerate() {
        if batch.is_empty() {
            refusal = Some(StorageRefusal::EmptyBatch);
            break;
        }
        let (next_raw, seq) = match next_batch_seq(last_seq) {
            Ok(pair) => pair,
            Err(err) => {
                refusal = Some(err);
                break;
            }
        };

        let sp = tx.savepoint().map_err(db_err)?;
        match apply_batch_writes(&sp, seq, batch, mode) {
            Ok(()) => {
                sp.commit().map_err(db_err)?;
                last_seq = next_raw;
                receipts.push((idx, seq));
            }
            Err(WriteFailure::Refusal(err)) => {
                drop(sp);
                refusal = Some(err);
                break;
            }
            Err(WriteFailure::Fatal(err)) => return Err(err),
        }
    }

    if !receipts.is_empty() {
        update_last_seq(&tx, last_seq)?;
    }
    tx.commit().map_err(db_err)?;
    Ok(BatchCommitResult { receipts, refusal })
}

pub(super) fn commit_batches(
    conn: &mut Connection,
    batches: &[&[StorageWrite]],
    mode: ValidationMode,
) -> Result<BatchCommitResult, StorageError> {
    match commit_batches_fast(conn, batches, mode)? {
        FastPathResult::Committed(res) => Ok(res),
        FastPathResult::NeedsSlowReplay => commit_batches_slow(conn, batches, mode),
    }
}

pub(super) fn row_exists(conn: &Connection, sql: &str, id: u64) -> Result<bool, WriteFailure> {
    let mut stmt = conn.prepare_cached(sql).map_err(db_err)?;
    let exists: Option<i64> = stmt
        .query_row(params![to_sql_i64(id)?], |r| r.get(0))
        .optional()
        .map_err(db_err)?;
    Ok(exists.is_some())
}

fn apply_write_sql(
    conn: &Connection,
    seq: Seq,
    write: &StorageWrite,
    mode: ValidationMode,
) -> Result<(), WriteFailure> {
    match write {
        StorageWrite::Conversation { value } => records::apply_conversation(conn, value, mode),
        StorageWrite::Entry { value } => records::apply_entry(conn, seq, value, mode),
        StorageWrite::Task { value } => records::apply_task(conn, value),
        StorageWrite::Submission { value } => records::apply_submission(conn, value),
        StorageWrite::DocumentCreate { record, content } => {
            documents::apply_doc_create(conn, seq, record, content)
        }
        StorageWrite::DocumentCopy {
            record,
            source_id,
            at,
        } => documents::apply_doc_copy(conn, seq, record, *source_id, *at),
        StorageWrite::DocumentChange {
            id,
            content,
            rev_idx,
            prune_prior_revisions,
        } => documents::apply_doc_change(
            conn,
            seq,
            *id,
            content,
            *rev_idx,
            *prune_prior_revisions,
            mode,
        ),
        StorageWrite::DocumentRetire { id } => documents::apply_doc_retire(conn, seq, *id),
    }
}
