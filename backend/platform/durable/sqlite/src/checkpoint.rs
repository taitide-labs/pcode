use pcode_durable_core::StorageError;
use rusqlite::{Connection, OpenFlags};
use std::path::Path;
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crate::schema;

const BUSY_RETRY_INTERVAL: Duration = Duration::from_millis(250);
const CHECKPOINT_COMMIT_THRESHOLD: u64 = 32;
const CHECKPOINT_INTERVAL: Duration = Duration::from_millis(250);
const TRUNCATE_HIGH_WATER_FRAMES: i64 = 256;
const TRUNCATE_EVERY_CYCLES: u64 = 8;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CheckpointResult {
    pub busy: i64,
    pub log: i64,
    pub checkpointed: i64,
}

#[derive(Debug, Default)]
struct WorkerState {
    pending_commits: u64,
    first_pending_at: Option<Instant>,
    stop: bool,
}

#[derive(Debug)]
pub(super) struct CheckpointWorker {
    conn: Arc<Mutex<Connection>>,
    signal: Arc<(Mutex<WorkerState>, Condvar)>,
    last: Arc<Mutex<Option<CheckpointResult>>>,
    handle: Option<JoinHandle<()>>,
}

impl CheckpointWorker {
    pub(super) fn spawn(
        path: &Path,
        last: Arc<Mutex<Option<CheckpointResult>>>,
    ) -> Result<Self, StorageError> {
        let flags = OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX;
        let conn = Connection::open_with_flags(path, flags).map_err(schema::db_err)?;
        schema::init_checkpoint_conn(&conn)?;
        let conn = Arc::new(Mutex::new(conn));
        let signal = Arc::new((Mutex::new(WorkerState::default()), Condvar::new()));

        let worker_conn = Arc::clone(&conn);
        let worker_signal = Arc::clone(&signal);
        let worker_last = Arc::clone(&last);

        let handle = thread::Builder::new()
            .name("pcode-sqlite-checkpoint".to_owned())
            .spawn(move || {
                checkpoint_loop(&worker_conn, &worker_signal, &worker_last);
            })
            .map_err(|err| StorageError::Backend {
                detail: format!("failed to spawn sqlite checkpoint worker: {err}"),
            })?;

        Ok(Self {
            conn,
            signal,
            last,
            handle: Some(handle),
        })
    }

    pub(super) fn notify_commit(&self) {
        let (lock, cvar) = &*self.signal;
        if let Ok(mut state) = lock.lock() {
            let next = state.pending_commits.saturating_add(1);
            state.pending_commits = next;
            if state.first_pending_at.is_none() {
                state.first_pending_at = Some(Instant::now());
            }
            if next >= CHECKPOINT_COMMIT_THRESHOLD {
                cvar.notify_one();
            }
        }
    }

    pub(super) fn checkpoint_passive(&self) -> Result<CheckpointResult, StorageError> {
        let conn = self.conn.lock().map_err(|err| StorageError::Backend {
            detail: format!("sqlite checkpoint connection mutex poisoned: {err}"),
        })?;
        let result = run_checkpoint_passive(&conn)?;
        record_last_checkpoint(&self.last, result);
        Ok(result)
    }

    pub(super) fn checkpoint_truncate(&self) -> Result<CheckpointResult, StorageError> {
        let conn = self.conn.lock().map_err(|err| StorageError::Backend {
            detail: format!("sqlite checkpoint connection mutex poisoned: {err}"),
        })?;
        let result = run_checkpoint_truncate(&conn)?;
        record_last_checkpoint(&self.last, result);
        Ok(result)
    }

    pub(super) fn shutdown(&mut self) {
        let (lock, cvar) = &*self.signal;
        if let Ok(mut state) = lock.lock() {
            state.stop = true;
            cvar.notify_all();
        }
        if let Some(handle) = self.handle.take()
            && handle.join().is_err()
        {}
    }
}

pub(super) fn run_checkpoint_passive(conn: &Connection) -> Result<CheckpointResult, StorageError> {
    conn.query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |row| {
        Ok(CheckpointResult {
            busy: row.get(0)?,
            log: row.get(1)?,
            checkpointed: row.get(2)?,
        })
    })
    .map_err(schema::db_err)
}

pub(super) fn run_checkpoint_truncate(conn: &Connection) -> Result<CheckpointResult, StorageError> {
    conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| {
        Ok(CheckpointResult {
            busy: row.get(0)?,
            log: row.get(1)?,
            checkpointed: row.get(2)?,
        })
    })
    .map_err(schema::db_err)
}

pub(super) fn record_last_checkpoint(
    slot: &Mutex<Option<CheckpointResult>>,
    result: CheckpointResult,
) {
    if let Ok(mut guard) = slot.lock() {
        *guard = Some(result);
    }
}

fn checkpoint_wait_timeout(state: &WorkerState, retry_needed: bool) -> Option<Duration> {
    let pending_wait = state
        .first_pending_at
        .map(|started| CHECKPOINT_INTERVAL.saturating_sub(started.elapsed()));
    match (pending_wait, retry_needed) {
        (Some(pending), true) => Some(pending.min(BUSY_RETRY_INTERVAL)),
        (Some(pending), false) => Some(pending),
        (None, true) => Some(BUSY_RETRY_INTERVAL),
        (None, false) => None,
    }
}

fn checkpoint_loop(
    conn: &Mutex<Connection>,
    signal: &(Mutex<WorkerState>, Condvar),
    last: &Mutex<Option<CheckpointResult>>,
) {
    let (lock, cvar) = signal;
    let mut retry_needed = false;
    let mut passive_cycles: u64 = 0;

    loop {
        let mut final_checkpoint = false;
        let Ok(mut state) = lock.lock() else {
            return;
        };
        loop {
            if state.stop {
                final_checkpoint = true;
                state.pending_commits = 0;
                state.first_pending_at = None;
                break;
            }
            let threshold_hit = state.pending_commits >= CHECKPOINT_COMMIT_THRESHOLD;
            let interval_hit = state
                .first_pending_at
                .is_some_and(|started| started.elapsed() >= CHECKPOINT_INTERVAL);
            if threshold_hit || interval_hit {
                state.pending_commits = 0;
                state.first_pending_at = None;
                break;
            }
            let Some(wait_dur) = checkpoint_wait_timeout(&state, retry_needed) else {
                let Ok(next_state) = cvar.wait(state) else {
                    return;
                };
                state = next_state;
                continue;
            };
            let Ok((next_state, timeout)) = cvar.wait_timeout(state, wait_dur) else {
                return;
            };
            state = next_state;
            if timeout.timed_out() && !state.stop {
                state.pending_commits = 0;
                state.first_pending_at = None;
                break;
            }
        }
        drop(state);

        if let Ok(guard) = conn.lock() {
            if final_checkpoint {
                if let Ok(result) = run_checkpoint_truncate(&guard) {
                    record_last_checkpoint(last, result);
                }
                return;
            }
            if let Ok(result) = run_checkpoint_passive(&guard) {
                passive_cycles = passive_cycles.saturating_add(1);
                let should_truncate = result.busy == 0
                    && (result.log >= TRUNCATE_HIGH_WATER_FRAMES
                        || passive_cycles >= TRUNCATE_EVERY_CYCLES);
                if should_truncate {
                    passive_cycles = 0;
                    if let Ok(trunc) = run_checkpoint_truncate(&guard) {
                        retry_needed = trunc.busy > 0 || trunc.checkpointed < trunc.log;
                        record_last_checkpoint(last, trunc);
                        continue;
                    }
                }
                retry_needed = result.busy > 0 || result.checkpointed < result.log;
                record_last_checkpoint(last, result);
            }
        } else if final_checkpoint {
            return;
        }
    }
}
