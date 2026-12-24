use pcode_durable_core::StorageError;
use rusqlite::{Connection, OpenFlags};
use std::path::Path;
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use crate::schema;

const BUSY_RETRY_INTERVAL: Duration = Duration::from_millis(250);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CheckpointResult {
    pub busy: i64,
    pub log: i64,
    pub checkpointed: i64,
}

#[derive(Debug, Default)]
struct WorkerState {
    pending_commit: bool,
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
            state.pending_commit = true;
            cvar.notify_one();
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

pub(super) fn record_last_checkpoint(
    slot: &Mutex<Option<CheckpointResult>>,
    result: CheckpointResult,
) {
    if let Ok(mut guard) = slot.lock() {
        *guard = Some(result);
    }
}

fn checkpoint_loop(
    conn: &Mutex<Connection>,
    signal: &(Mutex<WorkerState>, Condvar),
    last: &Mutex<Option<CheckpointResult>>,
) {
    let (lock, cvar) = signal;
    let mut retry_needed = false;

    loop {
        let Ok(mut state) = lock.lock() else {
            return;
        };
        loop {
            if state.stop {
                return;
            }
            if state.pending_commit {
                state.pending_commit = false;
                break;
            }
            if retry_needed {
                let Ok((next_state, timeout)) = cvar.wait_timeout(state, BUSY_RETRY_INTERVAL)
                else {
                    return;
                };
                state = next_state;
                if state.stop {
                    return;
                }
                if state.pending_commit || timeout.timed_out() {
                    state.pending_commit = false;
                    break;
                }
            } else {
                let Ok(next_state) = cvar.wait(state) else {
                    return;
                };
                state = next_state;
            }
        }
        drop(state);

        if let Ok(guard) = conn.lock()
            && let Ok(result) = run_checkpoint_passive(&guard)
        {
            retry_needed = result.busy > 0 || result.checkpointed < result.log;
            record_last_checkpoint(last, result);
        }
    }
}
