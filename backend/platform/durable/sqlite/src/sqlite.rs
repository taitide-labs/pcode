use crate::{commit, queries, schema};
use pcode_durable_core::{
    CommitOutcome, ConversationId, ConversationQuery, ConversationRecord, Cursor, DocumentAddress,
    DocumentId, DocumentPoint, DocumentQuery, EntryId, EntryQuery, EntryRecord, Page, Seq, Storage,
    StorageCounters, StorageError, StorageWrite, StoredDocument, SubmissionId, SubmissionQuery,
    SubmissionRecord, TaskId, TaskQuery, TaskRecord,
};
use rusqlite::{Connection, OpenFlags};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, MutexGuard};

const READ_POOL_SIZE: usize = 4;

#[derive(Debug)]
struct ReadPool {
    slots: Vec<Mutex<Connection>>,
    next: AtomicUsize,
}

impl ReadPool {
    fn open(path: &Path) -> Result<Self, StorageError> {
        let flags = OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX;
        let mut slots = Vec::with_capacity(READ_POOL_SIZE);
        for _ in 0..READ_POOL_SIZE {
            let conn = Connection::open_with_flags(path, flags).map_err(schema::db_err)?;
            schema::init_read_conn(&conn)?;
            slots.push(Mutex::new(conn));
        }
        Ok(Self {
            slots,
            next: AtomicUsize::new(0),
        })
    }

    fn lock_next(&self) -> Result<MutexGuard<'_, Connection>, StorageError> {
        let idx = self.next.fetch_add(1, Ordering::Relaxed) % self.slots.len();
        let slot = self.slots.get(idx).ok_or_else(|| StorageError::Backend {
            detail: "sqlite read pool is empty".to_owned(),
        })?;
        slot.lock().map_err(|err| StorageError::Backend {
            detail: format!("sqlite read pool mutex poisoned: {err}"),
        })
    }
}

#[derive(Debug)]
pub struct SqliteStorage {
    write_conn: Mutex<Connection>,
    read_pool: Option<ReadPool>,
}

impl SqliteStorage {
    pub fn open_in_memory() -> Result<Self, StorageError> {
        let conn = Connection::open_in_memory().map_err(schema::db_err)?;
        schema::init_schema(&conn, false)?;
        Ok(Self {
            write_conn: Mutex::new(conn),
            read_pool: None,
        })
    }

    pub fn open_file(path: impl AsRef<Path>) -> Result<Self, StorageError> {
        let path_ref = path.as_ref();
        let conn = Connection::open(path_ref).map_err(schema::db_err)?;
        schema::init_schema(&conn, true)?;
        let read_pool = ReadPool::open(path_ref)?;
        Ok(Self {
            write_conn: Mutex::new(conn),
            read_pool: Some(read_pool),
        })
    }

    pub fn verify_integrity(&self) -> Result<(), StorageError> {
        let conn = self.lock_write_conn()?;
        let mut stmt = conn
            .prepare("PRAGMA integrity_check")
            .map_err(schema::db_err)?;
        let mut rows = stmt.query([]).map_err(schema::db_err)?;
        while let Some(row) = rows.next().map_err(schema::db_err)? {
            let status: String = row.get(0).map_err(schema::db_err)?;
            if status != "ok" {
                return Err(StorageError::Corrupted {
                    detail: format!("sqlite integrity_check failed: {status}"),
                });
            }
        }
        let mut fk_stmt = conn
            .prepare("PRAGMA foreign_key_check")
            .map_err(schema::db_err)?;
        let mut fk_rows = fk_stmt.query([]).map_err(schema::db_err)?;
        if fk_rows.next().map_err(schema::db_err)?.is_some() {
            return Err(StorageError::Corrupted {
                detail: "sqlite foreign_key_check reported constraint violations".to_owned(),
            });
        }
        Ok(())
    }

    fn lock_write_conn(&self) -> Result<MutexGuard<'_, Connection>, StorageError> {
        self.write_conn.lock().map_err(|err| StorageError::Backend {
            detail: format!("sqlite storage write mutex poisoned: {err}"),
        })
    }

    fn lock_read_conn(&self) -> Result<MutexGuard<'_, Connection>, StorageError> {
        match &self.read_pool {
            Some(pool) => pool.lock_next(),
            None => self.lock_write_conn(),
        }
    }
}

impl Storage for SqliteStorage {
    fn commit(
        &self,
        batches: &[Vec<StorageWrite>],
        receive: &mut dyn FnMut(usize, Seq),
    ) -> Result<CommitOutcome, StorageError> {
        let result = {
            let mut conn = self.lock_write_conn()?;
            commit::commit_batches(&mut conn, batches)?
        };
        for (idx, seq) in &result.receipts {
            receive(*idx, *seq);
        }
        match result.refusal {
            None => Ok(CommitOutcome::Stored {
                stored: result.receipts.len(),
            }),
            Some(refused) => Ok(CommitOutcome::Refused {
                stored: result.receipts.len(),
                refused,
            }),
        }
    }

    fn get_conversation(
        &self,
        id: ConversationId,
    ) -> Result<Option<ConversationRecord>, StorageError> {
        let conn = self.lock_read_conn()?;
        queries::get_conversation(&conn, id)
    }

    fn scan_conversations(
        &self,
        query: &ConversationQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Result<Page<ConversationRecord>, StorageError> {
        let conn = self.lock_read_conn()?;
        queries::scan_conversations(&conn, query, limit, cursor)
    }

    fn get_entry(&self, id: EntryId) -> Result<Option<EntryRecord>, StorageError> {
        let conn = self.lock_read_conn()?;
        queries::get_entry(&conn, id)
    }

    fn get_entry_seq(&self, id: EntryId) -> Result<Option<Seq>, StorageError> {
        let conn = self.lock_read_conn()?;
        queries::get_entry_seq(&conn, id)
    }

    fn scan_entries(
        &self,
        query: &EntryQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Result<Page<EntryRecord>, StorageError> {
        let conn = self.lock_read_conn()?;
        queries::scan_entries(&conn, query, limit, cursor)
    }

    fn latest_active_head(
        &self,
        conversation_id: ConversationId,
    ) -> Result<Option<EntryId>, StorageError> {
        let conn = self.lock_read_conn()?;
        queries::latest_active_head(&conn, conversation_id)
    }

    fn get_task(&self, id: TaskId) -> Result<Option<TaskRecord>, StorageError> {
        let conn = self.lock_read_conn()?;
        queries::get_task(&conn, id)
    }

    fn scan_tasks(
        &self,
        query: &TaskQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Result<Page<TaskRecord>, StorageError> {
        let conn = self.lock_read_conn()?;
        queries::scan_tasks(&conn, query, limit, cursor)
    }

    fn get_submission(&self, id: SubmissionId) -> Result<Option<SubmissionRecord>, StorageError> {
        let conn = self.lock_read_conn()?;
        queries::get_submission(&conn, id)
    }

    fn get_submission_by_request_id(
        &self,
        conversation_id: ConversationId,
        request_id: &str,
    ) -> Result<Option<SubmissionRecord>, StorageError> {
        let conn = self.lock_read_conn()?;
        queries::get_submission_by_request_id(&conn, conversation_id, request_id)
    }

    fn scan_submissions(
        &self,
        query: &SubmissionQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Result<Page<SubmissionRecord>, StorageError> {
        let conn = self.lock_read_conn()?;
        queries::scan_submissions(&conn, query, limit, cursor)
    }

    fn get_document(
        &self,
        id: DocumentId,
        at: DocumentPoint,
    ) -> Result<Option<StoredDocument>, StorageError> {
        let conn = self.lock_read_conn()?;
        queries::get_document(&conn, id, at)
    }

    fn find_document_by_address(
        &self,
        address: &DocumentAddress,
        at: DocumentPoint,
    ) -> Result<Option<StoredDocument>, StorageError> {
        let conn = self.lock_read_conn()?;
        queries::find_document_by_address(&conn, address, at)
    }

    fn query_documents(&self, query: &DocumentQuery) -> Result<Vec<StoredDocument>, StorageError> {
        let conn = self.lock_read_conn()?;
        queries::query_documents(&conn, query)
    }

    fn next_counters(&self) -> Result<StorageCounters, StorageError> {
        let conn = self.lock_write_conn()?;
        queries::next_counters(&conn)
    }
}
