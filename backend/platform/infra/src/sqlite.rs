//! SQLite WAL implementation of [`pcode_session::Storage`] with prefix-atomic multi-batch commits.

mod commit;
mod queries;
mod schema;

use pcode_session::{
    CommitOutcome, ConversationId, ConversationQuery, ConversationRecord, Cursor, DocumentAddress,
    DocumentId, DocumentPoint, DocumentQuery, EntryId, EntryQuery, EntryRecord, Page, Seq, Storage,
    StorageCounters, StorageError, StorageWrite, StoredDocument, SubmissionId, SubmissionQuery,
    SubmissionRecord, TaskId, TaskQuery, TaskRecord,
};
use rusqlite::Connection;
use std::path::Path;
use std::sync::{Mutex, MutexGuard};

/// Embedded SQLite storage backend supporting both in-memory and WAL file databases.
#[derive(Debug)]
pub struct SqliteStorage {
    conn: Mutex<Connection>,
}

impl SqliteStorage {
    /// Opens an in-memory SQLite database initialized with the session schema.
    pub fn open_in_memory() -> Result<Self, StorageError> {
        let conn = Connection::open_in_memory().map_err(schema::db_err)?;
        schema::init_schema(&conn, false)?;
        Ok(Self {
            conn: Mutex::new(conn),
        })
    }

    /// Opens a file-backed SQLite database in WAL mode initialized with the session schema.
    pub fn open_file(path: &Path) -> Result<Self, StorageError> {
        let conn = Connection::open(path).map_err(schema::db_err)?;
        schema::init_schema(&conn, true)?;
        Ok(Self {
            conn: Mutex::new(conn),
        })
    }

    fn lock_conn(&self) -> Result<MutexGuard<'_, Connection>, StorageError> {
        self.conn.lock().map_err(|_| StorageError::Backend {
            detail: "sqlite storage mutex poisoned".to_owned(),
        })
    }
}

impl Storage for SqliteStorage {
    fn commit(
        &self,
        batches: &[Vec<StorageWrite>],
        receive: &mut dyn FnMut(usize, Seq),
    ) -> Result<CommitOutcome, StorageError> {
        let result = {
            let mut conn = self.lock_conn()?;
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
        let conn = self.lock_conn()?;
        queries::get_conversation(&conn, id)
    }

    fn scan_conversations(
        &self,
        query: &ConversationQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Result<Page<ConversationRecord>, StorageError> {
        let conn = self.lock_conn()?;
        queries::scan_conversations(&conn, query, limit, cursor)
    }

    fn get_entry(&self, id: EntryId) -> Result<Option<EntryRecord>, StorageError> {
        let conn = self.lock_conn()?;
        queries::get_entry(&conn, id)
    }

    fn get_entry_seq(&self, id: EntryId) -> Result<Option<Seq>, StorageError> {
        let conn = self.lock_conn()?;
        queries::get_entry_seq(&conn, id)
    }

    fn scan_entries(
        &self,
        query: &EntryQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Result<Page<EntryRecord>, StorageError> {
        let conn = self.lock_conn()?;
        queries::scan_entries(&conn, query, limit, cursor)
    }

    fn get_task(&self, id: TaskId) -> Result<Option<TaskRecord>, StorageError> {
        let conn = self.lock_conn()?;
        queries::get_task(&conn, id)
    }

    fn scan_tasks(
        &self,
        query: &TaskQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Result<Page<TaskRecord>, StorageError> {
        let conn = self.lock_conn()?;
        queries::scan_tasks(&conn, query, limit, cursor)
    }

    fn get_submission(&self, id: SubmissionId) -> Result<Option<SubmissionRecord>, StorageError> {
        let conn = self.lock_conn()?;
        queries::get_submission(&conn, id)
    }

    fn get_submission_by_request_id(
        &self,
        conversation_id: ConversationId,
        request_id: &str,
    ) -> Result<Option<SubmissionRecord>, StorageError> {
        let conn = self.lock_conn()?;
        queries::get_submission_by_request_id(&conn, conversation_id, request_id)
    }

    fn scan_submissions(
        &self,
        query: &SubmissionQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Result<Page<SubmissionRecord>, StorageError> {
        let conn = self.lock_conn()?;
        queries::scan_submissions(&conn, query, limit, cursor)
    }

    fn get_document(
        &self,
        id: DocumentId,
        at: DocumentPoint,
    ) -> Result<Option<StoredDocument>, StorageError> {
        let conn = self.lock_conn()?;
        queries::get_document(&conn, id, at)
    }

    fn find_document_by_address(
        &self,
        address: &DocumentAddress,
        at: DocumentPoint,
    ) -> Result<Option<StoredDocument>, StorageError> {
        let conn = self.lock_conn()?;
        queries::find_document_by_address(&conn, address, at)
    }

    fn query_documents(&self, query: &DocumentQuery) -> Result<Vec<StoredDocument>, StorageError> {
        let conn = self.lock_conn()?;
        queries::query_documents(&conn, query)
    }

    fn next_counters(&self) -> Result<StorageCounters, StorageError> {
        let conn = self.lock_conn()?;
        queries::next_counters(&conn)
    }
}
