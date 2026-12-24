use serde::{Deserialize, Serialize};

pub use pcode_contracts_core::{Cursor, Page, ScanOrder};

use crate::{
    ConversationId, ConversationRecord, DocumentAddress, DocumentContent, DocumentCreate,
    DocumentId, DocumentPoint, DocumentScopeKey, EntryId, EntryRecord, Seq, StorageError,
    StorageRefusal, StoredDocument, SubmissionId, SubmissionRecord, SubmissionStatus, TaskId,
    TaskRecord, TaskStatus,
};

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ConversationQuery {
    pub owner_conversation_id: Option<ConversationId>,
    pub owner_task_id: Option<TaskId>,
    pub order: ScanOrder,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EntryQuery {
    pub conversation_id: ConversationId,
    pub min_entry_id: Option<EntryId>,
    pub max_entry_id: Option<EntryId>,
    pub order: ScanOrder,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TaskQuery {
    pub conversation_id: Option<ConversationId>,
    pub kind: Option<String>,
    pub status: Option<TaskStatus>,
    pub exclude_terminal: bool,
    pub abort_requested: Option<bool>,
    pub background: Option<bool>,
    pub order: ScanOrder,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SubmissionQuery {
    pub conversation_id: Option<ConversationId>,
    pub status: Option<SubmissionStatus>,
    pub order: ScanOrder,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DocumentQuery {
    pub scope: DocumentScopeKey,
    pub at: DocumentPoint,
    pub kind: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum StorageWrite {
    Conversation {
        value: ConversationRecord,
    },
    Entry {
        value: EntryRecord,
    },
    Task {
        value: TaskRecord,
    },
    Submission {
        value: SubmissionRecord,
    },
    DocumentCreate {
        record: DocumentCreate,
        content: DocumentContent,
    },
    DocumentCopy {
        record: DocumentCreate,
        source_id: DocumentId,
        at: DocumentPoint,
    },
    DocumentChange {
        id: DocumentId,
        content: DocumentContent,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        rev_idx: Option<u32>,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        prune_prior_revisions: bool,
    },
    DocumentRetire {
        id: DocumentId,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommitOutcome {
    Stored {
        stored: usize,
    },
    Refused {
        stored: usize,
        refused: StorageRefusal,
    },
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StorageCounters {
    pub last_seq: u64,
    pub last_conversation_id: u64,
    pub last_entry_id: u64,
    pub last_task_id: u64,
    pub last_submission_id: u64,
    pub last_document_id: u64,
}

pub trait Storage: Send + Sync {
    fn commit(
        &self,
        batches: &[&[StorageWrite]],
        receive: &mut dyn FnMut(usize, Seq),
    ) -> Result<CommitOutcome, StorageError>;

    fn commit_validated(
        &self,
        batches: &[&[StorageWrite]],
        receive: &mut dyn FnMut(usize, Seq),
    ) -> Result<CommitOutcome, StorageError> {
        self.commit(batches, receive)
    }

    fn get_conversation(
        &self,
        id: ConversationId,
    ) -> Result<Option<ConversationRecord>, StorageError>;

    fn scan_conversations(
        &self,
        query: &ConversationQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Result<Page<ConversationRecord>, StorageError>;

    fn get_entry(&self, id: EntryId) -> Result<Option<EntryRecord>, StorageError>;

    fn get_entry_seq(&self, id: EntryId) -> Result<Option<Seq>, StorageError>;

    fn scan_entries(
        &self,
        query: &EntryQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Result<Page<EntryRecord>, StorageError>;

    fn latest_active_head(
        &self,
        conversation_id: ConversationId,
    ) -> Result<Option<EntryId>, StorageError> {
        let mut cursor = None;
        loop {
            let page = self.scan_entries(
                &EntryQuery {
                    conversation_id,
                    min_entry_id: None,
                    max_entry_id: None,
                    order: ScanOrder::Descending,
                },
                128,
                cursor,
            )?;
            for entry in &page.items {
                if let Some(head) = entry.head {
                    return Ok(Some(head));
                }
            }
            match page.next {
                Some(next) => cursor = Some(next),
                None => return Ok(None),
            }
        }
    }

    fn get_task(&self, id: TaskId) -> Result<Option<TaskRecord>, StorageError>;

    fn scan_tasks(
        &self,
        query: &TaskQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Result<Page<TaskRecord>, StorageError>;

    fn get_submission(&self, id: SubmissionId) -> Result<Option<SubmissionRecord>, StorageError>;

    fn get_submission_by_request_id(
        &self,
        conversation_id: ConversationId,
        request_id: &str,
    ) -> Result<Option<SubmissionRecord>, StorageError>;

    fn scan_submissions(
        &self,
        query: &SubmissionQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Result<Page<SubmissionRecord>, StorageError>;

    fn get_document(
        &self,
        id: DocumentId,
        at: DocumentPoint,
    ) -> Result<Option<StoredDocument>, StorageError>;

    fn find_document_by_address(
        &self,
        address: &DocumentAddress,
        at: DocumentPoint,
    ) -> Result<Option<StoredDocument>, StorageError>;

    fn query_documents(&self, query: &DocumentQuery) -> Result<Vec<StoredDocument>, StorageError>;

    fn next_counters(&self) -> Result<StorageCounters, StorageError>;
}
