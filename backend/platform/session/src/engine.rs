//! Single-writer Session engine with Group Commit, Key Touch Gate, Deferred Commit, and two-phase Typestate Tx.

use indexmap::IndexMap;
use pcode_backend_core::Clock;
use pcode_delta::{Change, JsonObject, Tracker};
use std::future::Future;
use std::marker::PhantomData;
use std::sync::Arc;

use crate::{
    CommitObservation, ConversationId, ConversationOwnership, ConversationRecord, DocumentAddress,
    DocumentId, DocumentScope, DocumentSpec, DocumentWatch, EntryDraft, EntryId, EntryRecord,
    SessionError, Storage, StoredDocument, SubmissionId, SubmissionRecord, TaskId, TaskRecord,
};

/// Durability timing requested for one [`Session::commit`] call (`spec.md §4.1`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Persistence {
    /// Wait until Storage durably stores and publishes the commit before resolving.
    #[default]
    Immediate,
    /// Permit holding the commit in memory up to `within_ms` when eligible (`session:INV-03`).
    Deferred { within_ms: u64 },
}

/// Options controlling one [`Session::commit`] invocation.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CommitOptions {
    /// Persistence mode (`Immediate` or `Deferred`).
    pub persistence: Persistence,
}

/// Configuration for opening a [`Session`].
pub struct SessionOptions {
    /// Deterministic or system clock for timestamps, deferred deadlines, and cache retention.
    pub clock: Arc<dyn Clock>,
    /// When true, all mutations reject with [`SessionError::ReadOnlySession`].
    pub read_only: bool,
    /// Idle cache retention window in milliseconds for unobserved documents.
    pub document_retention_ms: u64,
    /// Default flush window for deferred commits in milliseconds.
    pub default_persist_within_ms: u64,
}

impl std::fmt::Debug for SessionOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionOptions")
            .field("read_only", &self.read_only)
            .field("document_retention_ms", &self.document_retention_ms)
            .field("default_persist_within_ms", &self.default_persist_within_ms)
            .finish_non_exhaustive()
    }
}

/// Logical key tracked by the `KeyTouchGate` to prevent observing unpublished commits (`session:INV-06`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TouchKey {
    /// Conversation metadata record.
    Conversation(ConversationId),
    /// Entry record.
    Entry(EntryId),
    /// Newest entries tail of a conversation.
    ConversationTail(ConversationId),
    /// Live document address.
    DocumentAddress(DocumentAddress),
    /// Specific document incarnation.
    DocumentId(DocumentId),
    /// Task record.
    Task(TaskId),
    /// Submission record.
    Submission(SubmissionId),
    /// Conversation-scoped submission idempotency key.
    RequestId(ConversationId, String),
    /// Global barrier key touched by unkeyed scans.
    All,
}

/// Sealed outcome produced by a two-phase transaction callback (`ADR-0003`).
#[expect(dead_code, reason = "consumed by Session::commit in Commit 3")]
#[derive(Debug)]
pub struct CommitDecision<R> {
    pub(crate) output: R,
    pub(crate) staged_docs: IndexMap<DocumentId, JsonObject>,
}

/// Phase-1 async read handle (`ADR-0003`): supports keyed reads through `KeyTouchGate` and no writes.
#[derive(Debug)]
pub struct ReadTx<'tx> {
    _marker: PhantomData<&'tx ()>,
}

impl<'tx> ReadTx<'tx> {
    /// Reads a conversation record by ID.
    pub async fn conversation(
        &self,
        id: ConversationId,
    ) -> Result<Option<ConversationRecord>, SessionError> {
        let _unused = id;
        Err(SessionError::NotImplemented)
    }

    /// Reads an entry record by ID.
    pub async fn entry(&self, id: EntryId) -> Result<Option<EntryRecord>, SessionError> {
        let _unused = id;
        Err(SessionError::NotImplemented)
    }

    /// Reads a task record by ID.
    pub async fn task(&self, id: TaskId) -> Result<Option<TaskRecord>, SessionError> {
        let _unused = id;
        Err(SessionError::NotImplemented)
    }

    /// Reads a submission record by ID.
    pub async fn submission(
        &self,
        id: SubmissionId,
    ) -> Result<Option<SubmissionRecord>, SessionError> {
        let _unused = id;
        Err(SessionError::NotImplemented)
    }

    /// Reads a submission by conversation-scoped idempotency request ID.
    pub async fn submission_by_request_id(
        &self,
        conversation_id: ConversationId,
        request_id: &str,
    ) -> Result<Option<SubmissionRecord>, SessionError> {
        let _unused = (conversation_id, request_id);
        Err(SessionError::NotImplemented)
    }

    /// Reads an existing live document at `address` without creating it.
    pub async fn find_doc(
        &self,
        address: &DocumentAddress,
    ) -> Result<Option<StoredDocument>, SessionError> {
        let _unused = address;
        Err(SessionError::NotImplemented)
    }

    /// Consumes the read phase and enters the strictly synchronous write phase (`ADR-0003`).
    pub fn write<R, F>(self, f: F) -> Result<CommitDecision<R>, SessionError>
    where
        F: FnOnce(&mut WriteTx<'tx>) -> Result<R, SessionError>,
    {
        let mut w = WriteTx {
            _marker: PhantomData,
        };
        let output = f(&mut w)?;
        Ok(CommitDecision {
            output,
            staged_docs: IndexMap::new(),
        })
    }

    /// Finishes the transaction with no writes.
    #[must_use]
    pub fn read_only<R>(self, output: R) -> CommitDecision<R> {
        CommitDecision {
            output,
            staged_docs: IndexMap::new(),
        }
    }
}

/// Phase-2 strictly synchronous write handle (`ADR-0003`): cannot `.await` or read table rows.
#[derive(Debug)]
pub struct WriteTx<'tx> {
    _marker: PhantomData<&'tx ()>,
}

impl WriteTx<'_> {
    /// Allocates and creates a new conversation record.
    pub fn create_conversation(
        &mut self,
        ownership: ConversationOwnership,
    ) -> Result<ConversationId, SessionError> {
        let _unused = ownership;
        Err(SessionError::NotImplemented)
    }

    /// Forks a parent conversation at `at_entry_id`, copying parent documents per fork policy.
    pub fn fork_conversation(
        &mut self,
        parent_id: ConversationId,
        at_entry_id: EntryId,
        ownership: ConversationOwnership,
    ) -> Result<ConversationId, SessionError> {
        let _unused = (parent_id, at_entry_id, ownership);
        Err(SessionError::NotImplemented)
    }

    /// Appends an immutable entry to `conversation_id`.
    pub fn append_entry(
        &mut self,
        conversation_id: ConversationId,
        draft: EntryDraft,
    ) -> Result<EntryId, SessionError> {
        let _unused = (conversation_id, draft);
        Err(SessionError::NotImplemented)
    }

    /// Creates or replaces a task record.
    pub fn upsert_task(&mut self, record: TaskRecord) -> Result<(), SessionError> {
        let _unused = record;
        Err(SessionError::NotImplemented)
    }

    /// Creates or replaces a submission record.
    pub fn upsert_submission(&mut self, record: SubmissionRecord) -> Result<(), SessionError> {
        let _unused = record;
        Err(SessionError::NotImplemented)
    }

    /// Explicitly creates a document incarnation at `scope` (with optional family `key`).
    pub fn create_doc(
        &mut self,
        spec: &DocumentSpec,
        scope: DocumentScope,
        key: Option<String>,
    ) -> Result<DocumentId, SessionError> {
        let _unused = (spec, scope, key);
        Err(SessionError::NotImplemented)
    }

    /// Mutates a live document through a scoped [`Change`] tracker draft.
    pub fn change_doc<F>(
        &mut self,
        id: DocumentId,
        spec: &DocumentSpec,
        edit: F,
    ) -> Result<(), SessionError>
    where
        F: FnOnce(&mut Change<'_>) -> Result<(), SessionError>,
    {
        let tracker = Tracker::new(pcode_delta::JsonValue::Object(spec.initial.clone()));
        let mut draft = tracker.begin_change();
        let _unused = (id, edit(&mut draft)?);
        Err(SessionError::NotImplemented)
    }

    /// Retires an existing live document incarnation.
    pub fn retire_doc(&mut self, id: DocumentId) -> Result<(), SessionError> {
        let _unused = id;
        Err(SessionError::NotImplemented)
    }
}

/// Open durable Session owning one mutation line over a [`Storage`] backend.
pub struct Session {
    storage: Arc<dyn Storage>,
    options: SessionOptions,
}

impl std::fmt::Debug for Session {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Session")
            .field("options", &self.options)
            .finish_non_exhaustive()
    }
}

impl Session {
    /// Opens a Session over `storage`, initializing monotonic ID allocators from stored state.
    pub fn open(storage: Arc<dyn Storage>, options: SessionOptions) -> Result<Self, SessionError> {
        let _counters = storage.next_counters()?;
        Ok(Self { storage, options })
    }

    /// Executes an atomic two-phase transaction on the single mutation line.
    pub async fn commit<R, F, Fut>(
        &self,
        options: CommitOptions,
        callback: F,
    ) -> Result<R, SessionError>
    where
        R: Send + 'static,
        F: FnOnce(ReadTx<'_>) -> Fut,
        Fut: Future<Output = Result<CommitDecision<R>, SessionError>>,
    {
        let _unused = (&self.storage, &self.options, options, callback);
        Err(SessionError::NotImplemented)
    }

    /// Returns the latest committed (or held deferred) immutable snapshot of a live document.
    pub async fn snapshot_doc(
        &self,
        address: &DocumentAddress,
    ) -> Result<Option<Arc<JsonObject>>, SessionError> {
        let _unused = address;
        Err(SessionError::NotImplemented)
    }

    /// Acquires a buffered incremental [`DocumentWatch`] on `address` if present.
    pub async fn watch_doc(
        &self,
        address: &DocumentAddress,
    ) -> Result<Option<DocumentWatch>, SessionError> {
        let _unused = address;
        Err(SessionError::NotImplemented)
    }

    /// Attaches a stored-commit observer receiving line-ordered [`crate::CommitPublication`]s.
    pub fn observe_commits(&self) -> Result<CommitObservation, SessionError> {
        Err(SessionError::NotImplemented)
    }

    /// Flushes all currently held deferred document changes to Storage.
    pub async fn flush_deferred(&self) -> Result<(), SessionError> {
        Err(SessionError::NotImplemented)
    }

    /// Closes the Session, flushing held deferred writes and ending all watches.
    pub async fn close(&self) -> Result<(), SessionError> {
        Err(SessionError::NotImplemented)
    }

    /// Returns true if the Session suffered a fatal storage error and must be reopened.
    #[must_use]
    pub fn is_failed(&self) -> bool {
        false
    }
}
