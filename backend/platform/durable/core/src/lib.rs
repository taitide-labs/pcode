mod active_graph;
mod document;
mod entries;
mod error;
#[cfg(kani)]
mod kani_proofs;
mod records;
mod storage;
mod task;
mod task_graph;

pub use active_graph::{ActiveTaskGraph, PrefixCommitOutcome, PrefixDurabilityState};
pub use document::{
    CheckpointFn, CheckpointInfo, ConversationDocPolicy, DocumentAddress, DocumentContent,
    DocumentCreate, DocumentPoint, DocumentRecord, DocumentScope, DocumentScopeKey,
    DocumentScopeKind, DocumentSpec, LatestForkPolicy, RewindableForkPolicy, StoredDocument,
};
pub use entries::visible_entries;
pub use error::{SessionError, StorageError, StorageRefusal};
pub use pcode_contracts_core::{
    AbortScope, BoxFuture, CancelSignal, CancelToken, ContractError, ConversationId, DocumentId,
    EntryId, EntryPageQuery, ROOT_CONVERSATION_ID, Seq, SubmissionId, SubmissionNotify, TaskId,
};
pub use records::{
    CompactString, ContextEdit, ConversationOwner, ConversationOwnership, ConversationParent,
    ConversationRecord, EntryDraft, EntryHead, EntryRecord, ModelMessage, SmallVec,
    SubmissionRecord, SubmissionStatus, TaskRecord, TaskStatus,
};
pub use storage::{
    CommitOutcome, ConversationQuery, Cursor, DocumentQuery, EntryQuery, Page, ScanOrder, Storage,
    StorageCounters, StorageWrite, SubmissionQuery, TaskQuery,
};
pub use task::{
    AbortReason, JoinPolicy, NextTaskState, SignalDeliveryResult, SignalKey, SignalMemoEntry,
    SignalMigrateFn, SignalSpec, SignalState, SignalValidateFn, TaskBlockedReason,
    TaskCreateOptions, TaskEnvelopeState, TaskOutcome, TaskOutcomeError, TaskOwnership, Wake,
    WakeReason, signal_memo_key,
};
pub use task_graph::{
    SleepWakeup, compute_wake, derive_cascade_marks, derive_fail_fast_marks, detect_wait_cycle,
    evaluate_sleep_wakeup, evaluate_wait_wakeup, has_live_ordinary_owned_work,
    ordinary_conversation_live_tasks, ordinary_owned_live_tasks, reached_conversations,
};
