//! Business-agnostic durable execution session engine (five primitives).

mod context;
mod engine;
mod model;
mod scheduler;
mod storage;
mod task_graph;
mod task_runtime;
mod watch;

pub use context::{DerivedContext, EntryContribution, derive_context, visible_entries};
pub use engine::{
    CloseListenerFn, CommitDecision, CommitOptions, Persistence, ReadTx, Session, SessionOptions,
    TouchKey, WriteTx,
};
pub use model::{
    AbortReason, CheckpointFn, CheckpointInfo, ContextEdit, ConversationDocPolicy, ConversationId,
    ConversationOwner, ConversationOwnership, ConversationParent, ConversationRecord,
    DocumentAddress, DocumentContent, DocumentCreate, DocumentId, DocumentPoint, DocumentRecord,
    DocumentScope, DocumentScopeKey, DocumentScopeKind, DocumentSpec, EntryDraft, EntryHead,
    EntryId, EntryRecord, JoinPolicy, LatestForkPolicy, NextTaskState, ROOT_CONVERSATION_ID,
    RewindableForkPolicy, Seq, SessionError, SignalDeliveryResult, SignalKey, SignalMemoEntry,
    SignalMigrateFn, SignalSpec, SignalState, SignalValidateFn, StorageError, StorageRefusal,
    StoredDocument, SubmissionId, SubmissionRecord, SubmissionStatus, TaskBlockedReason,
    TaskCreateOptions, TaskEnvelopeData, TaskEnvelopeState, TaskId, TaskOutcome, TaskOutcomeError,
    TaskOwnership, TaskRecord, TaskStatus, Wake, WakeReason, signal_memo_key,
};
pub use scheduler::{AbortTaskResult, OnWakeFn, SchedulerOptions, TaskScheduler};
pub use storage::{
    CommitOutcome, ConversationQuery, Cursor, DocumentQuery, EntryQuery, MemoryStorage, Page,
    ScanOrder, Storage, StorageCounters, StorageWrite, SubmissionQuery, TaskQuery,
};
pub use task_graph::{
    SleepWakeup, compute_wake, derive_cascade_marks, derive_fail_fast_marks, detect_wait_cycle,
    evaluate_sleep_wakeup, evaluate_wait_wakeup, has_live_ordinary_owned_work,
    ordinary_conversation_live_tasks, ordinary_owned_live_tasks,
};
pub use task_runtime::{BoxFuture, TaskCleanupHook, TaskHandler, TaskRegistry, TaskRuntime};
pub use watch::{CommitObservation, CommitPublication, DocumentWatch, WatchEnd, WatchFrame};
