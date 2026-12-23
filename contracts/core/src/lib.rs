#![deny(clippy::exhaustive_enums)]

mod address;
mod cancel;
mod ids;
mod policy;
mod records;
mod task;

pub use address::{DocumentAddress, DocumentScopeKey};
pub use cancel::{CancelSignal, CancelToken};
pub use ids::{
    ConversationId, DocumentId, EntryId, ROOT_CONVERSATION_ID, Seq, SubmissionId, TaskId,
};
pub use policy::{
    AbortScope, OnAbortPolicy, SelectionFilter, ToolExecutionMode, WhenBusy, WhenIdle,
};
pub use records::{
    ContextEdit, Cursor, EntryDraft, EntryHead, EntryPageQuery, EntryRecord, Page, ScanOrder,
    SubmissionNotify, SubmissionStatus, TaskRecord,
};
pub use task::{
    AbortReason, BoxFuture, ContractError, JoinPolicy, SignalDeliveryResult, SignalKey,
    SignalMemoEntry, SignalMigrateFn, SignalSpec, SignalState, SignalValidateFn, TaskBlockedReason,
    TaskOutcome, TaskOutcomeError, TaskStatus, Wake, WakeReason, signal_memo_key,
};
