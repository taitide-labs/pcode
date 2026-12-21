//! Runtime-free shared domain identifiers, document addresses, task/signal primitives, and errors.

mod address;
mod ids;
mod task;

pub use address::{DocumentAddress, DocumentScopeKey};
pub use ids::{
    ConversationId, DocumentId, EntryId, ROOT_CONVERSATION_ID, Seq, SubmissionId, TaskId,
};
pub use task::{
    AbortReason, BoxFuture, ContractError, JoinPolicy, SignalDeliveryResult, SignalKey,
    SignalMemoEntry, SignalMigrateFn, SignalSpec, SignalState, SignalValidateFn, TaskBlockedReason,
    TaskOutcome, TaskOutcomeError, TaskStatus, Wake, WakeReason, signal_memo_key,
};
