//! Zero-I/O core contract primitives: strongly typed monotonic IDs, validated document addresses,
//! multimodal model messages, fixed-point [`PicoUsd`] cost accounting, transcript records,
//! structured-concurrency task envelopes, and runtime-agnostic [`CancelToken`].

#![deny(clippy::exhaustive_enums)]

mod address;
mod cancel;
mod ids;
#[cfg(kani)]
mod kani_proofs;
mod message;
mod policy;
mod records;
mod signal;
mod task;
mod usage;

pub use address::{DocumentAddress, DocumentScopeKey};
pub use cancel::{CancelSignal, CancelToken};
pub use compact_str::CompactString;
pub use ids::{
    ConversationId, DocumentId, EntryId, ROOT_CONVERSATION_ID, Seq, SubmissionId, TaskId,
};
pub use message::{
    AssistantContentBlock, AssistantMessage, AssistantStopReason, DeferredHandle, ImageBlock,
    MessageRole, ModelMessage, ModelToolDeclaration, SystemMessage, TextBlock, ThinkingBlock,
    ToolCallBlock, ToolCallRef, ToolResultContentBlock, ToolResultMessage, UserContentBlock,
    UserMessage,
};
pub use policy::{
    AbortScope, OnAbortPolicy, SelectionFilter, ToolExecutionMode, WhenBusy, WhenIdle,
};
pub use records::{
    ContextEdit, ConversationOwner, ConversationOwnership, ConversationParent, ConversationRecord,
    Cursor, EntryDraft, EntryHead, EntryPageQuery, EntryRecord, Page, ScanOrder, SubmissionNotify,
    SubmissionStatus, TaskRecord,
};
pub use signal::{
    SignalDeliveryResult, SignalKey, SignalMemoEntry, SignalMigrateFn, SignalSpec, SignalState,
    SignalValidateFn, signal_memo_key,
};
pub use smallvec::SmallVec;
pub use task::{
    AbortReason, BoxFuture, ContractError, JoinPolicy, TaskBlockedReason, TaskEnvelopeState,
    TaskOutcome, TaskOutcomeError, TaskStatus, Wake, WakeReason,
};
pub use usage::{ModelCost, ModelUsage, PICO_PER_USD, PicoUsd};
