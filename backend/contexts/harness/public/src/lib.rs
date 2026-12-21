//! Published Language (cross-context DTOs and domain events) of the Harness bounded context.

pub mod api;
pub mod events;

pub use api::{
    AfterFailedRunPolicy, AgentState, CompactionReason, CompactionResult, ConversationAbortResult,
    ConversationView, ConversationWindow, HarnessSettings, InboxItem, OnAbortPolicy, QueueMode,
    SubmissionNotify, SubmitDraft, SubmitOutcome, TaskGraph, TaskGraphNode, TaskGraphState,
    WhenBusy, WhenIdle, WithdrawnInput,
};
pub use events::HarnessEvent;
