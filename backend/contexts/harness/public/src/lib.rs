//! Published Language (cross-context DTOs and domain events) of the Harness bounded context.

pub mod api;
pub mod events;

pub use api::{
    AfterFailedRunPolicy, AgentState, CompactionReason, CompactionResult, CompactionSettings,
    ConversationAbortResult, ConversationView, ConversationWindow, HarnessSettings, InboxItem,
    OnAbortPolicy, QueueMode, RetrySettings, RunFailureReason, SubmissionNotify, SubmitDraft,
    SubmitOutcome, TaskGraph, TaskGraphNode, TaskGraphState, ToolExecutionMode, WhenBusy, WhenIdle,
    WithdrawnInput,
};
pub use events::HarnessEvent;
