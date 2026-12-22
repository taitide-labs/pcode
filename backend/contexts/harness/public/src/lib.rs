//! Published Language (cross-context DTOs, settings, and read views) of the Harness bounded context.

pub mod api;

pub use api::{
    AfterFailedRunPolicy, AgentState, CompactionReason, CompactionResult, CompactionSettings,
    ConversationAbortResult, ConversationView, ConversationWindow, HarnessSettings, InboxItem,
    OnAbortPolicy, QueueMode, RetrySettings, RunFailureReason, SubmissionNotify, SubmitDraft,
    SubmitOutcome, TaskGraph, TaskGraphNode, TaskGraphState, ToolExecutionMode, WhenBusy, WhenIdle,
    WithdrawnInput,
};
