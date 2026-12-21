//! Domain errors for the Harness bounded context.

use pcode_session::{ConversationId, SessionError};
use thiserror::Error;

/// Domain-level errors produced by Harness workflows and built-in tasks.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum HarnessError {
    /// Conversation currently has an active run and cannot accept this request.
    #[error("conversation {} is busy", conversation_id.get())]
    ConversationBusy { conversation_id: ConversationId },

    /// Conversation is idle and caller specified `WhenIdle::Reject`.
    #[error("conversation {} is idle", conversation_id.get())]
    ConversationIdle { conversation_id: ConversationId },

    /// Reused an idempotency `request_id` for an incompatible submission kind (`harness:INV-01`).
    #[error("request id `{request_id}` already exists with a different submission kind")]
    RequestIdConflict { request_id: String },

    /// Supplied entry kind was empty or invalid.
    #[error("invalid entry kind: {detail}")]
    InvalidEntryKind { detail: String },

    /// Conversation window bounds violated `min >= 1 && max >= min`.
    #[error("invalid conversation window: min={min}, max={max}")]
    InvalidWindow { min: usize, max: usize },

    /// Underlying model provider error.
    #[error("model provider error: {detail}")]
    ModelProvider { detail: String },

    /// Underlying durable Session error.
    #[error("session error: {0}")]
    Session(#[from] SessionError),

    /// Placeholder error during Stage 3 test-first red phase.
    #[error("harness not implemented")]
    NotImplemented,
}
