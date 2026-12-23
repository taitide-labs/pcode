use pcode_durable_core::{ConversationId, SessionError};
use pcode_extension::ExtensionError;
use thiserror::Error;

#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum HarnessError {
    #[error("conversation {} is busy", conversation_id.get())]
    ConversationBusy { conversation_id: ConversationId },

    #[error("conversation {} is idle", conversation_id.get())]
    ConversationIdle { conversation_id: ConversationId },

    #[error("request id `{request_id}` already exists with a different submission kind")]
    RequestIdConflict { request_id: String },

    #[error("invalid entry kind: {detail}")]
    InvalidEntryKind { detail: String },

    #[error("invalid request id: {detail}")]
    InvalidRequestId { detail: String },

    #[error("invalid conversation window: min={min}, max={max}")]
    InvalidWindow { min: usize, max: usize },

    #[error("model provider error: {detail}")]
    ModelProvider { detail: String },

    #[error("extension error: {0}")]
    Extension(#[from] ExtensionError),

    #[error("session error: {0}")]
    Session(#[from] SessionError),
}
