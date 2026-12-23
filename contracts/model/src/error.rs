use thiserror::Error;

#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum ModelProviderError {
    #[error("retryable model error: {detail}")]
    Retryable { detail: String },

    #[error("context overflow: {detail}")]
    ContextOverflow { detail: String },

    #[error("fatal model error: {detail}")]
    Fatal { detail: String },

    #[error("model request cancelled")]
    Cancelled,

    #[error("model provider `{provider}` not registered")]
    ProviderNotFound { provider: String },

    #[error("model `{provider}/{model_id}` not found")]
    ModelNotFound { provider: String, model_id: String },

    #[error("unsupported model operation: {detail}")]
    Unsupported { detail: String },

    #[error("model router lock poisoned: {detail}")]
    LockPoisoned { detail: String },
}

impl ModelProviderError {
    pub fn retryable(detail: impl Into<String>) -> Self {
        Self::Retryable {
            detail: detail.into(),
        }
    }

    pub fn context_overflow(detail: impl Into<String>) -> Self {
        Self::ContextOverflow {
            detail: detail.into(),
        }
    }

    pub fn fatal(detail: impl Into<String>) -> Self {
        Self::Fatal {
            detail: detail.into(),
        }
    }

    pub fn unsupported(detail: impl Into<String>) -> Self {
        Self::Unsupported {
            detail: detail.into(),
        }
    }
}
