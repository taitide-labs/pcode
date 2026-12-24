use thiserror::Error;

/// Validation errors returned when constructing or deserializing a [`crate::ModelRef`].
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum ModelRefError {
    /// Provider name was empty or whitespace-only.
    #[error("model provider must be non-empty")]
    EmptyProvider,

    /// Model identifier was empty or whitespace-only.
    #[error("model id must be non-empty")]
    EmptyModelId,

    /// Provider name contained a `/` separator, breaking `provider/model_id` parsing.
    #[error("model provider `{provider}` must not contain '/'")]
    InvalidProviderSeparator { provider: String },

    /// Either provider or model id contained a NUL byte.
    #[error("model reference must not contain NUL bytes")]
    ContainsNul,
}

/// Structured errors returned by [`crate::ModelProvider`] and [`crate::ModelRouter`].
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum ModelProviderError {
    /// Transient failure eligible for durable exponential backoff retry.
    #[error("retryable model error: {detail}")]
    Retryable { detail: String },

    /// Context window exceeded; eligible for overflow compaction.
    #[error("context overflow: {detail}")]
    ContextOverflow { detail: String },

    /// Non-retryable provider or configuration failure.
    #[error("fatal model error: {detail}")]
    Fatal { detail: String },

    /// Request aborted via [`crate::CancelToken`].
    #[error("model request cancelled")]
    Cancelled,

    /// Target provider key is not registered in [`crate::ModelRouter`].
    #[error("model provider `{provider}` not registered")]
    ProviderNotFound { provider: String },

    /// Target model identifier is unknown to the registered provider.
    #[error("model `{provider}/{model_id}` not found")]
    ModelNotFound { provider: String, model_id: String },

    /// Provider does not support the requested operation.
    #[error("unsupported model operation: {detail}")]
    Unsupported { detail: String },

    /// Internal router synchronization primitive was poisoned.
    #[error("model router lock poisoned: {detail}")]
    LockPoisoned { detail: String },

    /// Invalid model reference encountered during routing or metadata conversion.
    #[error("invalid model reference: {0}")]
    InvalidModelRef(#[from] ModelRefError),
}

/// Exhaustive scheduling disposition derived from [`ModelProviderError`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[expect(
    clippy::exhaustive_enums,
    reason = "closed five-way scheduling disposition for model provider errors"
)]
pub enum ModelProviderErrorKind {
    /// Request was cancelled by the caller's cancel token.
    Cancelled,
    /// Target provider or model identifier could not be resolved.
    MissingModel,
    /// Prompt exceeded the model's context window and may be recovered via compaction.
    ContextOverflow,
    /// Transient failure eligible for backoff retry.
    Retryable,
    /// Non-retryable failure that should fail the run immediately.
    Fatal,
}

impl ModelProviderError {
    /// Classifies this error into its exhaustive scheduling disposition.
    #[must_use]
    pub const fn kind(&self) -> ModelProviderErrorKind {
        match self {
            Self::Cancelled => ModelProviderErrorKind::Cancelled,
            Self::ProviderNotFound { .. } | Self::ModelNotFound { .. } => {
                ModelProviderErrorKind::MissingModel
            }
            Self::ContextOverflow { .. } => ModelProviderErrorKind::ContextOverflow,
            Self::Retryable { .. } => ModelProviderErrorKind::Retryable,
            Self::Fatal { .. }
            | Self::Unsupported { .. }
            | Self::LockPoisoned { .. }
            | Self::InvalidModelRef(_) => ModelProviderErrorKind::Fatal,
        }
    }

    /// Returns the raw diagnostic detail carried by detail-bearing variants, or `None` otherwise.
    #[must_use]
    pub fn detail(&self) -> Option<&str> {
        match self {
            Self::Retryable { detail }
            | Self::ContextOverflow { detail }
            | Self::Fatal { detail }
            | Self::Unsupported { detail }
            | Self::LockPoisoned { detail } => Some(detail.as_str()),
            Self::Cancelled
            | Self::ProviderNotFound { .. }
            | Self::ModelNotFound { .. }
            | Self::InvalidModelRef(_) => None,
        }
    }

    /// Creates a [`Self::Retryable`] error with diagnostic detail.
    pub fn retryable(detail: impl Into<String>) -> Self {
        Self::Retryable {
            detail: detail.into(),
        }
    }

    /// Creates a [`Self::ContextOverflow`] error with diagnostic detail.
    pub fn context_overflow(detail: impl Into<String>) -> Self {
        Self::ContextOverflow {
            detail: detail.into(),
        }
    }

    /// Creates a [`Self::Fatal`] error with diagnostic detail.
    pub fn fatal(detail: impl Into<String>) -> Self {
        Self::Fatal {
            detail: detail.into(),
        }
    }

    /// Creates an [`Self::Unsupported`] error with diagnostic detail.
    pub fn unsupported(detail: impl Into<String>) -> Self {
        Self::Unsupported {
            detail: detail.into(),
        }
    }
}
