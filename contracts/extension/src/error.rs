use pcode_contracts_core::ContractError;
use pcode_model::ModelProviderError;
use std::sync::Arc;
use thiserror::Error;

/// Structured error type returned across extension boundaries.
#[derive(Debug, Clone, Error)]
#[non_exhaustive]
pub enum ExtensionError {
    #[error("extension operation unsupported: {detail}")]
    Unsupported { detail: String },

    #[error("extension context unavailable: {detail}")]
    Unavailable { detail: String },

    #[error("invalid extension input: {detail}")]
    InvalidInput { detail: String },

    #[error("extension serialization error: {detail}")]
    Serialization {
        detail: String,
        #[source]
        source: Option<Arc<serde_json::Error>>,
    },

    #[error("extension execution error: {detail}")]
    Execution { detail: String },

    #[error("extension contract error: {0}")]
    Contract(#[from] ContractError),

    #[error("extension model error: {0}")]
    Model(#[from] ModelProviderError),
}

impl ExtensionError {
    pub fn unsupported(detail: impl Into<String>) -> Self {
        Self::Unsupported {
            detail: detail.into(),
        }
    }

    pub fn unavailable(detail: impl Into<String>) -> Self {
        Self::Unavailable {
            detail: detail.into(),
        }
    }

    pub fn invalid_input(detail: impl Into<String>) -> Self {
        Self::InvalidInput {
            detail: detail.into(),
        }
    }

    pub fn serialization(detail: impl Into<String>) -> Self {
        Self::Serialization {
            detail: detail.into(),
            source: None,
        }
    }

    pub fn execution(detail: impl Into<String>) -> Self {
        Self::Execution {
            detail: detail.into(),
        }
    }
}

impl PartialEq for ExtensionError {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Unsupported { detail: lhs }, Self::Unsupported { detail: rhs })
            | (Self::Unavailable { detail: lhs }, Self::Unavailable { detail: rhs })
            | (Self::InvalidInput { detail: lhs }, Self::InvalidInput { detail: rhs })
            | (Self::Serialization { detail: lhs, .. }, Self::Serialization { detail: rhs, .. })
            | (Self::Execution { detail: lhs }, Self::Execution { detail: rhs }) => lhs == rhs,
            (Self::Contract(lhs), Self::Contract(rhs)) => lhs == rhs,
            (Self::Model(lhs), Self::Model(rhs)) => lhs == rhs,
            (
                Self::Unsupported { .. }
                | Self::Unavailable { .. }
                | Self::InvalidInput { .. }
                | Self::Serialization { .. }
                | Self::Execution { .. }
                | Self::Contract(_)
                | Self::Model(_),
                _,
            ) => false,
        }
    }
}

impl Eq for ExtensionError {}

impl From<serde_json::Error> for ExtensionError {
    fn from(err: serde_json::Error) -> Self {
        Self::Serialization {
            detail: err.to_string(),
            source: Some(Arc::new(err)),
        }
    }
}
