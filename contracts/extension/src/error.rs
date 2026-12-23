use pcode_contracts_core::ContractError;
use pcode_model::ModelProviderError;
use thiserror::Error;

#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum ExtensionError {
    #[error("extension operation unsupported: {detail}")]
    Unsupported { detail: String },

    #[error("extension context unavailable: {detail}")]
    Unavailable { detail: String },

    #[error("invalid extension input: {detail}")]
    InvalidInput { detail: String },

    #[error("extension serialization error: {detail}")]
    Serialization { detail: String },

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
        }
    }

    pub fn execution(detail: impl Into<String>) -> Self {
        Self::Execution {
            detail: detail.into(),
        }
    }
}

impl From<serde_json::Error> for ExtensionError {
    fn from(err: serde_json::Error) -> Self {
        Self::Serialization {
            detail: err.to_string(),
        }
    }
}
