mod output;
mod run;
mod stream;

use std::io::{self, Write};
use std::path::PathBuf;

use pcode_coding_std::{LocalExecutionEnvError, ProjectTrustError};
use pcode_contracts_core::ConversationId;
use pcode_harness_domain::HarnessError;
use pcode_model_providers::OpenAiConfigError;
use thiserror::Error;

pub use run::{run_with_io, run_with_openai_config_and_io};

#[derive(Debug, Error)]
#[non_exhaustive]
pub enum CliError {
    #[error("invalid arguments: {detail}")]
    InvalidArgs { detail: String },

    #[error("missing prompt; pass `-p <prompt>` or positional prompt text")]
    MissingPrompt,

    #[error("failed to configure OpenAI provider: {0}")]
    OpenAiConfig(#[from] OpenAiConfigError),

    #[error("failed to initialize coding-std environment: {0}")]
    CodingEnv(#[from] LocalExecutionEnvError),

    #[error("failed to persist project trust: {0}")]
    TrustLedger(#[from] ProjectTrustError),

    #[error("harness error: {0}")]
    Harness(#[from] HarnessError),

    #[error("conversation {id} was not found")]
    ConversationNotFound { id: ConversationId },

    #[error("no existing root conversation found to continue")]
    NoConversationToContinue,

    #[error("submission {submission_id} failed: {detail}")]
    SubmissionUnanswered { submission_id: u64, detail: String },

    #[error("interrupted by signal")]
    Interrupted,

    #[error("failed to prepare session directory `{path}`: {source}")]
    SessionDir {
        path: PathBuf,
        #[source]
        source: io::Error,
    },

    #[error("I/O error: {0}")]
    Io(#[from] io::Error),

    #[error("JSON serialization error: {0}")]
    Json(#[from] serde_json::Error),
}

pub(crate) fn write_json_line<T: serde::Serialize>(
    out: &mut dyn Write,
    value: &T,
) -> Result<(), CliError> {
    serde_json::to_writer(&mut *out, value)?;
    out.write_all(b"\n")?;
    out.flush()?;
    Ok(())
}
