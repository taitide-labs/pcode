mod agents_md;
mod env;
mod mutation_queue;
mod tools;
mod trust;

pub use agents_md::{
    AgentsMdSectionHandler, CONTEXT_FILE_NAMES, DEFAULT_MAX_CONTEXT_BYTES,
    DEFAULT_MAX_CONTEXT_DEPTH,
};
pub use env::{
    DEFAULT_BASH_TIMEOUT_MS, LocalExecutionEnv, LocalExecutionEnvError, MAX_BASH_TIMEOUT_MS,
    STRIPPED_ENV_VARS,
};
pub use mutation_queue::FileMutationQueue;
pub use trust::{
    DEFAULT_TRUST_LEDGER_REL_PATH, ProjectTrustError, ProjectTrustGate, TrustDecision, TrustLedger,
    default_trust_ledger_path,
};

use std::path::PathBuf;
use std::sync::Arc;

use pcode_extension::{ExtensionBundle, ExtensionMetadata, PromptSectionHandler, ToolHandler};

pub const DEFAULT_MAX_READ_BYTES: usize = 128 * 1024;
pub const DEFAULT_MAX_READ_LINES: usize = 2_000;
pub const DEFAULT_MAX_BASH_BYTES: usize = 64 * 1024;
pub const DEFAULT_MAX_BASH_LINES: usize = 2_000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CodingStdConfig {
    pub workspace_root: PathBuf,
    pub include_context_files: bool,
    pub max_read_bytes: usize,
    pub max_read_lines: usize,
    pub default_bash_timeout_ms: u64,
    pub max_bash_timeout_ms: u64,
    pub max_bash_bytes: usize,
    pub max_bash_lines: usize,
    pub max_context_bytes: usize,
    pub max_context_depth: usize,
}

impl CodingStdConfig {
    #[must_use]
    pub fn new(workspace_root: impl Into<PathBuf>) -> Self {
        Self {
            workspace_root: workspace_root.into(),
            include_context_files: true,
            max_read_bytes: DEFAULT_MAX_READ_BYTES,
            max_read_lines: DEFAULT_MAX_READ_LINES,
            default_bash_timeout_ms: DEFAULT_BASH_TIMEOUT_MS,
            max_bash_timeout_ms: MAX_BASH_TIMEOUT_MS,
            max_bash_bytes: DEFAULT_MAX_BASH_BYTES,
            max_bash_lines: DEFAULT_MAX_BASH_LINES,
            max_context_bytes: DEFAULT_MAX_CONTEXT_BYTES,
            max_context_depth: DEFAULT_MAX_CONTEXT_DEPTH,
        }
    }

    #[must_use]
    pub const fn with_include_context_files(mut self, include: bool) -> Self {
        self.include_context_files = include;
        self
    }

    #[must_use]
    pub const fn with_read_limits(mut self, max_bytes: usize, max_lines: usize) -> Self {
        self.max_read_bytes = max_bytes;
        self.max_read_lines = max_lines;
        self
    }

    #[must_use]
    pub const fn with_bash_timeouts(mut self, default_ms: u64, max_ms: u64) -> Self {
        self.default_bash_timeout_ms = default_ms;
        self.max_bash_timeout_ms = max_ms;
        self
    }

    #[must_use]
    pub const fn with_bash_output_limits(mut self, max_bytes: usize, max_lines: usize) -> Self {
        self.max_bash_bytes = max_bytes;
        self.max_bash_lines = max_lines;
        self
    }

    #[must_use]
    pub const fn with_context_limits(mut self, max_bytes: usize, max_depth: usize) -> Self {
        self.max_context_bytes = max_bytes;
        self.max_context_depth = max_depth;
        self
    }
}

#[derive(Debug)]
pub struct CodingStdExtension {
    env: Arc<LocalExecutionEnv>,
    mutation_queue: Arc<FileMutationQueue>,
    config: CodingStdConfig,
}

impl CodingStdExtension {
    pub fn new(config: CodingStdConfig) -> Result<Self, LocalExecutionEnvError> {
        let env = Arc::new(LocalExecutionEnv::new(&config.workspace_root)?);
        let mutation_queue = Arc::new(FileMutationQueue::new());
        Ok(Self {
            env,
            mutation_queue,
            config,
        })
    }

    #[must_use]
    pub const fn env(&self) -> &Arc<LocalExecutionEnv> {
        &self.env
    }

    #[must_use]
    pub const fn mutation_queue(&self) -> &Arc<FileMutationQueue> {
        &self.mutation_queue
    }

    #[must_use]
    pub const fn config(&self) -> &CodingStdConfig {
        &self.config
    }
}

impl ExtensionBundle for CodingStdExtension {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata::new("coding-std", 1)
    }

    fn tools(&self) -> Vec<Arc<dyn ToolHandler>> {
        tools::build_standard_tools(&self.env, &self.mutation_queue, &self.config)
    }

    fn sections(&self) -> Vec<Arc<dyn PromptSectionHandler>> {
        if !self.config.include_context_files {
            return Vec::new();
        }
        vec![Arc::new(AgentsMdSectionHandler::new(
            Arc::clone(&self.env),
            true,
            self.config.max_context_bytes,
            self.config.max_context_depth,
        ))]
    }
}

pub fn coding_std_bundle(
    config: CodingStdConfig,
) -> Result<Arc<dyn ExtensionBundle>, LocalExecutionEnvError> {
    let ext = CodingStdExtension::new(config)?;
    Ok(Arc::new(ext))
}
