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
    BoxedAsyncRead, DEFAULT_BASH_TIMEOUT_MS, DirEntryInfo, ExecutionEnv, FileMeta,
    LocalExecutionEnv, LocalExecutionEnvError, MAX_BASH_TIMEOUT_MS, STRIPPED_ENV_VARS,
    is_secret_env_var, is_sensitive_path,
};
pub use mutation_queue::FileMutationQueue;
pub use tools::{ALL_TOOL_NAMES, READ_ONLY_TOOL_NAMES};
pub use trust::{
    DEFAULT_TRUST_LEDGER_REL_PATH, ProjectTrustError, ProjectTrustGate, TrustDecision, TrustLedger,
    default_trust_ledger_path,
};

use std::path::PathBuf;
use std::sync::Arc;

use pcode_extension::{ExtensionBundle, ExtensionMetadata, PromptSectionHandler, ToolHandler};

pub const DEFAULT_MAX_READ_BYTES: usize = 64 * 1024;
pub const DEFAULT_MAX_READ_LINES: usize = 2_000;
pub const DEFAULT_MAX_IMAGE_BYTES: usize = 5 * 1024 * 1024;
pub const DEFAULT_MAX_BASH_BYTES: usize = 64 * 1024;
pub const DEFAULT_MAX_BASH_LINES: usize = 2_000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CodingStdConfig {
    pub workspace_root: PathBuf,
    pub trust_root: Option<PathBuf>,
    pub include_context_files: bool,
    pub read_only: bool,
    pub max_read_bytes: usize,
    pub max_read_lines: usize,
    pub max_image_bytes: usize,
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
            trust_root: None,
            include_context_files: true,
            read_only: false,
            max_read_bytes: DEFAULT_MAX_READ_BYTES,
            max_read_lines: DEFAULT_MAX_READ_LINES,
            max_image_bytes: DEFAULT_MAX_IMAGE_BYTES,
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
    pub const fn with_read_only(mut self, read_only: bool) -> Self {
        self.read_only = read_only;
        self
    }

    #[must_use]
    pub fn with_trust_root(mut self, trust_root: impl Into<PathBuf>) -> Self {
        self.trust_root = Some(trust_root.into());
        self
    }

    #[must_use]
    pub const fn with_read_limits(mut self, max_bytes: usize, max_lines: usize) -> Self {
        self.max_read_bytes = max_bytes;
        self.max_read_lines = max_lines;
        self
    }

    #[must_use]
    pub const fn with_image_limit(mut self, max_bytes: usize) -> Self {
        self.max_image_bytes = max_bytes;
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
    env: Arc<dyn ExecutionEnv>,
    mutation_queue: Arc<FileMutationQueue>,
    config: CodingStdConfig,
}

impl CodingStdExtension {
    pub fn new(config: CodingStdConfig) -> Result<Self, LocalExecutionEnvError> {
        let local = Arc::new(LocalExecutionEnv::new(&config.workspace_root)?);
        let env: Arc<dyn ExecutionEnv> = local;
        Ok(Self::with_env(config, env))
    }

    #[must_use]
    pub fn with_env(config: CodingStdConfig, env: Arc<dyn ExecutionEnv>) -> Self {
        let mutation_queue = Arc::new(FileMutationQueue::new());
        Self {
            env,
            mutation_queue,
            config,
        }
    }

    #[must_use]
    pub const fn env(&self) -> &Arc<dyn ExecutionEnv> {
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
        let mut handler = AgentsMdSectionHandler::new(
            Arc::clone(&self.env),
            true,
            self.config.max_context_bytes,
            self.config.max_context_depth,
        );
        if let Some(ref trust_root) = self.config.trust_root {
            handler = handler.with_trust_root(trust_root);
        }
        vec![Arc::new(handler)]
    }
}

pub fn coding_std_bundle(
    config: CodingStdConfig,
) -> Result<Arc<dyn ExtensionBundle>, LocalExecutionEnvError> {
    let ext = CodingStdExtension::new(config)?;
    Ok(Arc::new(ext))
}
