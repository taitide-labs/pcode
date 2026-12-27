mod local;
mod shell;

use std::fmt::Debug;
use std::io;
use std::path::{Component, Path, PathBuf};

use pcode_extension::BoxFuture;
use thiserror::Error;
use tokio::io::AsyncRead;
use tokio::process::Child;

pub use local::LocalExecutionEnv;

pub const DEFAULT_BASH_TIMEOUT_MS: u64 = 120_000;
pub const MAX_BASH_TIMEOUT_MS: u64 = 600_000;

pub const STRIPPED_ENV_VARS: &[&str] = &[
    "OPENAI_API_KEY",
    "ANTHROPIC_API_KEY",
    "GEMINI_API_KEY",
    "GOOGLE_API_KEY",
    "OPENROUTER_API_KEY",
    "GITHUB_TOKEN",
    "GH_TOKEN",
    "NPM_TOKEN",
    "AWS_SECRET_ACCESS_KEY",
    "AWS_SESSION_TOKEN",
    "AZURE_OPENAI_API_KEY",
    "DATABASE_URL",
];

const ALLOWED_ENV_EXAMPLES: &[&str] = &[".env.example", ".env.template", ".env.sample"];
const SENSITIVE_FILE_NAMES: &[&str] = &[
    ".bashrc",
    ".zshrc",
    ".bash_profile",
    ".zprofile",
    ".mcp.json",
    ".gitmodules",
];
const SECRET_ENV_SUFFIXES: &[&str] = &["_API_KEY", "_TOKEN", "_PASSWORD", "_PRIVATE_KEY"];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileMeta {
    pub size: u64,
    pub is_file: bool,
    pub is_dir: bool,
    pub is_symlink: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirEntryInfo {
    pub name: String,
    pub path: PathBuf,
    pub is_dir: bool,
    pub is_file: bool,
    pub is_symlink: bool,
}

pub type BoxedAsyncRead = Box<dyn AsyncRead + Send + Unpin>;

pub trait ExecutionEnv: Send + Sync + Debug {
    fn root(&self) -> &Path;

    fn resolve_path(&self, requested: &str) -> Result<PathBuf, LocalExecutionEnvError>;

    fn display_relative(&self, canonical: &Path) -> String;

    fn is_sensitive(&self, path: &Path) -> bool {
        is_sensitive_path(path)
    }

    fn metadata<'a>(&'a self, path: &'a Path) -> BoxFuture<'a, io::Result<FileMeta>>;

    fn symlink_metadata<'a>(&'a self, path: &'a Path) -> BoxFuture<'a, io::Result<FileMeta>>;

    fn canonicalize<'a>(&'a self, path: &'a Path) -> BoxFuture<'a, io::Result<PathBuf>>;

    fn open_read<'a>(&'a self, path: &'a Path) -> BoxFuture<'a, io::Result<BoxedAsyncRead>>;

    fn read_to_string<'a>(&'a self, path: &'a Path) -> BoxFuture<'a, io::Result<String>>;

    fn write_file_atomic<'a>(
        &'a self,
        path: &'a Path,
        bytes: &'a [u8],
    ) -> BoxFuture<'a, io::Result<()>>;

    fn read_dir<'a>(&'a self, dir: &'a Path) -> BoxFuture<'a, io::Result<Vec<DirEntryInfo>>>;

    fn spawn_shell(&self, command: &str) -> Result<Child, LocalExecutionEnvError>;

    fn terminate_shell<'a>(&'a self, child: &'a mut Child) -> BoxFuture<'a, ()>;
}

#[derive(Debug, Error)]
#[non_exhaustive]
pub enum LocalExecutionEnvError {
    #[error("invalid workspace root `{path}`: {source}")]
    InvalidWorkspaceRoot {
        path: PathBuf,
        #[source]
        source: io::Error,
    },

    #[error("path must not be empty")]
    EmptyPath,

    #[error("path contains invalid characters: `{requested}`")]
    InvalidPath { requested: String },

    #[error("path `{requested}` escapes workspace root `{workspace_root}`")]
    PathEscapesWorkspace {
        requested: String,
        workspace_root: PathBuf,
    },

    #[error("access to sensitive path `{path}` is denied")]
    SensitivePathDenied { path: String },

    #[error("filesystem error at `{path}`: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: io::Error,
    },

    #[error("failed to spawn shell command `{command}`: {source}")]
    SpawnFailed {
        command: String,
        #[source]
        source: io::Error,
    },
}

#[must_use]
pub fn is_sensitive_path(path: &Path) -> bool {
    let segments: Vec<String> = path
        .components()
        .filter_map(|comp| match comp {
            Component::Normal(seg) => Some(seg.to_string_lossy().to_ascii_lowercase()),
            Component::Prefix(_)
            | Component::RootDir
            | Component::CurDir
            | Component::ParentDir => None,
        })
        .collect();

    if segments.iter().any(|seg| seg == ".git") {
        return true;
    }
    if segments.iter().any(|seg| is_sensitive_env_or_dotfile(seg)) {
        return true;
    }
    segments
        .last()
        .is_some_and(|file_name| is_sensitive_file_name(file_name))
}

#[must_use]
pub fn is_secret_env_var(name: &str) -> bool {
    let upper = name.to_ascii_uppercase();
    if STRIPPED_ENV_VARS.contains(&upper.as_str()) {
        return true;
    }
    if upper == "DATABASE_URL" || upper.contains("_SECRET") {
        return true;
    }
    SECRET_ENV_SUFFIXES
        .iter()
        .any(|suffix| upper.ends_with(suffix))
}

fn is_sensitive_env_or_dotfile(lower_name: &str) -> bool {
    if SENSITIVE_FILE_NAMES.contains(&lower_name) {
        return true;
    }
    if ALLOWED_ENV_EXAMPLES.contains(&lower_name) {
        return false;
    }
    lower_name == ".env" || lower_name.starts_with(".env.")
}

fn is_sensitive_file_name(lower_name: &str) -> bool {
    if Path::new(lower_name)
        .extension()
        .is_some_and(|ext| ext.eq_ignore_ascii_case("pem") || ext.eq_ignore_ascii_case("key"))
    {
        return true;
    }
    lower_name == "id_rsa"
        || lower_name.starts_with("id_rsa.")
        || lower_name == "id_ed25519"
        || lower_name.starts_with("id_ed25519.")
}
