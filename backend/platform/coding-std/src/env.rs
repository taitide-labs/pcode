use std::io;
use std::path::{Component, Path, PathBuf};
use std::process::Stdio;

use thiserror::Error;
use tokio::process::{Child, Command};

pub const DEFAULT_BASH_TIMEOUT_MS: u64 = 120_000;
pub const MAX_BASH_TIMEOUT_MS: u64 = 600_000;

pub const STRIPPED_ENV_VARS: &[&str] = &[
    "OPENAI_API_KEY",
    "ANTHROPIC_API_KEY",
    "GEMINI_API_KEY",
    "GOOGLE_API_KEY",
    "GITHUB_TOKEN",
    "GH_TOKEN",
    "AWS_SECRET_ACCESS_KEY",
    "AWS_SESSION_TOKEN",
    "AZURE_OPENAI_API_KEY",
];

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

#[derive(Debug, Clone)]
pub struct LocalExecutionEnv {
    root: PathBuf,
}

impl LocalExecutionEnv {
    pub fn new(workspace_root: impl AsRef<Path>) -> Result<Self, LocalExecutionEnvError> {
        let root_path = workspace_root.as_ref();
        let canonical = std::fs::canonicalize(root_path).map_err(|source| {
            LocalExecutionEnvError::InvalidWorkspaceRoot {
                path: root_path.to_path_buf(),
                source,
            }
        })?;
        Ok(Self { root: canonical })
    }

    #[must_use]
    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn resolve_path(&self, requested: &str) -> Result<PathBuf, LocalExecutionEnvError> {
        if requested.trim().is_empty() {
            return Err(LocalExecutionEnvError::EmptyPath);
        }
        if requested.contains('\0') {
            return Err(LocalExecutionEnvError::InvalidPath {
                requested: requested.to_owned(),
            });
        }

        let raw_path = Path::new(requested);
        if is_sensitive_path(raw_path) {
            return Err(LocalExecutionEnvError::SensitivePathDenied {
                path: requested.to_owned(),
            });
        }

        let joined = if raw_path.is_absolute() {
            raw_path.to_path_buf()
        } else {
            self.root.join(raw_path)
        };

        let resolved = self.resolve_components(&joined, requested)?;
        if !resolved.starts_with(&self.root) {
            return Err(LocalExecutionEnvError::PathEscapesWorkspace {
                requested: requested.to_owned(),
                workspace_root: self.root.clone(),
            });
        }

        let rel = resolved
            .strip_prefix(&self.root)
            .unwrap_or(resolved.as_path());
        if is_sensitive_path(rel) {
            return Err(LocalExecutionEnvError::SensitivePathDenied {
                path: requested.to_owned(),
            });
        }

        Ok(resolved)
    }

    #[must_use]
    pub fn display_relative(&self, canonical: &Path) -> String {
        canonical.strip_prefix(&self.root).map_or_else(
            |_| canonical.display().to_string(),
            |rel| rel.display().to_string(),
        )
    }

    pub fn spawn_shell(&self, command: &str) -> Result<Child, LocalExecutionEnvError> {
        let mut cmd = build_shell_command(command);
        cmd.current_dir(&self.root)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        for var in STRIPPED_ENV_VARS {
            cmd.env_remove(var);
        }
        cmd.spawn()
            .map_err(|source| LocalExecutionEnvError::SpawnFailed {
                command: command.to_owned(),
                source,
            })
    }

    fn resolve_components(
        &self,
        joined: &Path,
        requested: &str,
    ) -> Result<PathBuf, LocalExecutionEnvError> {
        let mut current = PathBuf::new();
        let mut missing = false;

        for component in joined.components() {
            match component {
                Component::Prefix(prefix) => {
                    current.push(prefix.as_os_str());
                }
                Component::RootDir => {
                    current.push(component.as_os_str());
                }
                Component::CurDir => {}
                Component::ParentDir => {
                    if !missing {
                        current = self.canonicalize_or_escape(&current, requested)?;
                    }
                    if !current.pop() {
                        return Err(LocalExecutionEnvError::PathEscapesWorkspace {
                            requested: requested.to_owned(),
                            workspace_root: self.root.clone(),
                        });
                    }
                    if missing && current.exists() {
                        current = self.canonicalize_or_escape(&current, requested)?;
                        missing = false;
                    }
                }
                Component::Normal(segment) => {
                    current.push(segment);
                    if !missing {
                        missing = self.canonicalize_if_symlink(&mut current, requested)?;
                    }
                }
            }
        }

        if !missing {
            current = self.canonicalize_or_escape(&current, requested)?;
        }

        Ok(current)
    }

    fn canonicalize_or_escape(
        &self,
        path: &Path,
        requested: &str,
    ) -> Result<PathBuf, LocalExecutionEnvError> {
        std::fs::canonicalize(path).map_err(|source| {
            if source.kind() == io::ErrorKind::NotFound {
                LocalExecutionEnvError::PathEscapesWorkspace {
                    requested: requested.to_owned(),
                    workspace_root: self.root.clone(),
                }
            } else {
                LocalExecutionEnvError::Io {
                    path: path.to_path_buf(),
                    source,
                }
            }
        })
    }

    fn canonicalize_if_symlink(
        &self,
        current: &mut PathBuf,
        requested: &str,
    ) -> Result<bool, LocalExecutionEnvError> {
        match std::fs::symlink_metadata(&*current) {
            Ok(meta) => {
                if meta.file_type().is_symlink() {
                    *current = self.canonicalize_or_escape(current, requested)?;
                }
                Ok(false)
            }
            Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(true),
            Err(source) => Err(LocalExecutionEnvError::Io {
                path: current.clone(),
                source,
            }),
        }
    }
}

#[cfg(unix)]
fn build_shell_command(command: &str) -> Command {
    let mut cmd = Command::new("/bin/sh");
    cmd.arg("-c").arg(command);
    cmd
}

#[cfg(windows)]
fn build_shell_command(command: &str) -> Command {
    let mut cmd = Command::new("cmd");
    cmd.arg("/C").arg(command);
    cmd
}

pub(crate) fn is_sensitive_path(path: &Path) -> bool {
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

    for pair in segments.windows(2) {
        if let [first, second] = pair
            && first == ".git"
            && second == "hooks"
        {
            return true;
        }
    }

    if segments.iter().any(|seg| is_env_segment(seg)) {
        return true;
    }

    if let Some(file_name) = segments.last() {
        return is_sensitive_file_name(file_name);
    }

    false
}

fn is_env_segment(lower_name: &str) -> bool {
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
