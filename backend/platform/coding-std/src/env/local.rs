use std::io;
use std::path::{Component, Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};

use pcode_extension::BoxFuture;
use tokio::fs::{File, OpenOptions};
use tokio::io::AsyncWriteExt;
use tokio::process::Child;

use crate::env::shell::{build_shell_command, terminate_child};
use crate::env::{
    BoxedAsyncRead, DirEntryInfo, ExecutionEnv, FileMeta, LocalExecutionEnvError,
    STRIPPED_ENV_VARS, is_secret_env_var, is_sensitive_path,
};

static TEMP_FILE_SEQ: AtomicU64 = AtomicU64::new(0);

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
        for (key, _) in std::env::vars_os() {
            let name = key.to_string_lossy();
            if is_secret_env_var(&name) {
                cmd.env_remove(&key);
            }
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

impl ExecutionEnv for LocalExecutionEnv {
    fn root(&self) -> &Path {
        Self::root(self)
    }

    fn resolve_path(&self, requested: &str) -> Result<PathBuf, LocalExecutionEnvError> {
        Self::resolve_path(self, requested)
    }

    fn display_relative(&self, canonical: &Path) -> String {
        Self::display_relative(self, canonical)
    }

    fn metadata<'a>(&'a self, path: &'a Path) -> BoxFuture<'a, io::Result<FileMeta>> {
        Box::pin(async move {
            let meta = tokio::fs::metadata(path).await?;
            Ok(to_file_meta(&meta))
        })
    }

    fn symlink_metadata<'a>(&'a self, path: &'a Path) -> BoxFuture<'a, io::Result<FileMeta>> {
        Box::pin(async move {
            let meta = tokio::fs::symlink_metadata(path).await?;
            Ok(to_file_meta(&meta))
        })
    }

    fn canonicalize<'a>(&'a self, path: &'a Path) -> BoxFuture<'a, io::Result<PathBuf>> {
        Box::pin(tokio::fs::canonicalize(path))
    }

    fn open_read<'a>(&'a self, path: &'a Path) -> BoxFuture<'a, io::Result<BoxedAsyncRead>> {
        Box::pin(async move {
            let file = File::open(path).await?;
            let reader: BoxedAsyncRead = Box::new(file);
            Ok(reader)
        })
    }

    fn read_to_string<'a>(&'a self, path: &'a Path) -> BoxFuture<'a, io::Result<String>> {
        Box::pin(tokio::fs::read_to_string(path))
    }

    fn write_file_atomic<'a>(
        &'a self,
        path: &'a Path,
        bytes: &'a [u8],
    ) -> BoxFuture<'a, io::Result<()>> {
        Box::pin(write_file_atomic_preserving_mode(path, bytes))
    }

    fn read_dir<'a>(&'a self, dir: &'a Path) -> BoxFuture<'a, io::Result<Vec<DirEntryInfo>>> {
        Box::pin(read_dir_entries(dir))
    }

    fn spawn_shell(&self, command: &str) -> Result<Child, LocalExecutionEnvError> {
        Self::spawn_shell(self, command)
    }

    fn terminate_shell<'a>(&'a self, child: &'a mut Child) -> BoxFuture<'a, ()> {
        Box::pin(terminate_child(child))
    }
}

fn to_file_meta(meta: &std::fs::Metadata) -> FileMeta {
    FileMeta {
        size: meta.len(),
        is_file: meta.is_file(),
        is_dir: meta.is_dir(),
        is_symlink: meta.file_type().is_symlink(),
    }
}

async fn read_dir_entries(dir: &Path) -> io::Result<Vec<DirEntryInfo>> {
    let mut reader = tokio::fs::read_dir(dir).await?;
    let mut entries = Vec::new();
    while let Some(entry) = reader.next_entry().await? {
        let Ok(file_type) = entry.file_type().await else {
            continue;
        };
        entries.push(DirEntryInfo {
            name: entry.file_name().to_string_lossy().into_owned(),
            path: entry.path(),
            is_dir: file_type.is_dir(),
            is_file: file_type.is_file(),
            is_symlink: file_type.is_symlink(),
        });
    }
    Ok(entries)
}

pub(crate) async fn write_file_atomic_preserving_mode(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let parent = path
        .parent()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "target path has no parent"))?;
    tokio::fs::create_dir_all(parent).await?;

    let existing_perms = match tokio::fs::metadata(path).await {
        Ok(meta) if meta.is_file() => Some(meta.permissions()),
        Ok(_) | Err(_) => None,
    };

    let tmp_path = next_temp_path(parent);
    let write_res = async {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp_path)
            .await?;
        file.write_all(bytes).await?;
        if let Some(perms) = existing_perms {
            file.set_permissions(perms).await?;
        }
        file.sync_all().await?;
        drop(file);
        tokio::fs::rename(&tmp_path, path).await?;
        sync_parent_dir(parent).await;
        Ok(())
    }
    .await;

    if write_res.is_err() {
        let _ignored = tokio::fs::remove_file(&tmp_path).await;
    }
    write_res
}

async fn sync_parent_dir(parent: &Path) {
    if let Ok(dir) = File::open(parent).await {
        let _ignored = dir.sync_all().await;
    }
}

fn next_temp_path(parent: &Path) -> PathBuf {
    let seq = TEMP_FILE_SEQ.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id();
    parent.join(format!(".pcode-tmp-{pid}-{seq}"))
}
