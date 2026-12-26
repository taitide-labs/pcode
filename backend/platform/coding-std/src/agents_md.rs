use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use pcode_extension::{BoxFuture, HookContext, PromptInput, PromptSectionHandler};
use tokio::fs::File;
use tokio::io::AsyncReadExt;

use crate::env::{LocalExecutionEnv, is_sensitive_path};

pub const DEFAULT_MAX_CONTEXT_BYTES: usize = 64 * 1024;
pub const DEFAULT_MAX_CONTEXT_DEPTH: usize = 32;
pub const CONTEXT_FILE_NAMES: &[&str] = &["AGENTS.md", "CLAUDE.md"];

#[derive(Debug)]
pub struct AgentsMdSectionHandler {
    env: Arc<LocalExecutionEnv>,
    enabled: bool,
    max_bytes: usize,
    max_depth: usize,
}

impl AgentsMdSectionHandler {
    #[must_use]
    pub const fn new(
        env: Arc<LocalExecutionEnv>,
        enabled: bool,
        max_bytes: usize,
        max_depth: usize,
    ) -> Self {
        Self {
            env,
            enabled,
            max_bytes,
            max_depth,
        }
    }

    async fn collect_context(&self) -> Option<String> {
        if !self.enabled || self.max_bytes == 0 {
            return None;
        }
        let dirs = collect_ancestors(self.env.root(), self.max_depth);
        let mut seen: BTreeMap<u64, Vec<String>> = BTreeMap::new();
        let mut sections = Vec::new();
        let mut used_bytes = 0_usize;

        for dir in dirs {
            for name in CONTEXT_FILE_NAMES {
                if used_bytes >= self.max_bytes {
                    break;
                }
                let candidate = dir.join(name);
                let remaining = self.max_bytes.saturating_sub(used_bytes);
                let Some((content, truncated)) =
                    read_bounded_utf8(&dir, &candidate, remaining).await
                else {
                    continue;
                };
                let trimmed = content.trim();
                if trimmed.is_empty() {
                    continue;
                }
                let hash = fnv1a_64(trimmed.as_bytes());
                if is_duplicate(&mut seen, hash, trimmed) {
                    continue;
                }
                let header = format!("## Context: {}\n\n", candidate.display());
                let mut section = String::with_capacity(header.len().saturating_add(trimmed.len()));
                section.push_str(&header);
                section.push_str(trimmed);
                if truncated {
                    section.push_str("\n\n[context truncated]");
                }
                used_bytes = used_bytes.saturating_add(trimmed.len());
                sections.push(section);
            }
        }

        if sections.is_empty() {
            None
        } else {
            Some(sections.join("\n\n"))
        }
    }
}

impl PromptSectionHandler for AgentsMdSectionHandler {
    fn key(&self) -> &'static str {
        "agents-md"
    }

    fn tagged(&self) -> bool {
        true
    }

    fn render<'a>(
        &'a self,
        _input: &'a PromptInput,
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Option<String>> {
        Box::pin(async move { self.collect_context().await })
    }
}

fn collect_ancestors(start: &Path, max_depth: usize) -> Vec<PathBuf> {
    let mut dirs = Vec::new();
    let mut current = Some(start);
    while let Some(dir) = current {
        dirs.push(dir.to_path_buf());
        if dirs.len() >= max_depth {
            break;
        }
        current = dir.parent();
    }
    dirs.reverse();
    dirs
}

async fn read_bounded_utf8(
    containing_dir: &Path,
    path: &Path,
    max_bytes: usize,
) -> Option<(String, bool)> {
    let lmeta = tokio::fs::symlink_metadata(path).await.ok()?;
    let resolved_path = if lmeta.file_type().is_symlink() {
        let canonical_dir = tokio::fs::canonicalize(containing_dir).await.ok()?;
        let canonical_target = tokio::fs::canonicalize(path).await.ok()?;
        let rel = canonical_target.strip_prefix(&canonical_dir).ok()?;
        if is_sensitive_path(rel) {
            return None;
        }
        let target_meta = tokio::fs::metadata(&canonical_target).await.ok()?;
        if !target_meta.is_file() {
            return None;
        }
        canonical_target
    } else {
        if !lmeta.is_file() {
            return None;
        }
        path.to_path_buf()
    };
    let file = File::open(&resolved_path).await.ok()?;
    let limit = u64::try_from(max_bytes.saturating_add(1)).unwrap_or(u64::MAX);
    let mut buf = Vec::new();
    file.take(limit).read_to_end(&mut buf).await.ok()?;
    let truncated = buf.len() > max_bytes;
    if truncated {
        buf.truncate(max_bytes);
    }
    let text = String::from_utf8(buf).unwrap_or_else(|err| {
        let valid = err.utf8_error().valid_up_to();
        let bytes = err.into_bytes();
        String::from_utf8_lossy(bytes.get(..valid).unwrap_or_default()).into_owned()
    });
    Some((text, truncated))
}

fn is_duplicate(seen: &mut BTreeMap<u64, Vec<String>>, hash: u64, content: &str) -> bool {
    let bucket = seen.entry(hash).or_default();
    if bucket.iter().any(|existing| existing == content) {
        return true;
    }
    bucket.push(content.to_owned());
    false
}

fn fnv1a_64(bytes: &[u8]) -> u64 {
    const OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
    const PRIME: u64 = 0x0100_0000_01b3;
    let mut hash = OFFSET;
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(PRIME);
    }
    hash
}
