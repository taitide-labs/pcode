use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use pcode_extension::{BoxFuture, HookContext, PromptInput, PromptSectionHandler};
use tokio::io::AsyncReadExt;

use crate::env::ExecutionEnv;

pub const DEFAULT_MAX_CONTEXT_BYTES: usize = 64 * 1024;
pub const DEFAULT_MAX_CONTEXT_DEPTH: usize = 32;
pub const CONTEXT_FILE_NAMES: &[&str] = &["AGENTS.md", "CLAUDE.md"];
const TRUNCATION_MARKER: &str = "\n\n[context truncated]";

#[derive(Debug)]
pub struct AgentsMdSectionHandler {
    env: Arc<dyn ExecutionEnv>,
    trust_root: PathBuf,
    enabled: bool,
    max_bytes: usize,
    max_depth: usize,
}

impl AgentsMdSectionHandler {
    #[must_use]
    pub fn new(
        env: Arc<dyn ExecutionEnv>,
        enabled: bool,
        max_bytes: usize,
        max_depth: usize,
    ) -> Self {
        let trust_root = env.root().to_path_buf();
        Self {
            env,
            trust_root,
            enabled,
            max_bytes,
            max_depth,
        }
    }

    #[must_use]
    pub fn with_trust_root(mut self, trust_root: impl Into<PathBuf>) -> Self {
        let raw = trust_root.into();
        self.trust_root = std::fs::canonicalize(&raw).unwrap_or(raw);
        self
    }

    async fn resolve_start_dir(&self, agent_cwd: Option<&str>) -> PathBuf {
        let Some(raw_cwd) = agent_cwd else {
            return self.env.root().to_path_buf();
        };
        if raw_cwd.trim().is_empty() {
            return self.env.root().to_path_buf();
        }
        let candidate = Path::new(raw_cwd);
        let Ok(canonical) = self.env.canonicalize(candidate).await else {
            return self.env.root().to_path_buf();
        };
        if canonical.starts_with(&self.trust_root) {
            canonical
        } else {
            self.env.root().to_path_buf()
        }
    }

    async fn collect_context(&self, agent_cwd: Option<&str>) -> Option<String> {
        if !self.enabled || self.max_bytes == 0 {
            return None;
        }
        let start = self.resolve_start_dir(agent_cwd).await;
        let dirs = collect_ancestors_within(&start, &self.trust_root, self.max_depth);
        let mut seen: BTreeMap<u64, Vec<String>> = BTreeMap::new();
        let mut sections: Vec<String> = Vec::new();
        let mut used_bytes = 0_usize;

        for dir in dirs {
            for name in CONTEXT_FILE_NAMES {
                if used_bytes >= self.max_bytes {
                    break;
                }
                let candidate = dir.join(name);
                let header = format!("## Context: {}\n\n", candidate.display());
                let sep_len: usize = if sections.is_empty() { 0 } else { 2 };
                let overhead = sep_len.saturating_add(header.len());
                let remaining = self.max_bytes.saturating_sub(used_bytes);
                if remaining <= overhead {
                    return finalize_sections(&sections);
                }
                let content_budget = remaining.saturating_sub(overhead);
                let Some((content, truncated)) =
                    read_bounded_utf8(self.env.as_ref(), &dir, &candidate, content_budget).await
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
                let section = build_section(&header, trimmed, truncated, content_budget);
                used_bytes = used_bytes
                    .saturating_add(sep_len)
                    .saturating_add(section.len());
                sections.push(section);
            }
        }

        finalize_sections(&sections)
    }
}

fn finalize_sections(sections: &[String]) -> Option<String> {
    if sections.is_empty() {
        None
    } else {
        Some(sections.join("\n\n"))
    }
}

fn build_section(header: &str, trimmed: &str, truncated: bool, content_budget: usize) -> String {
    let mut section = String::with_capacity(header.len().saturating_add(trimmed.len()));
    section.push_str(header);
    if truncated {
        if content_budget > TRUNCATION_MARKER.len() {
            let max_body = content_budget.saturating_sub(TRUNCATION_MARKER.len());
            let end = floor_char_boundary(trimmed, max_body);
            if let Some(slice) = trimmed.get(..end) {
                section.push_str(slice.trim_end());
            }
            section.push_str(TRUNCATION_MARKER);
        } else {
            let end = floor_char_boundary(trimmed, content_budget);
            if let Some(slice) = trimmed.get(..end) {
                section.push_str(slice);
            }
        }
    } else {
        section.push_str(trimmed);
    }
    section
}

fn floor_char_boundary(text: &str, max_bytes: usize) -> usize {
    if max_bytes >= text.len() {
        return text.len();
    }
    let mut idx = max_bytes;
    while idx > 0 && !text.is_char_boundary(idx) {
        idx = idx.saturating_sub(1);
    }
    idx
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
        input: &'a PromptInput,
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Option<String>> {
        let cwd = input.agent.cwd.clone();
        Box::pin(async move { self.collect_context(cwd.as_deref()).await })
    }
}

fn collect_ancestors_within(start: &Path, trust_root: &Path, max_depth: usize) -> Vec<PathBuf> {
    let mut dirs = Vec::new();
    let mut current = Some(start);
    while let Some(dir) = current {
        if !dir.starts_with(trust_root) {
            break;
        }
        dirs.push(dir.to_path_buf());
        if dir == trust_root || dirs.len() >= max_depth {
            break;
        }
        current = dir.parent();
    }
    dirs.reverse();
    dirs
}

async fn read_bounded_utf8(
    env: &dyn ExecutionEnv,
    containing_dir: &Path,
    path: &Path,
    max_bytes: usize,
) -> Option<(String, bool)> {
    let lmeta = env.symlink_metadata(path).await.ok()?;
    let resolved_path = if lmeta.is_symlink {
        let canonical_dir = env.canonicalize(containing_dir).await.ok()?;
        let canonical_target = env.canonicalize(path).await.ok()?;
        let rel = canonical_target.strip_prefix(&canonical_dir).ok()?;
        if env.is_sensitive(rel) {
            return None;
        }
        let target_meta = env.metadata(&canonical_target).await.ok()?;
        if !target_meta.is_file {
            return None;
        }
        canonical_target
    } else {
        if !lmeta.is_file {
            return None;
        }
        path.to_path_buf()
    };
    let reader = env.open_read(&resolved_path).await.ok()?;
    let limit = u64::try_from(max_bytes.saturating_add(1)).unwrap_or(u64::MAX);
    let mut buf = Vec::new();
    reader.take(limit).read_to_end(&mut buf).await.ok()?;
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
