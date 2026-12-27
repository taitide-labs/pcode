use std::path::{Path, PathBuf};

use crate::env::ExecutionEnv;

pub(crate) const SKIPPED_DIRS: &[&str] = &[".git", "target", "node_modules"];
const MAX_WALK_DEPTH: usize = 32;

pub(crate) fn is_skipped_dir(name: &str) -> bool {
    SKIPPED_DIRS.contains(&name)
}

pub(crate) async fn collect_workspace_files(
    env: &dyn ExecutionEnv,
    base_dir: &Path,
    max_files: usize,
) -> Vec<PathBuf> {
    let mut files = Vec::new();
    let mut stack = vec![(base_dir.to_path_buf(), 0_usize)];

    while let Some((dir, depth)) = stack.pop() {
        if files.len() >= max_files {
            break;
        }
        let Ok(mut entries) = env.read_dir(&dir).await else {
            continue;
        };
        entries.sort_by(|a, b| a.name.cmp(&b.name));
        let mut subdirs = Vec::new();
        for entry in entries {
            if files.len() >= max_files {
                break;
            }
            if entry.is_symlink {
                continue;
            }
            let rel = entry
                .path
                .strip_prefix(env.root())
                .unwrap_or(entry.path.as_path());
            if env.is_sensitive(rel) {
                continue;
            }
            if entry.is_dir {
                if depth < MAX_WALK_DEPTH && !is_skipped_dir(&entry.name) {
                    subdirs.push(entry.path);
                }
            } else if entry.is_file {
                files.push(entry.path);
            }
        }
        for sub in subdirs.into_iter().rev() {
            stack.push((sub, depth.saturating_add(1)));
        }
    }
    files
}

pub(crate) fn glob_match(pattern: &str, text: &str) -> bool {
    let pat: Vec<char> = pattern.chars().collect();
    let txt: Vec<char> = text.chars().collect();
    let (mut pi, mut ti) = (0_usize, 0_usize);
    let mut star_pi: Option<usize> = None;
    let mut star_ti = 0_usize;
    let mut star_double = false;

    while ti < txt.len() {
        let p_ch = pat.get(pi).copied();
        let t_ch = txt.get(ti).copied();
        if p_ch == Some('*') {
            let is_double = pat.get(pi.saturating_add(1)) == Some(&'*');
            pi = if is_double {
                pi.saturating_add(2)
            } else {
                pi.saturating_add(1)
            };
            star_pi = Some(pi);
            star_ti = ti;
            star_double = is_double;
        } else if (p_ch == Some('?') && t_ch != Some('/')) || (p_ch.is_some() && p_ch == t_ch) {
            pi = pi.saturating_add(1);
            ti = ti.saturating_add(1);
        } else if let Some(saved_pi) = star_pi {
            if !star_double && txt.get(star_ti) == Some(&'/') {
                return false;
            }
            star_ti = star_ti.saturating_add(1);
            ti = star_ti;
            pi = saved_pi;
        } else {
            return false;
        }
    }

    while pat.get(pi) == Some(&'*') {
        pi = pi.saturating_add(1);
    }
    pi == pat.len()
}

pub(crate) fn matches_glob_target(pattern: &str, rel_posix: &str) -> bool {
    if glob_match(pattern, rel_posix) {
        return true;
    }
    if !pattern.contains('/')
        && let Some(file_name) = rel_posix.rsplit('/').next()
    {
        return glob_match(pattern, file_name);
    }
    false
}

pub(crate) fn to_posix_rel(env: &dyn ExecutionEnv, path: &Path) -> String {
    env.display_relative(path).replace('\\', "/")
}
