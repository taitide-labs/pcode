use std::collections::BTreeSet;
use std::env;
use std::fs::OpenOptions;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use serde::{Deserialize, Serialize};
use thiserror::Error;

pub const DEFAULT_TRUST_LEDGER_REL_PATH: &str = "pcode/trust.json";
const TRUST_LEDGER_VERSION: u32 = 1;
static TRUST_TEMP_SEQ: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[expect(
    clippy::exhaustive_enums,
    reason = "closed two-way fail-closed trust decision"
)]
pub enum TrustDecision {
    Trusted,
    Untrusted,
}

impl TrustDecision {
    #[must_use]
    pub const fn is_trusted(self) -> bool {
        matches!(self, Self::Trusted)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TrustLedger {
    #[serde(default = "default_ledger_version")]
    pub version: u32,
    #[serde(default)]
    pub trusted_paths: BTreeSet<String>,
}

const fn default_ledger_version() -> u32 {
    TRUST_LEDGER_VERSION
}

impl Default for TrustLedger {
    fn default() -> Self {
        Self {
            version: TRUST_LEDGER_VERSION,
            trusted_paths: BTreeSet::new(),
        }
    }
}

#[derive(Debug, Error)]
#[non_exhaustive]
pub enum ProjectTrustError {
    #[error("trust ledger path is not configured")]
    MissingLedgerPath,

    #[error("failed to canonicalize project path `{path}`: {source}")]
    CanonicalizeProject {
        path: PathBuf,
        #[source]
        source: io::Error,
    },

    #[error("failed to access trust ledger `{path}`: {source}")]
    LedgerIo {
        path: PathBuf,
        #[source]
        source: io::Error,
    },

    #[error("failed to parse trust ledger `{path}`: {source}")]
    LedgerFormat {
        path: PathBuf,
        #[source]
        source: serde_json::Error,
    },

    #[error("unsupported trust ledger version {version} in `{path}`")]
    UnsupportedVersion { path: PathBuf, version: u32 },
}

#[must_use]
pub fn default_trust_ledger_path() -> Option<PathBuf> {
    if let Some(xdg) = env::var_os("XDG_CONFIG_HOME")
        && !xdg.is_empty()
    {
        return Some(PathBuf::from(xdg).join(DEFAULT_TRUST_LEDGER_REL_PATH));
    }
    if let Some(home) = env::var_os("HOME")
        && !home.is_empty()
    {
        return Some(
            PathBuf::from(home)
                .join(".config")
                .join(DEFAULT_TRUST_LEDGER_REL_PATH),
        );
    }
    if let Some(appdata) = env::var_os("APPDATA")
        && !appdata.is_empty()
    {
        return Some(PathBuf::from(appdata).join(DEFAULT_TRUST_LEDGER_REL_PATH));
    }
    None
}

#[derive(Debug, Clone)]
pub struct ProjectTrustGate {
    ledger_path: Option<PathBuf>,
    explicit_trust: bool,
}

impl ProjectTrustGate {
    #[must_use]
    pub const fn new(ledger_path: Option<PathBuf>, explicit_trust: bool) -> Self {
        Self {
            ledger_path,
            explicit_trust,
        }
    }

    #[must_use]
    pub fn from_env(explicit_trust: bool) -> Self {
        Self {
            ledger_path: default_trust_ledger_path(),
            explicit_trust,
        }
    }

    #[must_use]
    pub fn ledger_path(&self) -> Option<&Path> {
        self.ledger_path.as_deref()
    }

    #[must_use]
    pub fn evaluate(&self, project_root: &Path) -> TrustDecision {
        if self.explicit_trust {
            return TrustDecision::Trusted;
        }
        let Ok(canonical) = std::fs::canonicalize(project_root) else {
            return TrustDecision::Untrusted;
        };
        let Some(ref path) = self.ledger_path else {
            return TrustDecision::Untrusted;
        };
        let Ok(ledger) = load_ledger(path) else {
            return TrustDecision::Untrusted;
        };
        let key = canonical.to_string_lossy();
        if ledger.trusted_paths.contains(key.as_ref()) {
            TrustDecision::Trusted
        } else {
            TrustDecision::Untrusted
        }
    }

    pub fn record_trust(&self, project_root: &Path) -> Result<(), ProjectTrustError> {
        let Some(ref ledger_path) = self.ledger_path else {
            return Err(ProjectTrustError::MissingLedgerPath);
        };
        let canonical = std::fs::canonicalize(project_root).map_err(|source| {
            ProjectTrustError::CanonicalizeProject {
                path: project_root.to_path_buf(),
                source,
            }
        })?;
        let mut ledger = match load_ledger(ledger_path) {
            Ok(existing) => existing,
            Err(ProjectTrustError::LedgerIo { ref source, .. })
                if source.kind() == io::ErrorKind::NotFound =>
            {
                TrustLedger::default()
            }
            Err(err) => return Err(err),
        };
        ledger
            .trusted_paths
            .insert(canonical.to_string_lossy().into_owned());
        let parent = ledger_path.parent().filter(|p| !p.as_os_str().is_empty());
        if let Some(dir) = parent {
            std::fs::create_dir_all(dir).map_err(|source| ProjectTrustError::LedgerIo {
                path: dir.to_path_buf(),
                source,
            })?;
        }
        let json = serde_json::to_vec_pretty(&ledger).map_err(|source| {
            ProjectTrustError::LedgerFormat {
                path: ledger_path.clone(),
                source,
            }
        })?;
        write_ledger_atomic(ledger_path, parent, &json).map_err(|source| {
            ProjectTrustError::LedgerIo {
                path: ledger_path.clone(),
                source,
            }
        })
    }
}

fn write_ledger_atomic(path: &Path, parent: Option<&Path>, bytes: &[u8]) -> io::Result<()> {
    let dir = parent.unwrap_or_else(|| Path::new("."));
    let seq = TRUST_TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id();
    let tmp_path = dir.join(format!(".trust-tmp-{pid}-{seq}"));

    let res = (|| -> io::Result<()> {
        let mut opts = OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let mut file = opts.open(&tmp_path)?;
        file.write_all(bytes)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
        }
        file.sync_all()?;
        drop(file);
        std::fs::rename(&tmp_path, path)?;
        if let Ok(dir_handle) = std::fs::File::open(dir) {
            let _ignored = dir_handle.sync_all();
        }
        Ok(())
    })();

    if res.is_err() {
        let _ignored = std::fs::remove_file(&tmp_path);
    }
    res
}

fn load_ledger(path: &Path) -> Result<TrustLedger, ProjectTrustError> {
    let bytes = std::fs::read(path).map_err(|source| ProjectTrustError::LedgerIo {
        path: path.to_path_buf(),
        source,
    })?;
    let ledger: TrustLedger =
        serde_json::from_slice(&bytes).map_err(|source| ProjectTrustError::LedgerFormat {
            path: path.to_path_buf(),
            source,
        })?;
    if ledger.version != TRUST_LEDGER_VERSION {
        return Err(ProjectTrustError::UnsupportedVersion {
            path: path.to_path_buf(),
            version: ledger.version,
        });
    }
    Ok(ledger)
}
