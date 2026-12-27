use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, Weak};

use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};

const PRUNE_THRESHOLD: usize = 256;

#[derive(Debug, Default)]
pub struct FileMutationQueue {
    locks: Mutex<BTreeMap<PathBuf, Weak<AsyncMutex<()>>>>,
}

impl FileMutationQueue {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn lock(&self, canonical_path: &Path) -> OwnedMutexGuard<()> {
        let entry = self.acquire_entry(canonical_path);
        entry.lock_owned().await
    }

    fn acquire_entry(&self, canonical_path: &Path) -> Arc<AsyncMutex<()>> {
        let mut guard = self
            .locks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if guard.len() >= PRUNE_THRESHOLD {
            guard.retain(|_, weak| weak.strong_count() > 0);
        }
        if let Some(existing) = guard.get(canonical_path).and_then(Weak::upgrade) {
            return existing;
        }
        let created = Arc::new(AsyncMutex::new(()));
        guard.insert(canonical_path.to_path_buf(), Arc::downgrade(&created));
        created
    }
}
