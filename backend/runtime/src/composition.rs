//! Backend runtime lifecycle factory wiring `SqliteStorage`/`MemoryStorage` into [`Harness`].

use pcode_backend_core::Clock;
use pcode_backend_infra::SqliteStorage;
use pcode_harness_adapters::Harness;
use pcode_harness_domain::HarnessError;
use pcode_harness_features::ModelProvider;
use pcode_harness_public::HarnessSettings;
use pcode_session::{MemoryStorage, SessionError, Storage};
use std::path::Path;
use std::sync::Arc;

/// Assembled backend runtime owning the durable Agent Harness instance.
#[derive(Debug)]
pub struct BackendRuntime {
    harness: Harness,
}

impl BackendRuntime {
    /// Opens a file-backed SQLite durable runtime at `db_path`.
    pub fn open_sqlite(
        db_path: &Path,
        clock: Arc<dyn Clock>,
        provider: Arc<dyn ModelProvider>,
        settings: HarnessSettings,
    ) -> Result<Self, HarnessError> {
        let storage = SqliteStorage::open_file(db_path).map_err(SessionError::from)?;
        let harness = Harness::open(Arc::new(storage), clock, provider, settings)?;
        Ok(Self { harness })
    }

    /// Opens an in-memory durable runtime for ephemeral runs or testing.
    pub fn open_in_memory(
        clock: Arc<dyn Clock>,
        provider: Arc<dyn ModelProvider>,
        settings: HarnessSettings,
    ) -> Result<Self, HarnessError> {
        let storage: Arc<dyn Storage> = Arc::new(MemoryStorage::new());
        let harness = Harness::open(storage, clock, provider, settings)?;
        Ok(Self { harness })
    }

    /// Returns a reference to the assembled [`Harness`].
    #[must_use]
    pub const fn harness(&self) -> &Harness {
        &self.harness
    }
}
