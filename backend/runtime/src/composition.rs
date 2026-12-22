use pcode_backend_core::Clock;
use pcode_durable_core::{SessionError, Storage};
use pcode_durable_sqlite::SqliteStorage;
use pcode_harness_adapters::Harness;
use pcode_harness_domain::HarnessError;
use pcode_harness_features::ModelProvider;
use pcode_harness_public::HarnessSettings;
use std::path::Path;
use std::sync::Arc;

#[derive(Debug)]
pub struct BackendRuntime {
    harness: Harness,
}

impl BackendRuntime {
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

    pub fn open_in_memory(
        clock: Arc<dyn Clock>,
        provider: Arc<dyn ModelProvider>,
        settings: HarnessSettings,
    ) -> Result<Self, HarnessError> {
        let storage: Arc<dyn Storage> =
            Arc::new(SqliteStorage::open_in_memory().map_err(SessionError::from)?);
        let harness = Harness::open(storage, clock, provider, settings)?;
        Ok(Self { harness })
    }

    #[must_use]
    pub const fn harness(&self) -> &Harness {
        &self.harness
    }
}
