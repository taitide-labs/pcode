use pcode_backend_core::Clock;
use pcode_durable_core::{SessionError, Storage};
use pcode_durable_sqlite::{SqliteOptions, SqliteStorage, SqliteSynchronous};
use pcode_harness_adapters::{Harness, HarnessHostOptions, IntoModelRouter};
use pcode_harness_domain::HarnessError;
use pcode_harness_public::HarnessSettings;
use std::path::Path;
use std::sync::Arc;

#[derive(Debug)]
pub struct BackendRuntime {
    harness: Harness,
}

impl BackendRuntime {
    pub fn open_sqlite(
        db_path: impl AsRef<Path>,
        clock: Arc<dyn Clock>,
        models: impl IntoModelRouter,
        settings: HarnessSettings,
    ) -> Result<Self, HarnessError> {
        Self::open_sqlite_with_options(
            db_path,
            clock,
            models,
            settings,
            HarnessHostOptions::default(),
        )
    }

    pub fn open_sqlite_with_options(
        db_path: impl AsRef<Path>,
        clock: Arc<dyn Clock>,
        models: impl IntoModelRouter,
        settings: HarnessSettings,
        host: HarnessHostOptions,
    ) -> Result<Self, HarnessError> {
        let storage: Arc<dyn Storage> = Arc::new(
            SqliteStorage::open_file_with_options(
                db_path,
                SqliteOptions {
                    synchronous: SqliteSynchronous::Normal,
                    managed_checkpoint: true,
                },
            )
            .map_err(SessionError::from)?,
        );
        let harness = Harness::open_with_options(storage, clock, models, settings, host)?;
        Ok(Self { harness })
    }

    pub fn open_in_memory(
        clock: Arc<dyn Clock>,
        models: impl IntoModelRouter,
        settings: HarnessSettings,
    ) -> Result<Self, HarnessError> {
        Self::open_in_memory_with_options(clock, models, settings, HarnessHostOptions::default())
    }

    pub fn open_in_memory_with_options(
        clock: Arc<dyn Clock>,
        models: impl IntoModelRouter,
        settings: HarnessSettings,
        host: HarnessHostOptions,
    ) -> Result<Self, HarnessError> {
        let storage: Arc<dyn Storage> =
            Arc::new(SqliteStorage::open_in_memory().map_err(SessionError::from)?);
        let harness = Harness::open_with_options(storage, clock, models, settings, host)?;
        Ok(Self { harness })
    }

    #[must_use]
    pub const fn harness(&self) -> &Harness {
        &self.harness
    }

    pub async fn close(&self) -> Result<(), HarnessError> {
        self.harness.close().await
    }
}
