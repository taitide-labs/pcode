use pcode_backend_core::MonotonicCounter;
use pcode_delta::JsonValue;
use pcode_durable_core::{BoxFuture, SessionError, StorageError, TaskRecord, WakeReason};
use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};
use tokio::sync::Notify;

use super::TaskRuntime;

pub trait TaskHandler: Send + Sync {
    fn kind(&self) -> &str;

    fn version(&self) -> u32;

    fn initial_checkpoint(&self, input: &JsonValue) -> Result<JsonValue, SessionError>;

    fn migrate(
        &self,
        input: JsonValue,
        checkpoint: JsonValue,
        from_version: u32,
    ) -> Result<(JsonValue, JsonValue), SessionError> {
        drop((input, checkpoint));
        Err(SessionError::InvalidTaskState {
            detail: format!(
                "task `{}` has no migrator from version {from_version} to {}",
                self.kind(),
                self.version()
            ),
        })
    }

    fn run_phase<'a>(
        &'a self,
        task: &'a TaskRecord,
        checkpoint: &'a JsonValue,
        wake: Option<&'a WakeReason>,
        runtime: &'a TaskRuntime,
    ) -> BoxFuture<'a, Result<(), SessionError>>;

    fn run_abort<'a>(
        &'a self,
        task: &'a TaskRecord,
        checkpoint: &'a JsonValue,
        runtime: &'a TaskRuntime,
    ) -> BoxFuture<'a, Result<(), SessionError>>;
}

#[derive(Default)]
struct RegistryInner {
    generation: MonotonicCounter,
    handlers: BTreeMap<String, (u64, Arc<dyn TaskHandler>)>,
}

#[derive(Clone, Default)]
pub struct TaskRegistry {
    inner: Arc<RwLock<RegistryInner>>,
    changed: Arc<Notify>,
}

impl std::fmt::Debug for TaskRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let count = self.inner.read().map_or(0, |g| g.handlers.len());
        f.debug_struct("TaskRegistry")
            .field("handler_count", &count)
            .finish_non_exhaustive()
    }
}

impl TaskRegistry {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(&self, handler: Arc<dyn TaskHandler>) -> Result<u64, SessionError> {
        let generation = {
            let mut guard = self.inner.write().map_err(|err| {
                SessionError::Storage(StorageError::Backend {
                    detail: format!("task registry lock poisoned: {err}"),
                })
            })?;
            let generation =
                guard
                    .generation
                    .next_id()
                    .map_err(|err| SessionError::CounterOverflow {
                        detail: format!("task registry generation overflow: {err}"),
                    })?;
            guard
                .handlers
                .insert(handler.kind().to_owned(), (generation, handler));
            generation
        };
        self.changed.notify_waiters();
        Ok(generation)
    }

    pub fn unregister(&self, kind: &str) -> Result<u64, SessionError> {
        let generation = {
            let mut guard = self.inner.write().map_err(|err| {
                SessionError::Storage(StorageError::Backend {
                    detail: format!("task registry lock poisoned: {err}"),
                })
            })?;
            let generation =
                guard
                    .generation
                    .next_id()
                    .map_err(|err| SessionError::CounterOverflow {
                        detail: format!("task registry generation overflow: {err}"),
                    })?;
            let _removed = guard.handlers.remove(kind);
            generation
        };
        self.changed.notify_waiters();
        Ok(generation)
    }

    #[must_use]
    pub fn resolve(&self, kind: &str) -> Option<(u64, Arc<dyn TaskHandler>)> {
        let guard = self.inner.read().ok()?;
        guard
            .handlers
            .get(kind)
            .map(|(def_gen, handler)| (*def_gen, Arc::clone(handler)))
    }

    #[must_use]
    pub fn generation(&self) -> u64 {
        self.inner.read().map_or(0, |g| g.generation.current())
    }

    pub(crate) fn change_notify(&self) -> Arc<Notify> {
        Arc::clone(&self.changed)
    }
}

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<TaskRegistry>();
};
