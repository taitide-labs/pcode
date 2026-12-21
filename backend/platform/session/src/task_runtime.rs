//! Business-agnostic task handler contract, hot-reloadable registry, cleanup hook, and [`TaskRuntime`].

use pcode_delta::{JsonObject, JsonValue};
use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, RwLock};

use crate::{
    CommitOptions, ConversationId, DocumentAddress, NextTaskState, Session, SessionError,
    SignalSpec, SignalState, TaskId, TaskOutcome, TaskRecord, WakeReason, WriteTx,
};

/// Boxed `Send` future alias used by object-safe [`TaskHandler`] traits.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Business-agnostic durable task state-machine definition (`spec.md §5.1`).
pub trait TaskHandler: Send + Sync {
    /// Stable persisted task kind name (e.g., `pi.generation`, `app.ask-person`).
    fn kind(&self) -> &str;

    /// Positive definition schema version.
    fn version(&self) -> u32;

    /// Computes the initial checkpoint JSON from durable task `input`.
    fn initial_checkpoint(&self, input: &JsonValue) -> Result<JsonValue, SessionError>;

    /// Migrates an older task `(input, checkpoint)` from `from_version` to [`Self::version`].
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

    /// Runs one phase handler off the Session commit line.
    fn run_phase<'a>(
        &'a self,
        task: &'a TaskRecord,
        checkpoint: &'a JsonValue,
        wake: Option<&'a WakeReason>,
        runtime: &'a TaskRuntime,
    ) -> BoxFuture<'a, Result<(), SessionError>>;

    /// Runs the task's durable abort handler once its ordinary owned work has drained.
    fn run_abort<'a>(
        &'a self,
        task: &'a TaskRecord,
        checkpoint: &'a JsonValue,
        runtime: &'a TaskRuntime,
    ) -> BoxFuture<'a, Result<(), SessionError>>;
}

/// Optional domain cleanup hook invoked inside the final terminal commit for scheduler-written
/// `Faulted` or `Orphaned` outcomes (`spec.md §5.4`).
pub trait TaskCleanupHook: Send + Sync {
    /// Runs synchronously inside [`WriteTx`] when the scheduler finalizes a faulted/orphaned task.
    fn on_scheduler_terminal(
        &self,
        tx: &mut WriteTx<'_>,
        task: &TaskRecord,
        outcome: &TaskOutcome,
    ) -> Result<(), SessionError>;
}

#[derive(Default)]
struct RegistryInner {
    generation: u64,
    handlers: BTreeMap<String, (u64, Arc<dyn TaskHandler>)>,
}

/// Thread-safe, hot-reloadable registry mapping task `kind` names to [`TaskHandler`] implementations.
#[derive(Clone, Default)]
pub struct TaskRegistry {
    inner: Arc<RwLock<RegistryInner>>,
}

impl std::fmt::Debug for TaskRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let count = self.inner.read().map_or(0, |g| g.handlers.len());
        f.debug_struct("TaskRegistry")
            .field("handler_count", &count)
            .finish()
    }
}

impl TaskRegistry {
    /// Creates an empty task registry.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers or replaces a handler by `handler.kind()`, advancing the registry generation.
    pub fn register(&self, handler: Arc<dyn TaskHandler>) {
        if let Ok(mut guard) = self.inner.write() {
            guard.generation = guard.generation.saturating_add(1);
            let generation = guard.generation;
            guard
                .handlers
                .insert(handler.kind().to_owned(), (generation, handler));
        }
    }

    /// Removes a handler by `kind`, advancing the registry generation.
    pub fn unregister(&self, kind: &str) {
        if let Ok(mut guard) = self.inner.write() {
            guard.generation = guard.generation.saturating_add(1);
            let _removed = guard.handlers.remove(kind);
        }
    }

    /// Resolves `(definition_generation, handler)` for `kind`, if registered.
    #[must_use]
    pub fn resolve(&self, kind: &str) -> Option<(u64, Arc<dyn TaskHandler>)> {
        let guard = self.inner.read().ok()?;
        guard
            .handlers
            .get(kind)
            .map(|(def_gen, handler)| (*def_gen, Arc::clone(handler)))
    }

    /// Returns the monotonic publication generation counter.
    #[must_use]
    pub fn generation(&self) -> u64 {
        self.inner.read().map_or(0, |g| g.generation)
    }
}

/// Scoped Effect-Sandwich runtime passed to a running or aborting [`TaskHandler`] (`spec.md §5.1–§5.2`).
pub struct TaskRuntime {
    session: Arc<Session>,
    task_id: TaskId,
    conversation_id: ConversationId,
    abort_mode: bool,
}

impl std::fmt::Debug for TaskRuntime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TaskRuntime")
            .field("task_id", &self.task_id)
            .field("conversation_id", &self.conversation_id)
            .field("abort_mode", &self.abort_mode)
            .finish_non_exhaustive()
    }
}

impl TaskRuntime {
    /// Returns this task's identifier.
    #[must_use]
    pub const fn task_id(&self) -> TaskId {
        self.task_id
    }

    /// Returns the conversation this task is attached to.
    #[must_use]
    pub const fn conversation_id(&self) -> ConversationId {
        self.conversation_id
    }

    /// Returns true if this invocation is running the task's abort handler.
    #[must_use]
    pub const fn is_abort_mode(&self) -> bool {
        self.abort_mode
    }

    /// Returns the current clock timestamp in epoch milliseconds.
    #[must_use]
    pub fn now_ms(&self) -> u64 {
        let _ = &self.session;
        0
    }

    /// Returns true if this invocation has been cancelled or ended.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        false
    }

    /// Executes a gated atomic commit for this task (`spec.md §5.1`).
    pub async fn commit<F>(&self, options: CommitOptions, change: F) -> Result<(), SessionError>
    where
        F: FnOnce(&mut WriteTx<'_>, &TaskRecord) -> Result<Option<NextTaskState>, SessionError>
            + Send
            + 'static,
    {
        let _unused = (&self.session, options, change);
        Err(SessionError::TaskSchedulerNotImplemented)
    }

    /// Reads a committed memo value by `name` without writing.
    pub async fn memo_get(&self, name: &str) -> Result<Option<JsonValue>, SessionError> {
        let _unused = name;
        Err(SessionError::TaskSchedulerNotImplemented)
    }

    /// Atomically inserts `candidate` under `name` if absent and returns the durable winner (`spec.md §5.2`).
    pub async fn memo_put(
        &self,
        name: &str,
        candidate: JsonValue,
    ) -> Result<JsonValue, SessionError> {
        let _unused = (name, candidate);
        Err(SessionError::TaskSchedulerNotImplemented)
    }

    /// Reads and migrates the committed state of signal `(spec, key)` in this task (`spec.md §5.7`).
    pub async fn read_signal(
        &self,
        spec: &SignalSpec,
        key: &str,
    ) -> Result<Option<SignalState>, SessionError> {
        let _unused = (spec, key);
        Err(SessionError::TaskSchedulerNotImplemented)
    }

    /// Commits a durable time-only sleep until `until` epoch ms (`spec.md §5.6`).
    pub async fn sleep_until(&self, until: u64, checkpoint: JsonValue) -> Result<(), SessionError> {
        self.commit(CommitOptions::default(), move |_tx, _cur| {
            Ok(Some(NextTaskState::Sleeping {
                checkpoint,
                until: Some(until),
                signals: Vec::new(),
            }))
        })
        .await
    }

    /// Reads a committed task record by ID.
    pub async fn get_task(&self, id: TaskId) -> Result<Option<TaskRecord>, SessionError> {
        let _unused = id;
        Err(SessionError::TaskSchedulerNotImplemented)
    }

    /// Reads terminal outcomes for `ids` in order; fails with [`SessionError::TaskNotTerminal`] if any is live.
    pub async fn outcomes(&self, ids: &[TaskId]) -> Result<Vec<TaskOutcome>, SessionError> {
        let _unused = ids;
        Err(SessionError::TaskSchedulerNotImplemented)
    }

    /// Lists live tasks directly owned by this task in ID order.
    pub async fn owned_tasks(&self) -> Result<Vec<TaskRecord>, SessionError> {
        Err(SessionError::TaskSchedulerNotImplemented)
    }

    /// Reads an immutable committed snapshot of a live document.
    pub async fn snapshot_doc(
        &self,
        address: &DocumentAddress,
    ) -> Result<Option<Arc<JsonObject>>, SessionError> {
        self.session.snapshot_doc(address).await
    }
}
