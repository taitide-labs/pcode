//! Durable task scheduler orchestrating Effect Sandwich execution, structured concurrency,
//! restart reconciliation, cascade abort, signals, and host [`Wake`] notifications (`spec.md §5.4–§5.7`).

use pcode_delta::JsonValue;
use std::sync::Arc;

use crate::{
    ConversationId, Session, SessionError, SignalDeliveryResult, SignalSpec, TaskCleanupHook,
    TaskId, TaskOutcome, TaskRegistry, Wake,
};

/// Callback invoked when the Session's [`Wake`] state changes (`spec.md §5.6`).
pub type OnWakeFn = Arc<dyn Fn(Wake) + Send + Sync>;

/// Configuration for [`TaskScheduler`].
#[derive(Clone)]
pub struct SchedulerOptions {
    /// Maximum consecutive host-crash restarts without progress (`None` = unlimited; default `Some(5)`).
    pub restart_limit: Option<u32>,
    /// Optional callback notified whenever [`Wake`] changes.
    pub on_wake: Option<OnWakeFn>,
    /// Optional upper-layer cleanup hook invoked when scheduler finalizes `Faulted` or `Orphaned`.
    pub cleanup_hook: Option<Arc<dyn TaskCleanupHook>>,
}

impl Default for SchedulerOptions {
    fn default() -> Self {
        Self {
            restart_limit: Some(5),
            on_wake: None,
            cleanup_hook: None,
        }
    }
}

impl std::fmt::Debug for SchedulerOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SchedulerOptions")
            .field("restart_limit", &self.restart_limit)
            .finish_non_exhaustive()
    }
}

/// Result returned by [`TaskScheduler::abort_task`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AbortTaskResult {
    /// Task received a durable abort mark (or was already marked).
    Marked,
    /// Task was already terminal.
    AlreadyTerminal,
    /// Blocked task with no owned work was settled directly as `Orphaned`.
    Orphaned,
    /// Task ID does not exist.
    NotFound,
}

/// Durable structured-concurrency task scheduler running atop a [`Session`].
pub struct TaskScheduler {
    session: Arc<Session>,
    registry: TaskRegistry,
    options: SchedulerOptions,
}

impl std::fmt::Debug for TaskScheduler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TaskScheduler")
            .field("registry", &self.registry)
            .field("options", &self.options)
            .finish_non_exhaustive()
    }
}

impl TaskScheduler {
    /// Constructs a [`TaskScheduler`] bound to `session` and `registry`.
    #[must_use]
    pub fn new(session: Arc<Session>, registry: TaskRegistry, options: SchedulerOptions) -> Self {
        Self {
            session,
            registry,
            options,
        }
    }

    /// Returns a reference to the underlying [`Session`].
    #[must_use]
    pub fn session(&self) -> &Arc<Session> {
        &self.session
    }

    /// Returns a reference to the task definition [`TaskRegistry`].
    #[must_use]
    pub fn registry(&self) -> &TaskRegistry {
        &self.registry
    }

    /// Reconciles surviving `Running` tasks (incrementing `restarts`), evaluates `Completing` holds,
    /// and derives cascade/fail-fast abort marks after reopening storage (`spec.md §5.1, §5.4`).
    pub async fn reconcile_on_open(&self) -> Result<(), SessionError> {
        Err(SessionError::TaskSchedulerNotImplemented)
    }

    /// Performs one deterministic scheduling/reconciliation pass (reconcile + reserve & run ready work).
    /// Returns `true` if any durable state transition or handler step occurred.
    pub async fn step_once(&self) -> Result<bool, SessionError> {
        Err(SessionError::TaskSchedulerNotImplemented)
    }

    /// Drives scheduling passes until no task can make progress at the current clock time.
    pub async fn run_until_idle(&self) -> Result<(), SessionError> {
        Err(SessionError::TaskSchedulerNotImplemented)
    }

    /// Delivers a typed signal to a live task in its own commit (`spec.md §5.7`).
    pub async fn deliver_signal(
        &self,
        task_id: TaskId,
        spec: &SignalSpec,
        key: &str,
        value: JsonValue,
    ) -> Result<SignalDeliveryResult, SessionError> {
        let _unused = (task_id, spec, key, value);
        Err(SessionError::TaskSchedulerNotImplemented)
    }

    /// Durably marks a live task (or directly orphans a blocked leaf task) for cancellation (`spec.md §5.4`).
    pub async fn abort_task(&self, task_id: TaskId) -> Result<AbortTaskResult, SessionError> {
        let _unused = task_id;
        Err(SessionError::TaskSchedulerNotImplemented)
    }

    /// Marks all live tasks reachable from `conversation_id` (optionally crossing background boundaries).
    pub async fn abort_conversation(
        &self,
        conversation_id: ConversationId,
        include_background: bool,
    ) -> Result<Vec<TaskId>, SessionError> {
        let _unused = (conversation_id, include_background);
        Err(SessionError::TaskSchedulerNotImplemented)
    }

    /// Computes current host [`Wake`] (`{ active, at }`) without starting invocations (`spec.md §5.6`).
    pub async fn wake(&self) -> Result<Wake, SessionError> {
        Err(SessionError::TaskSchedulerNotImplemented)
    }

    /// Drives scheduling until `task_id` reaches `Terminal` and returns its final [`TaskOutcome`].
    pub async fn wait_for_task(&self, task_id: TaskId) -> Result<TaskOutcome, SessionError> {
        let _unused = task_id;
        Err(SessionError::TaskSchedulerNotImplemented)
    }

    /// Gracefully closes the scheduler, writing stopped running tasks back as `Pending` without
    /// incrementing `restarts` (`spec.md §5.1, §5.4`).
    pub async fn close(&self) -> Result<(), SessionError> {
        Err(SessionError::TaskSchedulerNotImplemented)
    }
}
