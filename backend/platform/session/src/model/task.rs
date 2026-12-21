//! Typed durable task state machine, structured concurrency ownership, signals, and wakeups (`spec.md §5`).

use pcode_delta::JsonValue;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::Arc;

use crate::{ConversationId, SessionError, TaskId, TaskRecord, TaskStatus};

/// Structured error carried by a `failed` or `faulted` task outcome.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskOutcomeError {
    /// Human-readable error message.
    pub message: String,
    /// Optional structured diagnostic detail (e.g., `{"reason": "restart_limit"}`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<JsonValue>,
}

/// Final outcome recorded when a task enters `Completing` or `Terminal` (`spec.md §5.1`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "camelCase")]
pub enum TaskOutcome {
    /// Task completed normally with a JSON result receipt.
    Completed { result: JsonValue },
    /// Task decided it failed with an error and optional partial result.
    Failed {
        error: TaskOutcomeError,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        result: Option<JsonValue>,
    },
    /// Task's abort handler ran and finalized cancellation.
    Aborted {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        result: Option<JsonValue>,
    },
    /// Task was aborted while blocked (missing/incompatible definition) so no task code ran.
    Orphaned { reason: String },
    /// Scheduler terminated the task due to an uncaught error, stall, or restart limit.
    Faulted { error: TaskOutcomeError },
}

impl TaskOutcome {
    /// Returns true if this outcome is `Completed` (no cancellation intent for owned children).
    #[must_use]
    pub const fn is_completed(&self) -> bool {
        matches!(self, Self::Completed { .. })
    }
}

/// Wait join policy controlling when a `Waiting` task resumes (`spec.md §5.5`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum JoinPolicy {
    /// Abort remaining owned targets on first non-`completed` target; resume once all are terminal.
    FailFast,
    /// Wait for every target in `on` to reach `Terminal` without aborting siblings.
    AllSettled,
    /// Resume once at least one target in `on` reaches `Terminal`.
    Any,
}

/// Reason a parked task resumed, written by the reservation commit (`spec.md §5.1, §5.6`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "reason", rename_all = "camelCase")]
pub enum WakeReason {
    /// Plain time sleep reached `until`.
    Time,
    /// Signal sleep reached `until` before any listed signal arrived.
    Expired,
    /// Listed signal key held an unconsumed value.
    Signal { signal: String, key: String },
    /// One or more target tasks in `waiting.on` reached `Terminal`.
    Tasks { ended: Vec<TaskId> },
}

/// Distinction between a normal abort mark and an abandonment after host restart (`spec.md §5.4`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum AbortReason {
    /// Task was created with `abandon_on_restart` and abandoned after host restart.
    Restart,
}

/// Derived runtime reason a live task cannot currently be reserved (`spec.md §5.4`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskBlockedReason {
    /// No task handler is registered for `TaskRecord::kind`.
    MissingTask,
    /// Registered handler version is older than the stored task version.
    TaskTooOld,
    /// Registered handler's migration from an older version failed.
    MigrationFailed,
}

impl TaskBlockedReason {
    /// Returns the canonical snake_case diagnostic string used in `Orphaned { reason }`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::MissingTask => "missing_task",
            Self::TaskTooOld => "task_too_old",
            Self::MigrationFailed => "migration_failed",
        }
    }
}

/// Host liveness summary answering whether a running process is needed now or at a future deadline.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Wake {
    /// True if any runnable task, running invocation, due sleep, settled wait, or pending reconcile exists.
    pub active: bool,
    /// Earliest future `until` deadline (epoch ms) among sleeping tasks not yet due.
    pub at: Option<u64>,
}

/// Typed key identifying one signal wait (`signal` name + per-wait `key`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct SignalKey {
    /// Signal definition name (non-empty, must not contain `/`).
    pub signal: String,
    /// Wait-specific key (non-empty; serves one wait).
    pub key: String,
}

impl SignalKey {
    /// Validates and constructs a [`SignalKey`].
    pub fn new(signal: impl Into<String>, key: impl Into<String>) -> Result<Self, SessionError> {
        let signal_str = signal.into();
        let key_str = key.into();
        if signal_str.is_empty() || signal_str.contains('/') {
            return Err(SessionError::InvalidSignalSpec {
                detail: "signal name must be non-empty and contain no '/'".to_owned(),
            });
        }
        if key_str.is_empty() {
            return Err(SessionError::InvalidSignalSpec {
                detail: "signal key must be non-empty".to_owned(),
            });
        }
        Ok(Self {
            signal: signal_str,
            key: key_str,
        })
    }
}

/// Computes the reserved task memo key storing a signal key's state (`spec.md §5.7`).
#[must_use]
pub fn signal_memo_key(signal: &str, key: &str) -> String {
    format!("pi.signal.{signal}/{key}")
}

/// Schema validator predicate for a [`SignalSpec`].
pub type SignalValidateFn = Arc<dyn Fn(&JsonValue) -> bool + Send + Sync>;

/// Version migrator for a [`SignalSpec`] upgrading stored payloads from `from_version`.
pub type SignalMigrateFn =
    Arc<dyn Fn(JsonValue, u32) -> Result<JsonValue, SessionError> + Send + Sync>;

/// Versioned signal definition validating deliveries and migrating reads (`spec.md §5.7`).
#[derive(Clone)]
pub struct SignalSpec {
    name: String,
    version: u32,
    validate: SignalValidateFn,
    migrate: Option<SignalMigrateFn>,
}

impl std::fmt::Debug for SignalSpec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SignalSpec")
            .field("name", &self.name)
            .field("version", &self.version)
            .finish_non_exhaustive()
    }
}

impl SignalSpec {
    /// Constructs a validated signal definition (`version >= 1`, `name` non-empty and without `/`).
    pub fn new(
        name: impl Into<String>,
        version: u32,
        validate: SignalValidateFn,
        migrate: Option<SignalMigrateFn>,
    ) -> Result<Self, SessionError> {
        let name_str = name.into();
        if name_str.is_empty() || name_str.contains('/') {
            return Err(SessionError::InvalidSignalSpec {
                detail: "signal name must be non-empty and contain no '/'".to_owned(),
            });
        }
        if version == 0 {
            return Err(SessionError::InvalidSignalSpec {
                detail: "signal version must be a positive integer".to_owned(),
            });
        }
        Ok(Self {
            name: name_str,
            version,
            validate,
            migrate,
        })
    }

    /// Returns the signal definition name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Returns the current schema version.
    #[must_use]
    pub const fn version(&self) -> u32 {
        self.version
    }

    /// Builds a validated [`SignalKey`] for this signal.
    pub fn key(&self, key: impl Into<String>) -> Result<SignalKey, SessionError> {
        SignalKey::new(self.name.clone(), key)
    }

    /// Checks whether `value` matches this signal's schema.
    #[must_use]
    pub fn is_valid(&self, value: &JsonValue) -> bool {
        (self.validate)(value)
    }

    /// Migrates and validates a stored signal payload read at `stored_version`.
    pub fn migrate_value(
        &self,
        value: JsonValue,
        stored_version: u32,
    ) -> Result<JsonValue, SessionError> {
        if stored_version > self.version {
            return Err(SessionError::InvalidTaskState {
                detail: format!(
                    "signal `{}` stored version {stored_version} is newer than {}",
                    self.name, self.version
                ),
            });
        }
        let upgraded = if stored_version == self.version {
            value
        } else {
            let Some(ref migrator) = self.migrate else {
                return Err(SessionError::InvalidTaskState {
                    detail: format!(
                        "signal `{}` missing migrator from version {stored_version} to {}",
                        self.name, self.version
                    ),
                });
            };
            migrator(value, stored_version)?
        };
        if !self.is_valid(&upgraded) {
            return Err(SessionError::InvalidTaskState {
                detail: format!(
                    "migrated signal `{}` value failed schema validation",
                    self.name
                ),
            });
        }
        Ok(upgraded)
    }
}

/// Internal memo encoding of one signal key (`spec.md §5.7`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum SignalMemoEntry {
    /// Delivered value with schema version and consumption flag.
    Value {
        version: u32,
        value: JsonValue,
        #[serde(default)]
        consumed: bool,
    },
    /// Key expired when its sleep deadline elapsed before delivery.
    Expired { expired: bool },
}

/// Committed signal state returned by `read_signal` (`spec.md §5.7`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum SignalState {
    /// Signal value was delivered (and migrated to the reader's version).
    Value { value: JsonValue },
    /// Signal key expired before any value arrived.
    Expired,
}

/// Deterministic outcome of delivering a signal (`spec.md §5.7`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SignalDeliveryResult {
    /// Value was durably accepted under the key.
    Delivered,
    /// Key already held a value (consumed or not).
    Duplicate,
    /// Key was empty or value failed schema validation.
    Invalid,
    /// Target task is terminal/completing/abort-marked, or key expired.
    Closed,
    /// Target task does not exist.
    NotFound,
}

/// Full six-state task lifecycle envelope (`spec.md §5.1`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "camelCase")]
pub enum TaskEnvelopeState {
    /// Ready for reservation by the scheduler.
    Pending {
        checkpoint: JsonValue,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        wake: Option<WakeReason>,
    },
    /// Currently reserved and running off the commit line.
    Running {
        checkpoint: JsonValue,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        wake: Option<WakeReason>,
    },
    /// Parked waiting for other tasks in `on` according to `policy`.
    Waiting {
        checkpoint: JsonValue,
        on: Vec<TaskId>,
        policy: JoinPolicy,
    },
    /// Parked waiting for `until` and/or `signals`.
    Sleeping {
        checkpoint: JsonValue,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        until: Option<u64>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        signals: Vec<SignalKey>,
    },
    /// Outcome finalized; holding until ordinary owned children finish.
    Completing { outcome: TaskOutcome },
    /// Final immutable terminal receipt.
    Terminal { outcome: TaskOutcome },
}

impl TaskEnvelopeState {
    /// Maps this rich state to its persisted [`TaskStatus`] discriminant.
    #[must_use]
    pub const fn status(&self) -> TaskStatus {
        match self {
            Self::Pending { .. } => TaskStatus::Pending,
            Self::Running { .. } => TaskStatus::Running,
            Self::Waiting { .. } => TaskStatus::Waiting,
            Self::Sleeping { .. } => TaskStatus::Sleeping,
            Self::Completing { .. } => TaskStatus::Completing,
            Self::Terminal { .. } => TaskStatus::Terminal,
        }
    }

    /// Returns the checkpoint JSON if the task has not entered `Completing`/`Terminal`.
    #[must_use]
    pub const fn checkpoint(&self) -> Option<&JsonValue> {
        match self {
            Self::Pending { checkpoint, .. }
            | Self::Running { checkpoint, .. }
            | Self::Waiting { checkpoint, .. }
            | Self::Sleeping { checkpoint, .. } => Some(checkpoint),
            Self::Completing { .. } | Self::Terminal { .. } => None,
        }
    }

    /// Returns the held or terminal outcome if present.
    #[must_use]
    pub const fn outcome(&self) -> Option<&TaskOutcome> {
        match self {
            Self::Completing { outcome } | Self::Terminal { outcome } => Some(outcome),
            Self::Pending { .. }
            | Self::Running { .. }
            | Self::Waiting { .. }
            | Self::Sleeping { .. } => None,
        }
    }

    /// Returns the preserved [`WakeReason`] for `Pending` or `Running` states.
    #[must_use]
    pub const fn wake(&self) -> Option<&WakeReason> {
        match self {
            Self::Pending { wake, .. } | Self::Running { wake, .. } => wake.as_ref(),
            Self::Waiting { .. }
            | Self::Sleeping { .. }
            | Self::Completing { .. }
            | Self::Terminal { .. } => None,
        }
    }

    /// Compares two states ignoring `wake`, used to detect durable progress (`spec.md §5.4`).
    #[must_use]
    pub fn eq_ignoring_wake(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Pending { checkpoint: a, .. }, Self::Pending { checkpoint: b, .. })
            | (Self::Running { checkpoint: a, .. }, Self::Running { checkpoint: b, .. }) => a == b,
            (
                Self::Waiting {
                    checkpoint: c1,
                    on: o1,
                    policy: p1,
                },
                Self::Waiting {
                    checkpoint: c2,
                    on: o2,
                    policy: p2,
                },
            ) => c1 == c2 && o1 == o2 && p1 == p2,
            (
                Self::Sleeping {
                    checkpoint: c1,
                    until: u1,
                    signals: s1,
                },
                Self::Sleeping {
                    checkpoint: c2,
                    until: u2,
                    signals: s2,
                },
            ) => c1 == c2 && u1 == u2 && s1 == s2,
            (Self::Completing { outcome: a }, Self::Completing { outcome: b })
            | (Self::Terminal { outcome: a }, Self::Terminal { outcome: b }) => a == b,
            (
                Self::Pending { .. }
                | Self::Running { .. }
                | Self::Waiting { .. }
                | Self::Sleeping { .. }
                | Self::Completing { .. }
                | Self::Terminal { .. },
                _,
            ) => false,
        }
    }
}

/// Next state a task handler is allowed to commit for itself (cannot write `Pending`, `Completing`, or `wake`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NextTaskState {
    /// Continue running with a replacement checkpoint.
    Running { checkpoint: JsonValue },
    /// Park waiting on target tasks.
    Waiting {
        checkpoint: JsonValue,
        on: Vec<TaskId>,
        policy: JoinPolicy,
    },
    /// Park sleeping on a deadline and/or signals.
    Sleeping {
        checkpoint: JsonValue,
        until: Option<u64>,
        signals: Vec<SignalKey>,
    },
    /// Finalize outcome (automatically downgraded to `Completing` if ordinary owned work is live).
    Terminal { outcome: TaskOutcome },
}

/// Persisted JSON payload stored inside [`TaskRecord::state_data`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskEnvelopeData {
    /// Typed six-state task machine state.
    pub state: TaskEnvelopeState,
    /// First-writer-wins memos and signal entries (cleared on `Completing`/`Terminal`).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub memos: BTreeMap<String, JsonValue>,
    /// Optional restart-abandonment reason on an abort mark.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub abort_reason: Option<AbortReason>,
    /// True if this task should be abandoned with `AbortReason::Restart` after host restart.
    #[serde(default)]
    pub abandon_on_restart: bool,
}

impl TaskEnvelopeData {
    /// Encodes this envelope into `TaskRecord.state_data` and synchronizes `TaskRecord.status`.
    pub fn write_into(&self, record: &mut TaskRecord) -> Result<(), SessionError> {
        record.status = self.state.status();
        record.state_data =
            serde_json::to_value(self).map_err(|err| SessionError::InvalidTaskState {
                detail: err.to_string(),
            })?;
        Ok(())
    }

    /// Decodes a [`TaskEnvelopeData`] from a [`TaskRecord`].
    pub fn from_record(record: &TaskRecord) -> Result<Self, SessionError> {
        serde_json::from_value(record.state_data.clone()).map_err(|err| {
            SessionError::InvalidTaskState {
                detail: format!("task {} envelope decode failed: {err}", record.id.get()),
            }
        })
    }

    /// Reads a decoded [`SignalMemoEntry`] for `(signal, key)` if present.
    pub fn get_signal_memo(
        &self,
        signal: &str,
        key: &str,
    ) -> Result<Option<SignalMemoEntry>, SessionError> {
        let memo_key = signal_memo_key(signal, key);
        let Some(raw) = self.memos.get(&memo_key) else {
            return Ok(None);
        };
        serde_json::from_value(raw.clone())
            .map(Some)
            .map_err(|err| SessionError::InvalidTaskState {
                detail: format!("invalid signal memo `{memo_key}`: {err}"),
            })
    }

    /// Writes a [`SignalMemoEntry`] into `memos` for `(signal, key)`.
    pub fn set_signal_memo(
        &mut self,
        signal: &str,
        key: &str,
        entry: &SignalMemoEntry,
    ) -> Result<(), SessionError> {
        let memo_key = signal_memo_key(signal, key);
        let encoded =
            serde_json::to_value(entry).map_err(|err| SessionError::InvalidTaskState {
                detail: err.to_string(),
            })?;
        self.memos.insert(memo_key, encoded);
        Ok(())
    }
}

/// Required explicit ownership declaration when creating a task (`spec.md §5.5`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskOwnership {
    /// Top-level task owned directly by its conversation.
    Conversation,
    /// Child task owned by a live parent task.
    Task(TaskId),
}

/// Options supplied to `WriteTx::create_task` (`spec.md §5.1`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskCreateOptions {
    /// Owning conversation or owning parent task.
    pub ownership: TaskOwnership,
    /// Target conversation scope.
    pub conversation_id: ConversationId,
    /// Background boundary flag (valid only for conversation-owned tasks).
    pub background: bool,
    /// Mark task for abandonment on host restart (`spec.md §5.4`).
    pub abandon_on_restart: bool,
}
