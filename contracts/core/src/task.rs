//! Runtime-free durable task lifecycle, join policy, wakeup, and versioned signal primitives.

use pcode_delta::JsonValue;
use serde::{Deserialize, Serialize};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use thiserror::Error;

use crate::TaskId;

/// Boxed `Send` future alias used across object-safe async contract traits.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Lightweight validation/migration error for runtime-free contracts.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ContractError {
    /// Signal name, key, or version violated contract invariants.
    #[error("invalid signal specification: {detail}")]
    InvalidSignalSpec { detail: String },

    /// Signal payload migration or schema validation failed.
    #[error("invalid signal payload: {detail}")]
    InvalidSignalPayload { detail: String },
}

/// Persisted lifecycle state discriminant of a durable task (`spec.md §5`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum TaskStatus {
    /// Created and ready for scheduler reservation.
    Pending,
    /// Reserved and running a phase handler off the commit line.
    Running,
    /// Parked waiting for other tasks to reach terminal state.
    Waiting,
    /// Parked waiting for time and/or external signals.
    Sleeping,
    /// Outcome recorded, holding until ordinary owned children finish.
    Completing,
    /// Final immutable result receipt.
    Terminal,
}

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
    pub fn new(signal: impl Into<String>, key: impl Into<String>) -> Result<Self, ContractError> {
        let signal_str = signal.into();
        let key_str = key.into();
        if signal_str.is_empty() || signal_str.contains('/') {
            return Err(ContractError::InvalidSignalSpec {
                detail: "signal name must be non-empty and contain no '/'".to_owned(),
            });
        }
        if key_str.is_empty() {
            return Err(ContractError::InvalidSignalSpec {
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
    Arc<dyn Fn(JsonValue, u32) -> Result<JsonValue, ContractError> + Send + Sync>;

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
    ) -> Result<Self, ContractError> {
        let name_str = name.into();
        if name_str.is_empty() || name_str.contains('/') {
            return Err(ContractError::InvalidSignalSpec {
                detail: "signal name must be non-empty and contain no '/'".to_owned(),
            });
        }
        if version == 0 {
            return Err(ContractError::InvalidSignalSpec {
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
    pub fn key(&self, key: impl Into<String>) -> Result<SignalKey, ContractError> {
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
    ) -> Result<JsonValue, ContractError> {
        if stored_version > self.version {
            return Err(ContractError::InvalidSignalPayload {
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
                return Err(ContractError::InvalidSignalPayload {
                    detail: format!(
                        "signal `{}` missing migrator from version {stored_version} to {}",
                        self.name, self.version
                    ),
                });
            };
            migrator(value, stored_version)?
        };
        if !self.is_valid(&upgraded) {
            return Err(ContractError::InvalidSignalPayload {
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
