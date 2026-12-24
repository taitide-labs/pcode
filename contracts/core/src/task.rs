use pcode_delta::JsonValue;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::pin::Pin;
use std::sync::Arc;
use thiserror::Error;

use crate::TaskId;

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum ContractError {
    #[error("invalid signal specification: {detail}")]
    InvalidSignalSpec { detail: String },

    #[error("invalid signal payload: {detail}")]
    InvalidSignalPayload { detail: String },
}

/// Six-state lifecycle for durable structured-concurrency tasks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[expect(
    clippy::exhaustive_enums,
    reason = "closed six-state durable task lifecycle"
)]
pub enum TaskStatus {
    /// Ready to be reserved and executed by the scheduler.
    Pending,
    /// Currently reserved and executing in flight.
    Running,
    /// Suspended awaiting one or more target tasks under a [`JoinPolicy`].
    Waiting,
    /// Suspended awaiting a deadline and/or structured signals.
    Sleeping,
    /// Terminal outcome decided, draining owned foreground child work.
    Completing,
    /// Finished permanently; task documents have been retired.
    Terminal,
}

impl TaskStatus {
    /// Returns the canonical unquoted lowercase storage representation.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Running => "running",
            Self::Waiting => "waiting",
            Self::Sleeping => "sleeping",
            Self::Completing => "completing",
            Self::Terminal => "terminal",
        }
    }

    /// Parses the canonical unquoted lowercase storage representation.
    #[must_use]
    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "pending" => Some(Self::Pending),
            "running" => Some(Self::Running),
            "waiting" => Some(Self::Waiting),
            "sleeping" => Some(Self::Sleeping),
            "completing" => Some(Self::Completing),
            "terminal" => Some(Self::Terminal),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskOutcomeError {
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<JsonValue>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "camelCase")]
#[non_exhaustive]
pub enum TaskOutcome {
    Completed {
        result: JsonValue,
    },
    Failed {
        error: TaskOutcomeError,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        result: Option<JsonValue>,
    },
    Aborted {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        result: Option<JsonValue>,
    },
    Orphaned {
        reason: String,
    },
    Faulted {
        error: TaskOutcomeError,
    },
}

impl TaskOutcome {
    #[must_use]
    pub const fn is_completed(&self) -> bool {
        matches!(self, Self::Completed { .. })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[expect(
    clippy::exhaustive_enums,
    reason = "closed three-way structured concurrency join policy"
)]
pub enum JoinPolicy {
    FailFast,
    AllSettled,
    Any,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "reason", rename_all = "camelCase")]
#[non_exhaustive]
pub enum WakeReason {
    Time,
    Expired,
    Signal { signal: String, key: String },
    Tasks { ended: Vec<TaskId> },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub enum AbortReason {
    Restart,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum TaskBlockedReason {
    MissingTask,
    TaskTooOld,
    MigrationFailed,
}

impl TaskBlockedReason {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::MissingTask => "missing_task",
            Self::TaskTooOld => "task_too_old",
            Self::MigrationFailed => "migration_failed",
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Wake {
    pub active: bool,
    pub at: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
pub struct SignalKey {
    signal: String,
    key: String,
}

impl SignalKey {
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

    #[must_use]
    pub fn signal(&self) -> &str {
        &self.signal
    }

    #[must_use]
    pub fn key(&self) -> &str {
        &self.key
    }
}

impl<'de> Deserialize<'de> for SignalKey {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct RawSignalKey {
            signal: String,
            key: String,
        }
        let raw = RawSignalKey::deserialize(deserializer)?;
        Self::new(raw.signal, raw.key).map_err(serde::de::Error::custom)
    }
}

#[must_use]
pub fn signal_memo_key(signal: &str, key: &str) -> String {
    format!("sys.signal.{signal}/{key}")
}

pub type SignalValidateFn = Arc<dyn Fn(&JsonValue) -> bool + Send + Sync>;

pub type SignalMigrateFn =
    Arc<dyn Fn(JsonValue, u32) -> Result<JsonValue, ContractError> + Send + Sync>;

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

    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    #[must_use]
    pub const fn version(&self) -> u32 {
        self.version
    }

    pub fn key(&self, key: impl Into<String>) -> Result<SignalKey, ContractError> {
        SignalKey::new(self.name.clone(), key)
    }

    #[must_use]
    pub fn is_valid(&self, value: &JsonValue) -> bool {
        (self.validate)(value)
    }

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

#[derive(Debug, Clone, PartialEq, Eq)]
#[expect(
    clippy::exhaustive_enums,
    reason = "closed two-state persisted signal memo"
)]
pub enum SignalMemoEntry {
    Value {
        version: u32,
        value: JsonValue,
        consumed: bool,
    },
    Expired,
}

#[derive(Serialize, Deserialize)]
#[serde(untagged)]
enum WireSignalMemoEntry {
    Value {
        version: u32,
        value: JsonValue,
        #[serde(default)]
        consumed: bool,
    },
    Expired {
        expired: bool,
    },
}

impl Serialize for SignalMemoEntry {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Value {
                version,
                value,
                consumed,
            } => WireSignalMemoEntry::Value {
                version: *version,
                value: value.clone(),
                consumed: *consumed,
            }
            .serialize(serializer),
            Self::Expired => WireSignalMemoEntry::Expired { expired: true }.serialize(serializer),
        }
    }
}

impl<'de> Deserialize<'de> for SignalMemoEntry {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        match WireSignalMemoEntry::deserialize(deserializer)? {
            WireSignalMemoEntry::Value {
                version,
                value,
                consumed,
            } => Ok(Self::Value {
                version,
                value,
                consumed,
            }),
            WireSignalMemoEntry::Expired { expired: true } => Ok(Self::Expired),
            WireSignalMemoEntry::Expired { expired: false } => Err(serde::de::Error::custom(
                "expired signal memo entry must have `expired: true`",
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
#[expect(
    clippy::exhaustive_enums,
    reason = "closed two-state signal read result"
)]
pub enum SignalState {
    Value { value: JsonValue },
    Expired,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum SignalDeliveryResult {
    Delivered,
    Duplicate,
    Invalid,
    Closed,
    NotFound,
}
