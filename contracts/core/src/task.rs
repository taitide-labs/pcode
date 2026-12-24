use pcode_delta::JsonValue;
use serde::{Deserialize, Serialize};
use smallvec::SmallVec;
use std::pin::Pin;
use thiserror::Error;

use crate::{SignalKey, TaskId};

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum ContractError {
    #[error("invalid signal specification: {detail}")]
    InvalidSignalSpec { detail: String },

    #[error("invalid signal payload: {detail}")]
    InvalidSignalPayload { detail: String },

    #[error("invalid document address: {detail}")]
    InvalidDocumentAddress { detail: String },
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

/// Strongly typed persisted lifecycle envelope for a durable task.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "camelCase")]
#[expect(
    clippy::exhaustive_enums,
    reason = "closed six-state durable task lifecycle"
)]
pub enum TaskEnvelopeState {
    Pending {
        checkpoint: JsonValue,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        wake: Option<WakeReason>,
    },
    Running {
        checkpoint: JsonValue,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        wake: Option<WakeReason>,
    },
    Waiting {
        checkpoint: JsonValue,
        on: SmallVec<[TaskId; 4]>,
        policy: JoinPolicy,
    },
    Sleeping {
        checkpoint: JsonValue,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        until: Option<u64>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        signals: Vec<SignalKey>,
    },
    Completing {
        outcome: TaskOutcome,
    },
    Terminal {
        outcome: TaskOutcome,
    },
}

impl TaskEnvelopeState {
    /// Returns the coarse [`TaskStatus`] corresponding to this envelope state.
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

    /// Returns the checkpoint payload if this task is not yet completing or terminal.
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

    /// Returns the terminal outcome once decided (`Completing` or `Terminal`).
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

    /// Returns the wake reason carried into a `Pending` or `Running` resumption.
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

    /// Compares two task envelope states for structural equality while ignoring transient wake
    /// metadata on `Pending`/`Running` states.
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
