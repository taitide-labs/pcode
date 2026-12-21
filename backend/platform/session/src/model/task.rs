//! Typed durable task state machine envelope and explicit ownership options (`spec.md §5`).

use pcode_delta::JsonValue;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

use crate::{ConversationId, SessionError, TaskId, TaskRecord, TaskStatus};

pub use pcode_contracts_core::{
    AbortReason, JoinPolicy, SignalDeliveryResult, SignalKey, SignalMemoEntry, SignalMigrateFn,
    SignalSpec, SignalState, SignalValidateFn, TaskBlockedReason, TaskOutcome, TaskOutcomeError,
    Wake, WakeReason, signal_memo_key,
};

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
