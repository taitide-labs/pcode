use pcode_delta::JsonValue;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

use crate::{ConversationId, SessionError, TaskId, TaskRecord, TaskStatus};

pub use pcode_contracts_core::{
    AbortReason, JoinPolicy, SignalDeliveryResult, SignalKey, SignalMemoEntry, SignalMigrateFn,
    SignalSpec, SignalState, SignalValidateFn, TaskBlockedReason, TaskOutcome, TaskOutcomeError,
    Wake, WakeReason, signal_memo_key,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "camelCase")]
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
        on: Vec<TaskId>,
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NextTaskState {
    Running {
        checkpoint: JsonValue,
    },
    Waiting {
        checkpoint: JsonValue,
        on: Vec<TaskId>,
        policy: JoinPolicy,
    },
    Sleeping {
        checkpoint: JsonValue,
        until: Option<u64>,
        signals: Vec<SignalKey>,
    },
    Terminal {
        outcome: TaskOutcome,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskEnvelopeData {
    pub state: TaskEnvelopeState,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub memos: BTreeMap<String, JsonValue>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub abort_reason: Option<AbortReason>,
    #[serde(default)]
    pub abandon_on_restart: bool,
}

impl TaskEnvelopeData {
    pub fn write_into(&self, record: &mut TaskRecord) -> Result<(), SessionError> {
        record.status = self.state.status();
        record.state_data =
            serde_json::to_value(self).map_err(|err| SessionError::InvalidTaskState {
                detail: err.to_string(),
            })?;
        Ok(())
    }

    pub fn from_record(record: &TaskRecord) -> Result<Self, SessionError> {
        serde_json::from_value(record.state_data.clone()).map_err(|err| {
            SessionError::InvalidTaskState {
                detail: format!("task {} envelope decode failed: {err}", record.id.get()),
            }
        })
    }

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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskOwnership {
    Conversation,
    Task(TaskId),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskCreateOptions {
    pub ownership: TaskOwnership,
    pub conversation_id: ConversationId,
    pub background: bool,
    pub abandon_on_restart: bool,
}
