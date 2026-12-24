use pcode_delta::JsonValue;

use crate::{ConversationId, TaskId};

pub use pcode_contracts_core::{
    AbortReason, JoinPolicy, SignalDeliveryResult, SignalKey, SignalMemoEntry, SignalMigrateFn,
    SignalSpec, SignalState, SignalValidateFn, TaskBlockedReason, TaskEnvelopeState, TaskOutcome,
    TaskOutcomeError, Wake, WakeReason, signal_memo_key,
};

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
