use pcode_durable_core::{EntryDraft, EntryHead, EntryId};
use pcode_harness_public::{ConversationWindow, RunFailureReason};

use crate::{HarnessError, RESERVED_SYS_PREFIX, TASK_COMPACTION, TASK_GENERATION, TASK_TOOL};

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct EntryKind(String);

impl EntryKind {
    pub fn try_new(raw: impl Into<String>) -> Result<Self, HarnessError> {
        let value = raw.into();
        if value.is_empty() || value.contains('\0') {
            return Err(HarnessError::InvalidEntryKind {
                detail: "entry kind must be non-empty and contain no NUL bytes".to_owned(),
            });
        }
        Ok(Self(value))
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    #[must_use]
    pub fn is_sys_reserved(&self) -> bool {
        self.0.starts_with(RESERVED_SYS_PREFIX)
    }

    #[must_use]
    pub fn into_inner(self) -> String {
        self.0
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RequestId(String);

impl std::fmt::Display for EntryKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl AsRef<str> for EntryKind {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl RequestId {
    pub fn try_new(raw: impl Into<String>) -> Result<Self, HarnessError> {
        let value = raw.into();
        if value.is_empty() || value.contains('\0') {
            return Err(HarnessError::InvalidRequestId {
                detail: "request id must be non-empty and contain no NUL bytes".to_owned(),
            });
        }
        Ok(Self(value))
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    #[must_use]
    pub fn into_inner(self) -> String {
        self.0
    }
}

impl std::fmt::Display for RequestId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl AsRef<str> for RequestId {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ValidatedWindow {
    from: Option<EntryId>,
    min: usize,
    max: usize,
}

impl ValidatedWindow {
    pub const fn try_new(
        from: Option<EntryId>,
        min: usize,
        max: usize,
    ) -> Result<Self, HarnessError> {
        if min == 0 || max < min {
            return Err(HarnessError::InvalidWindow { min, max });
        }
        Ok(Self { from, min, max })
    }

    #[must_use]
    pub const fn from_entry(self) -> Option<EntryId> {
        self.from
    }

    #[must_use]
    pub const fn min(self) -> usize {
        self.min
    }

    #[must_use]
    pub const fn max(self) -> usize {
        self.max
    }
}

impl TryFrom<ConversationWindow> for ValidatedWindow {
    type Error = HarnessError;

    fn try_from(window: ConversationWindow) -> Result<Self, Self::Error> {
        Self::try_new(window.from, window.min, window.max)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BuiltinTaskKind {
    Generation,
    Tool,
    Compaction,
}

impl BuiltinTaskKind {
    #[must_use]
    pub fn parse(kind: &str) -> Option<Self> {
        match kind {
            TASK_GENERATION => Some(Self::Generation),
            TASK_TOOL => Some(Self::Tool),
            TASK_COMPACTION => Some(Self::Compaction),
            _ => None,
        }
    }

    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Generation => TASK_GENERATION,
            Self::Tool => TASK_TOOL,
            Self::Compaction => TASK_COMPACTION,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SubmissionKind {
    Input,
    Write,
    Continue,
}

impl SubmissionKind {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Input => "input",
            Self::Write => "write",
            Self::Continue => "continue",
        }
    }

    #[must_use]
    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "input" => Some(Self::Input),
            "write" => Some(Self::Write),
            "continue" => Some(Self::Continue),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum UnansweredReason {
    Aborted,
    Reset,
    Stale,
    RunFailed,
    RestartLimit,
    Faulted,
    Orphaned,
    Interrupted,
    ModelError,
    NoModel,
    NothingToAnswer,
    TurnLimit,
}

impl UnansweredReason {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Aborted => "aborted",
            Self::Reset => "reset",
            Self::Stale => "stale",
            Self::RunFailed => "run_failed",
            Self::RestartLimit => "restart_limit",
            Self::Faulted => "faulted",
            Self::Orphaned => "orphaned",
            Self::Interrupted => "interrupted",
            Self::ModelError => "model_error",
            Self::NoModel => "no_model",
            Self::NothingToAnswer => "nothing_to_answer",
            Self::TurnLimit => "turn_limit",
        }
    }

    #[must_use]
    pub const fn from_run_failure(reason: RunFailureReason) -> Self {
        match reason {
            RunFailureReason::ModelError => Self::ModelError,
            RunFailureReason::NoModel => Self::NoModel,
            RunFailureReason::Aborted => Self::Aborted,
            RunFailureReason::Reset => Self::Reset,
            RunFailureReason::Faulted => Self::Faulted,
            RunFailureReason::Orphaned => Self::Orphaned,
            RunFailureReason::Interrupted => Self::Interrupted,
            RunFailureReason::RestartLimit => Self::RestartLimit,
            RunFailureReason::NothingToAnswer => Self::NothingToAnswer,
            RunFailureReason::TurnLimit => Self::TurnLimit,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WriteKind {
    DisplayOnly,
    Context,
    Reset,
}

impl WriteKind {
    #[must_use]
    pub const fn classify(draft: &EntryDraft) -> Self {
        match draft.head {
            Some(EntryHead::SelfEntry) => Self::Reset,
            Some(EntryHead::Entry(_)) => Self::Context,
            None => {
                if draft.model.is_none() && draft.edits.is_empty() {
                    Self::DisplayOnly
                } else {
                    Self::Context
                }
            }
        }
    }
}
