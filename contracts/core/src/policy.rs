use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[expect(
    clippy::exhaustive_enums,
    reason = "closed two-way abort boundary scope"
)]
pub enum AbortScope {
    #[default]
    ForegroundOnly,
    IncludeBackground,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[expect(
    clippy::exhaustive_enums,
    reason = "closed two-way tool round execution mode"
)]
pub enum ToolExecutionMode {
    #[default]
    Parallel,
    Sequential,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub enum WhenBusy {
    #[default]
    Steer,
    FollowUp,
    Reject,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub enum WhenIdle {
    #[default]
    Start,
    Reject,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[expect(
    clippy::exhaustive_enums,
    reason = "closed two-way queued input abort disposition"
)]
pub enum OnAbortPolicy {
    #[default]
    Withdraw,
    Keep,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
#[expect(
    clippy::exhaustive_enums,
    reason = "closed exact-or-patch selection filter matching wire array-or-object union"
)]
pub enum SelectionFilter {
    Exact(Vec<String>),
    Patch {
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        add: Vec<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        remove: Vec<String>,
    },
}

impl SelectionFilter {
    #[must_use]
    pub const fn exact(names: Vec<String>) -> Self {
        Self::Exact(names)
    }

    #[must_use]
    pub const fn patch(add: Vec<String>, remove: Vec<String>) -> Self {
        Self::Patch { add, remove }
    }
}
