use pcode_contracts_core::{
    ConversationId, EntryDraft, EntryId, EntryRecord, JoinPolicy, OnAbortPolicy, SelectionFilter,
    SignalKey, SubmissionId, SubmissionNotify, SubmissionStatus, TaskBlockedReason, TaskId,
    ToolExecutionMode, WhenBusy, WhenIdle,
};
use pcode_delta::{JsonObject, JsonValue};
use pcode_durable_core::ConversationRecord;
use pcode_model::{ModelRef, ModelUsage, UserContentBlock};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::collections::BTreeMap;
use std::num::NonZeroU32;
use thiserror::Error;

#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum PublicContractError {
    #[error("invalid conversation window: min ({min}) must be >= 1 and max ({max}) must be >= min")]
    InvalidConversationWindow { min: usize, max: usize },
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub enum QueueMode {
    #[default]
    OneAtATime,
    All,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub enum AfterFailedRunPolicy {
    #[default]
    Keep,
    Continue,
    Withdraw,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum RunFailureReason {
    ModelError,
    NoModel,
    Aborted,
    Reset,
    Faulted,
    Orphaned,
    Interrupted,
    RestartLimit,
    NothingToAnswer,
    TurnLimit,
}

impl RunFailureReason {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ModelError => "model_error",
            Self::NoModel => "no_model",
            Self::Aborted => "aborted",
            Self::Reset => "reset",
            Self::Faulted => "faulted",
            Self::Orphaned => "orphaned",
            Self::Interrupted => "interrupted",
            Self::RestartLimit => "restart_limit",
            Self::NothingToAnswer => "nothing_to_answer",
            Self::TurnLimit => "turn_limit",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RetrySettings {
    pub max_retries: u32,
    pub base_delay_ms: u64,
    pub max_delay_ms: u64,
}

impl Default for RetrySettings {
    fn default() -> Self {
        Self {
            max_retries: 2,
            base_delay_ms: 1_000,
            max_delay_ms: 30_000,
        }
    }
}

impl RetrySettings {
    #[must_use]
    pub fn delay_ms(&self, attempt: u32) -> u64 {
        let shift = attempt.min(16);
        let factor = 1u64.checked_shl(shift).unwrap_or(u64::MAX);
        self.base_delay_ms
            .saturating_mul(factor)
            .min(self.max_delay_ms)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompactionOverride {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reserve_tokens: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub keep_recent_tokens: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub background_tokens: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub threshold_tokens: Option<usize>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResolvedCompactionPolicy {
    pub enabled: bool,
    pub reserve_tokens: usize,
    pub keep_recent_tokens: usize,
    pub background_tokens: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub threshold_tokens: Option<usize>,
}

const fn default_compaction_enabled() -> bool {
    true
}

const fn default_reserve_tokens() -> usize {
    16_384
}

const fn default_keep_recent_tokens() -> usize {
    20_000
}

const fn default_background_tokens() -> usize {
    0
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompactionSettings {
    #[serde(default = "default_compaction_enabled")]
    pub enabled: bool,
    #[serde(default = "default_reserve_tokens")]
    pub reserve_tokens: usize,
    #[serde(default = "default_keep_recent_tokens")]
    pub keep_recent_tokens: usize,
    #[serde(default = "default_background_tokens")]
    pub background_tokens: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub threshold_tokens: Option<usize>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub model_overrides: BTreeMap<String, CompactionOverride>,
}

impl Default for CompactionSettings {
    fn default() -> Self {
        Self {
            enabled: default_compaction_enabled(),
            reserve_tokens: default_reserve_tokens(),
            keep_recent_tokens: default_keep_recent_tokens(),
            background_tokens: default_background_tokens(),
            threshold_tokens: None,
            model_overrides: BTreeMap::new(),
        }
    }
}

impl CompactionSettings {
    #[must_use]
    pub const fn as_policy(&self) -> ResolvedCompactionPolicy {
        ResolvedCompactionPolicy {
            enabled: self.enabled,
            reserve_tokens: self.reserve_tokens,
            keep_recent_tokens: self.keep_recent_tokens,
            background_tokens: self.background_tokens,
            threshold_tokens: self.threshold_tokens,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum SubmitDraft {
    Input {
        content: Vec<UserContentBlock>,
        request_id: Option<String>,
        when_busy: WhenBusy,
        when_idle: WhenIdle,
        on_abort: OnAbortPolicy,
        entry_kind: Option<String>,
        entry_data: Option<JsonValue>,
        notify: Option<SubmissionNotify>,
    },
    Write {
        draft: EntryDraft,
        request_id: Option<String>,
        notify: Option<SubmissionNotify>,
    },
    Continue {
        request_id: Option<String>,
        notify: Option<SubmissionNotify>,
    },
}

impl SubmitDraft {
    #[must_use]
    pub fn input_text(content: impl Into<String>) -> Self {
        Self::Input {
            content: vec![UserContentBlock::text(content)],
            request_id: None,
            when_busy: WhenBusy::default(),
            when_idle: WhenIdle::default(),
            on_abort: OnAbortPolicy::default(),
            entry_kind: None,
            entry_data: None,
            notify: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubmitOutcome {
    pub submission_id: SubmissionId,
    pub status: SubmissionStatus,
    pub deduplicated: bool,
    pub entry_id: Option<EntryId>,
    pub run_task_id: Option<TaskId>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "camelCase")]
#[non_exhaustive]
pub enum InboxItem {
    Steer {
        id: SubmissionId,
        content: Vec<UserContentBlock>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        entry_kind: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        entry_data: Option<JsonValue>,
        #[serde(default)]
        on_abort: OnAbortPolicy,
    },
    FollowUp {
        id: SubmissionId,
        content: Vec<UserContentBlock>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        entry_kind: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        entry_data: Option<JsonValue>,
        #[serde(default)]
        on_abort: OnAbortPolicy,
    },
    Write {
        id: SubmissionId,
        entry: JsonObject,
    },
}

impl InboxItem {
    #[must_use]
    pub const fn submission_id(&self) -> SubmissionId {
        match self {
            Self::Steer { id, .. } | Self::FollowUp { id, .. } | Self::Write { id, .. } => *id,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WithdrawnInput {
    pub conversation_id: ConversationId,
    pub item: InboxItem,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConversationAbortResult {
    pub withdrawn: Vec<WithdrawnInput>,
    pub aborted_tasks: Vec<TaskId>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentState {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<ModelRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub extensions: Option<SelectionFilter>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tools: Option<SelectionFilter>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instructions: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_turns: Option<NonZeroU32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thinking_level: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_tools: Option<SelectionFilter>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub added_tools: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compaction: Option<CompactionSettings>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum FieldPatch<T> {
    #[default]
    Unchanged,
    Set(T),
    Clear,
}

impl<T> FieldPatch<T> {
    #[must_use]
    pub const fn is_unchanged(&self) -> bool {
        matches!(self, Self::Unchanged)
    }

    pub fn apply_clone(&self, target: &mut Option<T>)
    where
        T: Clone,
    {
        match self {
            Self::Unchanged => {}
            Self::Set(value) => *target = Some(value.clone()),
            Self::Clear => *target = None,
        }
    }
}

impl<T: Serialize> Serialize for FieldPatch<T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Unchanged | Self::Clear => serializer.serialize_none(),
            Self::Set(value) => serializer.serialize_some(value),
        }
    }
}

impl<'de, T: Deserialize<'de>> Deserialize<'de> for FieldPatch<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        match Option::<T>::deserialize(deserializer)? {
            Some(value) => Ok(Self::Set(value)),
            None => Ok(Self::Clear),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentPatch {
    #[serde(default, skip_serializing_if = "FieldPatch::is_unchanged")]
    pub model: FieldPatch<ModelRef>,
    #[serde(default, skip_serializing_if = "FieldPatch::is_unchanged")]
    pub extensions: FieldPatch<SelectionFilter>,
    #[serde(default, skip_serializing_if = "FieldPatch::is_unchanged")]
    pub tools: FieldPatch<SelectionFilter>,
    #[serde(default, skip_serializing_if = "FieldPatch::is_unchanged")]
    pub instructions: FieldPatch<String>,
    #[serde(default, skip_serializing_if = "FieldPatch::is_unchanged")]
    pub max_turns: FieldPatch<NonZeroU32>,
    #[serde(default, skip_serializing_if = "FieldPatch::is_unchanged")]
    pub cwd: FieldPatch<String>,
    #[serde(default, skip_serializing_if = "FieldPatch::is_unchanged")]
    pub thinking_level: FieldPatch<String>,
    #[serde(default, skip_serializing_if = "FieldPatch::is_unchanged")]
    pub model_tools: FieldPatch<SelectionFilter>,
    #[serde(default, skip_serializing_if = "FieldPatch::is_unchanged")]
    pub compaction: FieldPatch<CompactionSettings>,
}

impl AgentPatch {
    pub fn apply_to(&self, state: &mut AgentState) {
        self.model.apply_clone(&mut state.model);
        self.extensions.apply_clone(&mut state.extensions);
        self.tools.apply_clone(&mut state.tools);
        self.instructions.apply_clone(&mut state.instructions);
        self.max_turns.apply_clone(&mut state.max_turns);
        self.cwd.apply_clone(&mut state.cwd);
        self.thinking_level.apply_clone(&mut state.thinking_level);
        self.model_tools.apply_clone(&mut state.model_tools);
        self.compaction.apply_clone(&mut state.compaction);
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HarnessSettings {
    pub steering_mode: QueueMode,
    pub follow_up_mode: QueueMode,
    pub tool_execution_mode: ToolExecutionMode,
    pub after_failed_run: AfterFailedRunPolicy,
    pub default_model: ModelRef,
    pub default_max_turns: NonZeroU32,
    pub retry: RetrySettings,
    pub compaction: CompactionSettings,
    pub stream_persist_within_ms: u64,
    pub restart_limit: Option<u32>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub model_compaction_overrides: BTreeMap<String, CompactionOverride>,
    #[serde(default)]
    pub read_only: bool,
    #[serde(default = "default_retention_ms")]
    pub document_retention_ms: u64,
}

const fn default_retention_ms() -> u64 {
    600_000
}

fn apply_compaction_override(
    policy: &mut ResolvedCompactionPolicy,
    override_cfg: CompactionOverride,
) {
    if let Some(enabled) = override_cfg.enabled {
        policy.enabled = enabled;
    }
    if let Some(reserve_tokens) = override_cfg.reserve_tokens {
        policy.reserve_tokens = reserve_tokens;
    }
    if let Some(keep_recent_tokens) = override_cfg.keep_recent_tokens {
        policy.keep_recent_tokens = keep_recent_tokens;
    }
    if let Some(background_tokens) = override_cfg.background_tokens {
        policy.background_tokens = background_tokens;
    }
    if let Some(threshold_tokens) = override_cfg.threshold_tokens {
        policy.threshold_tokens = Some(threshold_tokens);
    }
}

impl HarnessSettings {
    #[must_use]
    pub fn resolve_compaction(
        &self,
        agent: &AgentState,
        model: &ModelRef,
    ) -> ResolvedCompactionPolicy {
        let model_key = model.qualified_name();
        let mut policy = self.compaction.as_policy();
        let conv_disabled = agent.compaction.as_ref().is_some_and(|conv| !conv.enabled);
        if let Some(ref conv) = agent.compaction {
            let conv_policy = conv.as_policy();
            policy.enabled = conv_policy.enabled;
            policy.reserve_tokens = conv_policy.reserve_tokens;
            policy.keep_recent_tokens = conv_policy.keep_recent_tokens;
            policy.background_tokens = conv_policy.background_tokens;
            if conv_policy.threshold_tokens.is_some() {
                policy.threshold_tokens = conv_policy.threshold_tokens;
            }
        }
        if let Some(global_override) = self
            .compaction
            .model_overrides
            .get(&model_key)
            .or_else(|| self.model_compaction_overrides.get(&model_key))
        {
            apply_compaction_override(&mut policy, *global_override);
            if conv_disabled {
                policy.enabled = false;
            }
        }
        if let Some(conv_model_override) = agent
            .compaction
            .as_ref()
            .and_then(|conv| conv.model_overrides.get(&model_key))
        {
            apply_compaction_override(&mut policy, *conv_model_override);
        }
        policy
    }
}

impl Default for HarnessSettings {
    fn default() -> Self {
        Self {
            steering_mode: QueueMode::OneAtATime,
            follow_up_mode: QueueMode::OneAtATime,
            tool_execution_mode: ToolExecutionMode::Parallel,
            after_failed_run: AfterFailedRunPolicy::Keep,
            default_model: ModelRef::new("default", "model"),
            default_max_turns: NonZeroU32::MIN.saturating_add(15),
            retry: RetrySettings::default(),
            compaction: CompactionSettings::default(),
            stream_persist_within_ms: 500,
            restart_limit: Some(5),
            model_compaction_overrides: BTreeMap::new(),
            read_only: false,
            document_retention_ms: default_retention_ms(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub enum CompactionReason {
    Manual,
    Threshold,
    Overflow,
}

impl CompactionReason {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Manual => "manual",
            Self::Threshold => "threshold",
            Self::Overflow => "overflow",
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompactionResult {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entry_id: Option<EntryId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub submission_id: Option<SubmissionId>,
    #[serde(default)]
    pub skipped: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct ConversationWindow {
    from: Option<EntryId>,
    min: usize,
    max: usize,
}

impl ConversationWindow {
    pub fn try_new(
        from: Option<EntryId>,
        min: usize,
        max: usize,
    ) -> Result<Self, PublicContractError> {
        if min == 0 || max < min {
            return Err(PublicContractError::InvalidConversationWindow { min, max });
        }
        Ok(Self { from, min, max })
    }

    #[must_use]
    pub const fn from(&self) -> Option<EntryId> {
        self.from
    }

    #[must_use]
    pub const fn min(&self) -> usize {
        self.min
    }

    #[must_use]
    pub const fn max(&self) -> usize {
        self.max
    }
}

impl Default for ConversationWindow {
    fn default() -> Self {
        Self {
            from: None,
            min: 50,
            max: 100,
        }
    }
}

impl<'de> Deserialize<'de> for ConversationWindow {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct RawWindow {
            from: Option<EntryId>,
            min: usize,
            max: usize,
        }
        let raw = RawWindow::deserialize(deserializer)?;
        Self::try_new(raw.from, raw.min, raw.max).map_err(serde::de::Error::custom)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConversationView {
    pub conversation: ConversationRecord,
    pub entries: Vec<EntryRecord>,
    pub before: Option<EntryId>,
    pub docs: BTreeMap<String, JsonObject>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UsageState {
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub models: BTreeMap<String, ModelUsage>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub tools: BTreeMap<String, ModelUsage>,
}

impl UsageState {
    pub fn record_model(&mut self, model_key: &str, usage: ModelUsage) {
        if let Some(existing) = self.models.get_mut(model_key) {
            *existing += usage;
        } else {
            self.models.insert(model_key.to_owned(), usage);
        }
    }

    pub fn record_tool(&mut self, tool_name: &str, usage: ModelUsage) {
        if let Some(existing) = self.tools.get_mut(tool_name) {
            *existing += usage;
        } else {
            self.tools.insert(tool_name.to_owned(), usage);
        }
    }

    pub fn merge(&mut self, other: &Self) {
        for (model_key, usage) in &other.models {
            self.record_model(model_key, *usage);
        }
        for (tool_name, usage) in &other.tools {
            self.record_tool(tool_name, *usage);
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "camelCase")]
#[non_exhaustive]
pub enum TaskGraphState {
    Pending {
        phase: String,
    },
    Running {
        phase: String,
    },
    Waiting {
        phase: String,
        on: Vec<TaskId>,
        policy: JoinPolicy,
    },
    Sleeping {
        phase: String,
        until: Option<u64>,
        signals: Vec<SignalKey>,
    },
    Completing {
        outcome_status: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskGraphNode {
    pub id: TaskId,
    pub kind: String,
    pub conversation_id: ConversationId,
    pub owner: Option<TaskId>,
    pub background: bool,
    pub abort_requested: bool,
    pub state: TaskGraphState,
    pub conversations: Vec<ConversationId>,
    pub blocked: Option<TaskBlockedReason>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskGraph {
    pub tasks: BTreeMap<String, TaskGraphNode>,
}
