use pcode_contracts_core::SelectionFilter;
use pcode_delta::JsonObject;
use pcode_model::{CacheRetention, ModelRef, ThinkingBudgets};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::collections::BTreeMap;
use std::num::NonZeroU32;

/// Finite sampling temperature value preserving [`Eq`] for persisted agent configuration.
#[derive(Debug, Clone, Copy, Serialize)]
#[serde(transparent)]
pub struct SamplingTemperature(f64);

impl SamplingTemperature {
    /// Constructs a validated finite temperature, normalizing `-0.0` to `0.0`.
    #[must_use]
    pub fn try_new(value: f64) -> Option<Self> {
        if !value.is_finite() {
            return None;
        }
        let normalized = if value == 0.0 { 0.0 } else { value };
        Some(Self(normalized))
    }

    /// Returns the inner finite `f64` temperature value.
    #[must_use]
    pub const fn get(self) -> f64 {
        self.0
    }
}

impl PartialEq for SamplingTemperature {
    fn eq(&self, other: &Self) -> bool {
        self.0.to_bits() == other.0.to_bits()
    }
}

impl Eq for SamplingTemperature {}

impl<'de> Deserialize<'de> for SamplingTemperature {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = f64::deserialize(deserializer)?;
        Self::try_new(raw).ok_or_else(|| serde::de::Error::custom("temperature must be finite"))
    }
}

/// Per-model override fields for conversation compaction thresholds.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompactionOverride {
    /// Override whether automatic compaction is enabled for this model.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
    /// Override token headroom reserved for model output and prompt growth.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reserve_tokens: Option<usize>,
    /// Override minimum recent token count retained verbatim during compaction.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub keep_recent_tokens: Option<usize>,
    /// Override non-blocking background compaction token trigger.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub background_tokens: Option<usize>,
    /// Override explicit blocking compaction token trigger.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub threshold_tokens: Option<usize>,
}

/// Effective compaction policy after applying global, conversation, and model overrides.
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

/// Compaction policy settings persisted on `sys.agent` or host configuration.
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
    /// Projects the base policy without per-model overrides.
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

/// Persisted per-conversation agent configuration stored in `sys.agent`.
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
    pub thinking_budgets: Option<ThinkingBudgets>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_tokens: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub temperature: Option<SamplingTemperature>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_retention: Option<CacheRetention>,
    #[serde(default, skip_serializing_if = "JsonObject::is_empty")]
    pub sampling_params: JsonObject,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_tools: Option<SelectionFilter>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub added_tools: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compaction: Option<CompactionSettings>,
}

/// Three-state merge patch for an optional struct field.
///
/// Inside a patch struct such as [`AgentPatch`], [`Self::Unchanged`] fields must be omitted via
/// `#[serde(default, skip_serializing_if = "FieldPatch::is_unchanged")]`. Serializing
/// [`Self::Unchanged`] standalone returns a serialization error so it can never silently decode
/// back as [`Self::Clear`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[expect(
    clippy::exhaustive_enums,
    reason = "closed three-state patch algebra: unchanged, set, or clear"
)]
pub enum FieldPatch<T> {
    /// Leave the target field untouched.
    #[default]
    Unchanged,
    /// Replace the target field with the supplied value.
    Set(T),
    /// Clear the target field to `None`.
    Clear,
}

impl<T> FieldPatch<T> {
    /// Returns `true` when this patch leaves the target field unchanged.
    #[must_use]
    pub const fn is_unchanged(&self) -> bool {
        matches!(self, Self::Unchanged)
    }

    /// Applies this patch to an optional target field by cloning the replacement value if set.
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
            Self::Unchanged => Err(serde::ser::Error::custom(
                "FieldPatch::Unchanged cannot be serialized standalone; omit the field instead",
            )),
            Self::Clear => serializer.serialize_none(),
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

/// Typed field-level merge patch for configuring [`AgentState`] on owned conversations.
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
    pub thinking_budgets: FieldPatch<ThinkingBudgets>,
    #[serde(default, skip_serializing_if = "FieldPatch::is_unchanged")]
    pub max_tokens: FieldPatch<usize>,
    #[serde(default, skip_serializing_if = "FieldPatch::is_unchanged")]
    pub temperature: FieldPatch<SamplingTemperature>,
    #[serde(default, skip_serializing_if = "FieldPatch::is_unchanged")]
    pub cache_retention: FieldPatch<CacheRetention>,
    #[serde(default, skip_serializing_if = "FieldPatch::is_unchanged")]
    pub sampling_params: FieldPatch<JsonObject>,
    #[serde(default, skip_serializing_if = "FieldPatch::is_unchanged")]
    pub model_tools: FieldPatch<SelectionFilter>,
    #[serde(default, skip_serializing_if = "FieldPatch::is_unchanged")]
    pub compaction: FieldPatch<CompactionSettings>,
}

impl AgentPatch {
    /// Applies all non-[`FieldPatch::Unchanged`] fields onto `state`.
    pub fn apply_to(&self, state: &mut AgentState) {
        self.model.apply_clone(&mut state.model);
        self.extensions.apply_clone(&mut state.extensions);
        self.tools.apply_clone(&mut state.tools);
        self.instructions.apply_clone(&mut state.instructions);
        self.max_turns.apply_clone(&mut state.max_turns);
        self.cwd.apply_clone(&mut state.cwd);
        self.thinking_level.apply_clone(&mut state.thinking_level);
        self.thinking_budgets
            .apply_clone(&mut state.thinking_budgets);
        self.max_tokens.apply_clone(&mut state.max_tokens);
        self.temperature.apply_clone(&mut state.temperature);
        self.cache_retention.apply_clone(&mut state.cache_retention);
        match &self.sampling_params {
            FieldPatch::Unchanged => {}
            FieldPatch::Set(value) => state.sampling_params.clone_from(value),
            FieldPatch::Clear => state.sampling_params.clear(),
        }
        self.model_tools.apply_clone(&mut state.model_tools);
        self.compaction.apply_clone(&mut state.compaction);
    }
}
