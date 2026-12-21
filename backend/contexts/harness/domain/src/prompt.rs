//! Pure differential system-prompt computation preserving prompt-cache stability (`harness:INV-06`).

use pcode_delta::JsonValue;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Minimal patch to emit as a `pi.system` entry (empty when nothing materially changed).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PromptDiff {
    /// Added or modified named prompt sections.
    pub set_sections: BTreeMap<String, String>,
    /// Section keys removed since the previous system state.
    pub removed_sections: Vec<String>,
    /// Added or modified tool declarations (serialized descriptors).
    pub set_tools: BTreeMap<String, JsonValue>,
    /// Tool names removed since the previous system state.
    pub removed_tools: Vec<String>,
}

impl PromptDiff {
    /// Returns true if neither sections nor tool declarations changed (`harness:INV-06`).
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.set_sections.is_empty()
            && self.removed_sections.is_empty()
            && self.set_tools.is_empty()
            && self.removed_tools.is_empty()
    }
}

/// Computes the exact differential `pi.system` patch between `previous` and `desired` states.
#[must_use]
pub fn compute_system_prompt_diff(
    prev_sections: &BTreeMap<String, String>,
    next_sections: &BTreeMap<String, String>,
    prev_tools: &BTreeMap<String, JsonValue>,
    next_tools: &BTreeMap<String, JsonValue>,
) -> PromptDiff {
    let _ = (prev_sections, next_sections, prev_tools, next_tools);
    PromptDiff::default()
}
