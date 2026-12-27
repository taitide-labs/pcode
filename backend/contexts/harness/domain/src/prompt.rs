use pcode_durable_core::{ContextEdit, EntryId, EntryRecord};
use pcode_model::{ModelMessage, ModelToolDeclaration};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

use crate::context::DerivedContext;
use crate::docs::ENTRY_SYSTEM;

pub const INSTRUCTIONS_SECTION_KEY: &str = "instructions";

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PromptDiff {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub set_sections: Vec<(String, String)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub removed_sections: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub set_tools: Vec<ModelToolDeclaration>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub removed_tools: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub omit_entries: Vec<EntryId>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub is_baseline: bool,
}

impl PromptDiff {
    #[must_use]
    pub fn is_empty(&self) -> bool {
        !self.is_baseline
            && self.set_sections.is_empty()
            && self.removed_sections.is_empty()
            && self.set_tools.is_empty()
            && self.removed_tools.is_empty()
            && self.omit_entries.is_empty()
    }

    #[must_use]
    pub fn to_edits(&self) -> Vec<ContextEdit> {
        self.omit_entries
            .iter()
            .copied()
            .map(|target| ContextEdit::Omit { target })
            .collect()
    }

    #[must_use]
    pub fn to_section_patches(&self) -> Vec<(String, Option<String>)> {
        let mut patches: Vec<(String, Option<String>)> = self
            .removed_sections
            .iter()
            .cloned()
            .map(|key| (key, None))
            .collect();
        patches.extend(
            self.set_sections
                .iter()
                .cloned()
                .map(|(key, value)| (key, Some(value))),
        );
        patches
    }
}

#[must_use]
pub fn order_sections(sections: &[(String, String)]) -> Vec<(String, String)> {
    let mut ordered: Vec<(String, String)> = Vec::with_capacity(sections.len());
    let mut index_by_key: BTreeMap<String, usize> = BTreeMap::new();
    for (key, value) in sections {
        if let Some(&idx) = index_by_key.get(key) {
            if let Some(slot) = ordered.get_mut(idx) {
                slot.1.clone_from(value);
            }
        } else {
            index_by_key.insert(key.clone(), ordered.len());
            ordered.push((key.clone(), value.clone()));
        }
    }
    if let Some(idx) = ordered
        .iter()
        .position(|(key, _)| key == INSTRUCTIONS_SECTION_KEY)
        && idx.saturating_add(1) < ordered.len()
    {
        let instructions = ordered.remove(idx);
        ordered.push(instructions);
    }
    ordered
}

fn dedupe_tools(tools: &[ModelToolDeclaration]) -> Vec<ModelToolDeclaration> {
    let mut ordered: Vec<ModelToolDeclaration> = Vec::with_capacity(tools.len());
    let mut index_by_name: BTreeMap<String, usize> = BTreeMap::new();
    for tool in tools {
        if let Some(&idx) = index_by_name.get(&tool.name) {
            if let Some(slot) = ordered.get_mut(idx) {
                *slot = tool.clone();
            }
        } else {
            index_by_name.insert(tool.name.clone(), ordered.len());
            ordered.push(tool.clone());
        }
    }
    ordered
}

#[must_use]
pub fn replay_sections(messages: &[ModelMessage]) -> Vec<(String, String)> {
    let mut ordered: Vec<(String, String)> = Vec::new();
    for message in messages {
        let ModelMessage::System(system) = message else {
            continue;
        };
        for (key, value) in &system.sections {
            match value {
                None => {
                    ordered.retain(|(existing, _)| existing != key);
                }
                Some(text) => {
                    if let Some(slot) = ordered.iter_mut().find(|(existing, _)| existing == key) {
                        slot.1.clone_from(text);
                    } else {
                        ordered.push((key.clone(), text.clone()));
                    }
                }
            }
        }
    }
    ordered
}

#[must_use]
pub fn replay_active_tools(messages: &[ModelMessage]) -> Vec<ModelToolDeclaration> {
    let mut ordered: Vec<ModelToolDeclaration> = Vec::new();
    for message in messages {
        let ModelMessage::System(system) = message else {
            continue;
        };
        for removed in &system.tools_removed {
            ordered.retain(|tool| tool.name != *removed);
        }
        for added in &system.tools_added {
            if let Some(slot) = ordered.iter_mut().find(|tool| tool.name == added.name) {
                *slot = added.clone();
            } else {
                ordered.push(added.clone());
            }
        }
    }
    ordered
}

#[must_use]
pub fn compute_system_prompt_diff(
    prev_sections: &[(String, String)],
    next_sections: &[(String, String)],
    prev_tools: &[ModelToolDeclaration],
    next_tools: &[ModelToolDeclaration],
) -> PromptDiff {
    let prev_ordered = order_sections(prev_sections);
    let next_ordered = order_sections(next_sections);

    let prev_section_map: BTreeMap<&str, &str> = prev_ordered
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();
    let next_section_keys: BTreeMap<&str, &str> = next_ordered
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();

    let removed_sections: Vec<String> = prev_ordered
        .iter()
        .filter(|(k, _)| !next_section_keys.contains_key(k.as_str()))
        .map(|(k, _)| k.clone())
        .collect();
    let set_sections: Vec<(String, String)> = next_ordered
        .iter()
        .filter(|(k, v)| prev_section_map.get(k.as_str()).copied() != Some(v.as_str()))
        .cloned()
        .collect();

    let prev_deduped = dedupe_tools(prev_tools);
    let next_deduped = dedupe_tools(next_tools);

    let prev_tool_map: BTreeMap<&str, &ModelToolDeclaration> =
        prev_deduped.iter().map(|t| (t.name.as_str(), t)).collect();
    let next_tool_map: BTreeMap<&str, &ModelToolDeclaration> =
        next_deduped.iter().map(|t| (t.name.as_str(), t)).collect();

    let removed_tools: Vec<String> = prev_deduped
        .iter()
        .filter(|tool| next_tool_map.get(tool.name.as_str()).copied() != Some(tool))
        .map(|tool| tool.name.clone())
        .collect();
    let set_tools: Vec<ModelToolDeclaration> = next_deduped
        .into_iter()
        .filter(|tool| prev_tool_map.get(tool.name.as_str()).copied() != Some(tool))
        .collect();

    PromptDiff {
        set_sections,
        removed_sections,
        set_tools,
        removed_tools,
        omit_entries: Vec::new(),
        is_baseline: false,
    }
}

#[must_use]
pub fn plan_system_prompt_diff_from_baseline(
    baseline_omits: Option<&[EntryId]>,
    prev_sections: &[(String, String)],
    next_sections: &[(String, String)],
    prev_tools: &[ModelToolDeclaration],
    next_tools: &[ModelToolDeclaration],
) -> PromptDiff {
    if let Some(omit_entries) = baseline_omits {
        return PromptDiff {
            set_sections: order_sections(next_sections),
            removed_sections: Vec::new(),
            set_tools: dedupe_tools(next_tools),
            removed_tools: Vec::new(),
            omit_entries: omit_entries.to_vec(),
            is_baseline: true,
        };
    }
    compute_system_prompt_diff(prev_sections, next_sections, prev_tools, next_tools)
}

#[must_use]
pub fn plan_system_prompt_diff(
    context: &DerivedContext,
    active_entries: &[EntryRecord],
    prev_sections: &[(String, String)],
    next_sections: &[(String, String)],
    prev_tools: &[ModelToolDeclaration],
    next_tools: &[ModelToolDeclaration],
) -> PromptDiff {
    if let Some(head_id) = context.head {
        let has_post_head_system = active_entries
            .iter()
            .any(|entry| entry.kind == ENTRY_SYSTEM && entry.id > head_id);
        if !has_post_head_system {
            let range_start = active_entries
                .iter()
                .find(|entry| entry.id == head_id)
                .and_then(|head| head.head);
            let omit_entries: Vec<EntryId> = active_entries
                .iter()
                .filter(|entry| {
                    entry.kind == ENTRY_SYSTEM
                        && entry.id != head_id
                        && range_start.is_none_or(|start| entry.id >= start)
                })
                .map(|entry| entry.id)
                .collect();
            return plan_system_prompt_diff_from_baseline(
                Some(&omit_entries),
                prev_sections,
                next_sections,
                prev_tools,
                next_tools,
            );
        }
    }
    plan_system_prompt_diff_from_baseline(
        None,
        prev_sections,
        next_sections,
        prev_tools,
        next_tools,
    )
}
