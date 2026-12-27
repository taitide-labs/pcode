use pcode_contracts_core::SelectionFilter;
use pcode_extension::{
    ExtensionBundle, ExtensionError, PromptSectionHandler, ToolCaller, ToolDescriptor,
    WrappedToolChain,
};
use pcode_harness_domain::{AgentCeiling, RESERVED_SYS_PREFIX};
use pcode_harness_features::{CompiledJsonSchema, Reporter, ResolvedAgent, ResolvedTool};
use pcode_harness_public::AgentState;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use super::{RegisteredBundle, RegisteredTool, RegistryState};

pub(super) fn validate_and_compile_bundle(
    name: &str,
    bundle: &dyn ExtensionBundle,
) -> Result<Vec<RegisteredTool>, ExtensionError> {
    if name.is_empty() || name.starts_with(RESERVED_SYS_PREFIX) {
        return Err(ExtensionError::invalid_input(format!(
            "extension bundle name `{name}` must be non-empty and must not use reserved `{RESERVED_SYS_PREFIX}` prefix"
        )));
    }

    let mut seen_tools = BTreeSet::new();
    let mut compiled_tools = Vec::new();
    for tool in bundle.tools() {
        let descriptor = tool.descriptor();
        let tool_name = descriptor.name.clone();
        if tool_name.is_empty() || tool_name.starts_with(RESERVED_SYS_PREFIX) {
            return Err(ExtensionError::invalid_input(format!(
                "tool name `{tool_name}` in extension `{name}` must not be empty or use reserved `{RESERVED_SYS_PREFIX}` prefix"
            )));
        }
        if !seen_tools.insert(tool_name.clone()) {
            return Err(ExtensionError::invalid_input(format!(
                "duplicate tool name `{tool_name}` in extension `{name}`"
            )));
        }
        let parameters_validator = CompiledJsonSchema::compile(&descriptor.parameters_schema)
            .map_err(|err| {
                ExtensionError::invalid_input(format!(
                    "tool `{tool_name}` in extension `{name}` has invalid parameters_schema: {err}"
                ))
            })?;
        let structured_output_validator = descriptor
            .structured_output_schema
            .as_ref()
            .map(|schema| {
                CompiledJsonSchema::compile(schema).map_err(|err| {
                    ExtensionError::invalid_input(format!(
                        "tool `{tool_name}` in extension `{name}` has invalid structured_output_schema: {err}"
                    ))
                })
            })
            .transpose()?;
        compiled_tools.push(RegisteredTool {
            handler: tool,
            descriptor,
            parameters_validator,
            structured_output_validator,
        });
    }

    let mut seen_sections = BTreeSet::new();
    for section in bundle.sections() {
        let key = section.key().to_owned();
        if key.is_empty() || !seen_sections.insert(key.clone()) {
            return Err(ExtensionError::invalid_input(format!(
                "invalid or duplicate prompt section key `{key}` in extension `{name}`"
            )));
        }
    }

    let mut seen_tasks = BTreeSet::new();
    for ext_task in bundle.tasks() {
        let kind = ext_task.kind();
        if kind.is_empty() || kind.starts_with(RESERVED_SYS_PREFIX) {
            return Err(ExtensionError::invalid_input(format!(
                "task kind `{kind}` in extension `{name}` must not be empty or use reserved `{RESERVED_SYS_PREFIX}` prefix"
            )));
        }
        if !seen_tasks.insert(kind.to_owned()) {
            return Err(ExtensionError::invalid_input(format!(
                "duplicate task kind `{kind}` in extension `{name}`"
            )));
        }
    }

    Ok(compiled_tools)
}

pub(super) fn select_extensions(
    filter: Option<&SelectionFilter>,
    state: &RegistryState,
) -> Vec<RegisteredBundle> {
    let mut names: Vec<String> = match filter {
        None => state.bundle_order.clone(),
        Some(SelectionFilter::Exact(list)) => list.clone(),
        Some(SelectionFilter::Patch { add, remove }) => {
            let removed: BTreeSet<&str> = remove.iter().map(String::as_str).collect();
            let mut combined = state.bundle_order.clone();
            for item in add {
                if !combined.contains(item) {
                    combined.push(item.clone());
                }
            }
            combined
                .into_iter()
                .filter(|name| !removed.contains(name.as_str()))
                .collect()
        }
    };
    for name in &state.bundle_order {
        if let Some(entry) = state.bundles.get(name)
            && entry.bundle.metadata().mandatory
            && !names.contains(name)
        {
            names.push(name.clone());
        }
    }
    let mut seen = BTreeSet::new();
    names
        .into_iter()
        .filter(|name| seen.insert(name.clone()))
        .filter_map(|name| state.bundles.get(&name).cloned())
        .collect()
}

pub(super) fn apply_tool_wrappers(
    reporter: &Reporter,
    raw_tools: BTreeMap<String, RegisteredTool>,
    selected: &[RegisteredBundle],
) -> BTreeMap<String, Arc<ResolvedTool>> {
    let mut wrapped_tools = BTreeMap::new();
    for (name, reg_tool) in raw_tools {
        let mut chain = WrappedToolChain::new(reg_tool.handler);
        let mut current_desc = reg_tool.descriptor;
        let mut params_validator = reg_tool.parameters_validator;
        let mut output_validator = reg_tool.structured_output_validator;

        for entry in selected {
            let Some(wrapper) = entry.bundle.wrap_tool(&current_desc) else {
                continue;
            };
            let next_desc = wrapper.descriptor(&current_desc);
            if next_desc.name != name {
                let ext_name = entry.bundle.metadata().name;
                reporter.emit_extension_error(
                    None,
                    None,
                    Some(ext_name.clone()),
                    format!(
                        "extension `{ext_name}` wrap_tool tampered tool name from `{name}` to `{}`; skipping wrapper",
                        next_desc.name
                    ),
                );
                continue;
            }
            let Some((next_params, next_output)) = recompile_changed_schemas(
                reporter,
                &entry.bundle.metadata().name,
                &name,
                &current_desc,
                &next_desc,
                &params_validator,
                output_validator.as_ref(),
            ) else {
                continue;
            };
            params_validator = next_params;
            output_validator = next_output;
            current_desc = next_desc;
            chain.wrap(wrapper);
        }

        wrapped_tools.insert(
            name,
            Arc::new(ResolvedTool::with_precompiled(
                chain,
                current_desc,
                params_validator,
                output_validator,
            )),
        );
    }
    wrapped_tools
}

fn recompile_changed_schemas(
    reporter: &Reporter,
    ext_name: &str,
    tool_name: &str,
    current_desc: &ToolDescriptor,
    next_desc: &ToolDescriptor,
    current_params: &CompiledJsonSchema,
    current_output: Option<&CompiledJsonSchema>,
) -> Option<(CompiledJsonSchema, Option<CompiledJsonSchema>)> {
    let next_params = if next_desc.parameters_schema == current_desc.parameters_schema {
        current_params.clone()
    } else {
        match CompiledJsonSchema::compile(&next_desc.parameters_schema) {
            Ok(compiled) => compiled,
            Err(err) => {
                reporter.emit_extension_error(
                    None,
                    None,
                    Some(ext_name.to_owned()),
                    format!(
                        "extension `{ext_name}` wrap_tool produced invalid parameters_schema for `{tool_name}`: {err}; skipping wrapper"
                    ),
                );
                return None;
            }
        }
    };

    let next_output = if next_desc.structured_output_schema == current_desc.structured_output_schema
    {
        current_output.cloned()
    } else {
        match next_desc
            .structured_output_schema
            .as_ref()
            .map(CompiledJsonSchema::compile)
            .transpose()
        {
            Ok(compiled) => compiled,
            Err(err) => {
                reporter.emit_extension_error(
                    None,
                    None,
                    Some(ext_name.to_owned()),
                    format!(
                        "extension `{ext_name}` wrap_tool produced invalid structured_output_schema for `{tool_name}`: {err}; skipping wrapper"
                    ),
                );
                return None;
            }
        }
    };

    Some((next_params, next_output))
}

pub(super) fn apply_section_wrappers(
    reporter: &Reporter,
    section_order: Vec<String>,
    mut section_map: BTreeMap<String, Arc<dyn PromptSectionHandler>>,
    selected: &[RegisteredBundle],
) -> Vec<Arc<dyn PromptSectionHandler>> {
    let mut out = Vec::new();
    for key in section_order {
        if let Some(mut sec) = section_map.remove(&key) {
            for entry in selected {
                let candidate = entry.bundle.wrap_section(Arc::clone(&sec));
                if candidate.key() != key {
                    let ext_name = entry.bundle.metadata().name;
                    reporter.emit_extension_error(
                        None,
                        None,
                        Some(ext_name.clone()),
                        format!(
                            "extension `{ext_name}` wrap_section tampered section key from `{key}` to `{}`; skipping wrapper",
                            candidate.key()
                        ),
                    );
                    continue;
                }
                sec = candidate;
            }
            out.push(sec);
        }
    }
    out
}

fn passes_filter(filter: Option<&SelectionFilter>, name: &str) -> bool {
    match filter {
        None => true,
        Some(SelectionFilter::Exact(allow)) => allow.iter().any(|n| n == name),
        Some(SelectionFilter::Patch { remove, .. }) => !remove.iter().any(|n| n == name),
    }
}

fn explicit_filter_names(filter: Option<&SelectionFilter>) -> Vec<String> {
    match filter {
        None => Vec::new(),
        Some(SelectionFilter::Exact(allow)) => allow.clone(),
        Some(SelectionFilter::Patch { add, remove }) => add
            .iter()
            .filter(|name| !remove.iter().any(|r| r == *name))
            .cloned()
            .collect(),
    }
}

pub(super) fn classify_agent_tools(
    agent: &AgentState,
    ceiling: Option<&AgentCeiling>,
    tool_order: &[String],
    wrapped_tools: &BTreeMap<String, Arc<ResolvedTool>>,
    resolved: &mut ResolvedAgent,
) {
    let unlocked_set: BTreeSet<&str> = agent.added_tools.iter().map(String::as_str).collect();

    for name in tool_order {
        let Some(tool) = wrapped_tools.get(name) else {
            continue;
        };
        if !passes_filter(agent.tools.as_ref(), name) {
            continue;
        }
        let desc = tool.descriptor();
        if desc.callers.contains(&ToolCaller::Tools) {
            resolved.callable.insert(name.clone(), Arc::clone(tool));
        }
        if desc.callers.contains(&ToolCaller::Model)
            && passes_filter(agent.model_tools.as_ref(), name)
            && !desc.deferred
        {
            resolved.tools.insert(name.clone(), Arc::clone(tool));
        }
    }

    let mut static_explicit = Vec::new();
    if let Some(SelectionFilter::Exact(allow)) = agent.tools.as_ref() {
        static_explicit.extend(allow.iter().cloned());
    }
    static_explicit.extend(explicit_filter_names(agent.model_tools.as_ref()));

    for name in static_explicit {
        if unlocked_set.contains(name.as_str()) || resolved.tools.get(&name).is_some() {
            continue;
        }
        let Some(tool) = wrapped_tools.get(&name) else {
            continue;
        };
        if !passes_filter(agent.tools.as_ref(), &name)
            || !passes_filter(agent.model_tools.as_ref(), &name)
        {
            continue;
        }
        if tool.descriptor().deferred
            && ceiling.is_some_and(|parent| !parent.unlocks_deferred(&name))
        {
            continue;
        }
        if tool.descriptor().callers.contains(&ToolCaller::Model) {
            resolved.tools.insert(name, Arc::clone(tool));
        }
    }

    for name in &agent.added_tools {
        if resolved.tools.get(name).is_some() {
            continue;
        }
        let Some(tool) = wrapped_tools.get(name) else {
            continue;
        };
        if !passes_filter(agent.tools.as_ref(), name)
            || !passes_filter(agent.model_tools.as_ref(), name)
        {
            continue;
        }
        if tool.descriptor().deferred
            && ceiling.is_some_and(|parent| !parent.unlocks_deferred(name))
        {
            continue;
        }
        if tool.descriptor().callers.contains(&ToolCaller::Model) {
            resolved.tools.insert(name.clone(), Arc::clone(tool));
        }
    }

    for name in tool_order {
        if resolved.tools.get(name).is_some() {
            continue;
        }
        let Some(tool) = wrapped_tools.get(name) else {
            continue;
        };
        if !passes_filter(agent.tools.as_ref(), name) {
            continue;
        }
        let desc = tool.descriptor();
        if desc.callers.contains(&ToolCaller::Model) && desc.deferred {
            resolved.deferred.insert(desc.clone());
        }
    }
}
