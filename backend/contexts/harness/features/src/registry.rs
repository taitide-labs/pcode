//! Hot-reloadable [`ExtensionRegistry`] resolving tools, callers, deferred discovery,
//! namespaces, wrappers, sections, hooks, and custom tasks by name.

use pcode_delta::JsonValue;
use pcode_extension::{
    ExtensionBundle, ExtensionHooks, ExtensionNamespace, ExtensionTaskHandler, ExtensionTaskStep,
    PromptSectionHandler, ToolCaller, ToolHandler,
};
use pcode_harness_public::{AgentState, HarnessSettings};
use pcode_session::{
    BoxFuture, CommitOptions, NextTaskState, Session, SessionError, TaskHandler, TaskRecord,
    TaskRegistry, TaskRuntime, WakeReason,
};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, RwLock};

use crate::tasks::hook_ctx::ScopedTaskContext;

/// Resolved tools, callable tools, deferred catalog, namespaces, sections, and hooks for one turn.
#[derive(Clone, Default)]
pub struct ResolvedAgent {
    /// Extension registry generation when this snapshot was captured.
    pub generation: u64,
    /// Model-visible tools offered in the turn's `ModelRequest` (`callers` includes `Model`, non-deferred or activated).
    pub tools: BTreeMap<String, Arc<dyn ToolHandler>>,
    /// Tools callable by other tools via nested `execute_tool` (`callers` includes `Tools`).
    pub callable: BTreeMap<String, Arc<dyn ToolHandler>>,
    /// Deferred tool names declared by extensions but not yet activated in `tools`.
    pub deferred: BTreeSet<String>,
    /// Declared tool namespaces keyed by namespace name.
    pub namespaces: BTreeMap<String, ExtensionNamespace>,
    /// Ordered prompt sections from selected extensions (later extensions replace same key in place).
    pub sections: Vec<Arc<dyn PromptSectionHandler>>,
    /// Ordered lifecycle hooks from selected extensions.
    pub hooks: Vec<Arc<dyn ExtensionHooks>>,
}

impl std::fmt::Debug for ResolvedAgent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResolvedAgent")
            .field("generation", &self.generation)
            .field("tool_count", &self.tools.len())
            .field("callable_count", &self.callable.len())
            .field("deferred_count", &self.deferred.len())
            .field("namespace_count", &self.namespaces.len())
            .field("section_count", &self.sections.len())
            .field("hook_count", &self.hooks.len())
            .finish()
    }
}

struct ExtensionTaskAdapter {
    inner: Arc<dyn ExtensionTaskHandler>,
    session: Arc<Session>,
    settings: HarnessSettings,
}

impl TaskHandler for ExtensionTaskAdapter {
    fn kind(&self) -> &str {
        self.inner.kind()
    }

    fn version(&self) -> u32 {
        self.inner.version()
    }

    fn initial_checkpoint(&self, input: &JsonValue) -> Result<JsonValue, SessionError> {
        self.inner
            .initial_checkpoint(input)
            .map_err(|detail| SessionError::InvalidTaskState { detail })
    }

    fn run_phase<'a>(
        &'a self,
        task: &'a TaskRecord,
        checkpoint: &'a JsonValue,
        wake: Option<&'a WakeReason>,
        runtime: &'a TaskRuntime,
    ) -> BoxFuture<'a, Result<(), SessionError>> {
        let handler = Arc::clone(&self.inner);
        let session = Arc::clone(&self.session);
        let settings = self.settings.clone();
        Box::pin(async move {
            let ctx = ScopedTaskContext::new(
                session,
                settings,
                runtime,
                String::new(),
                wake.cloned(),
                Some(checkpoint.clone()),
            );
            let step = handler
                .run_phase(&task.input, checkpoint, wake, &ctx)
                .await
                .map_err(|detail| SessionError::InvalidTaskState { detail })?;
            let next_state = match step {
                ExtensionTaskStep::Running { checkpoint } => NextTaskState::Running { checkpoint },
                ExtensionTaskStep::Waiting {
                    checkpoint,
                    on,
                    policy,
                } => NextTaskState::Waiting {
                    checkpoint,
                    on,
                    policy,
                },
                ExtensionTaskStep::Sleeping {
                    checkpoint,
                    until,
                    signals,
                } => NextTaskState::Sleeping {
                    checkpoint,
                    until,
                    signals,
                },
                ExtensionTaskStep::Terminal { outcome } => NextTaskState::Terminal { outcome },
            };
            runtime
                .commit(CommitOptions::default(), move |_w, _cur| {
                    Ok(Some(next_state))
                })
                .await
        })
    }

    fn run_abort<'a>(
        &'a self,
        task: &'a TaskRecord,
        checkpoint: &'a JsonValue,
        runtime: &'a TaskRuntime,
    ) -> BoxFuture<'a, Result<(), SessionError>> {
        let handler = Arc::clone(&self.inner);
        let session = Arc::clone(&self.session);
        let settings = self.settings.clone();
        Box::pin(async move {
            let ctx = ScopedTaskContext::new(
                session,
                settings,
                runtime,
                String::new(),
                None,
                Some(checkpoint.clone()),
            );
            let outcome = handler
                .run_abort(&task.input, checkpoint, &ctx)
                .await
                .map_err(|detail| SessionError::InvalidTaskState { detail })?;
            runtime
                .commit(CommitOptions::default(), move |_w, _cur| {
                    Ok(Some(NextTaskState::Terminal { outcome }))
                })
                .await
        })
    }
}

#[derive(Default)]
struct RegistryState {
    generation: u64,
    bundles: BTreeMap<String, Arc<dyn ExtensionBundle>>,
}

/// Thread-safe catalog of versioned [`ExtensionBundle`]s; updates apply only to new work/re-entries.
#[derive(Clone)]
pub struct ExtensionRegistry {
    inner: Arc<RwLock<RegistryState>>,
    session: Arc<Session>,
    task_registry: TaskRegistry,
    settings: HarnessSettings,
}

impl std::fmt::Debug for ExtensionRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let count = self.inner.read().map_or(0, |g| g.bundles.len());
        f.debug_struct("ExtensionRegistry")
            .field("bundle_count", &count)
            .finish()
    }
}

impl ExtensionRegistry {
    /// Creates an empty extension registry backed by `session`, `task_registry`, and `settings`.
    #[must_use]
    pub fn new(
        session: Arc<Session>,
        task_registry: TaskRegistry,
        settings: HarnessSettings,
    ) -> Self {
        Self {
            inner: Arc::new(RwLock::new(RegistryState::default())),
            session,
            task_registry,
            settings,
        }
    }

    /// Returns the underlying [`TaskRegistry`] for validating custom hook task kinds.
    #[must_use]
    pub const fn task_registry(&self) -> &TaskRegistry {
        &self.task_registry
    }

    /// Registers or hot-reloads an extension bundle, adapting its custom tasks into [`TaskRegistry`].
    pub fn register(&self, bundle: Arc<dyn ExtensionBundle>) {
        let meta = bundle.metadata();
        for ext_task in bundle.tasks() {
            if !ext_task.kind().starts_with("pcode.") {
                self.task_registry.register(Arc::new(ExtensionTaskAdapter {
                    inner: ext_task,
                    session: Arc::clone(&self.session),
                    settings: self.settings.clone(),
                }));
            }
        }
        if let Ok(mut guard) = self.inner.write() {
            guard.generation = guard.generation.saturating_add(1);
            guard.bundles.insert(meta.name, bundle);
        }
    }

    /// Unregisters an extension bundle by name.
    pub fn unregister(&self, name: &str) {
        if let Ok(mut guard) = self.inner.write() {
            guard.generation = guard.generation.saturating_add(1);
            if let Some(removed) = guard.bundles.remove(name) {
                for task_handler in removed.tasks() {
                    self.task_registry.unregister(task_handler.kind());
                }
            }
        }
    }

    /// Returns the monotonic extension publication generation.
    #[must_use]
    pub fn generation(&self) -> u64 {
        self.inner.read().map_or(0, |g| g.generation)
    }

    /// Resolves tools, callable tools, deferred catalog, namespaces, wrapped sections, and hooks.
    #[must_use]
    pub fn resolve_agent(&self, agent: &AgentState) -> ResolvedAgent {
        let Ok(guard) = self.inner.read() else {
            return ResolvedAgent::default();
        };
        let mut resolved = ResolvedAgent {
            generation: guard.generation,
            ..ResolvedAgent::default()
        };

        let selected: Vec<Arc<dyn ExtensionBundle>> = match &agent.extensions {
            Some(names) => names
                .iter()
                .filter_map(|name| guard.bundles.get(name).cloned())
                .collect(),
            None => guard.bundles.values().cloned().collect(),
        };

        let mut raw_tools: BTreeMap<String, Arc<dyn ToolHandler>> = BTreeMap::new();
        let mut section_order: Vec<String> = Vec::new();
        let mut section_map: BTreeMap<String, Arc<dyn PromptSectionHandler>> = BTreeMap::new();

        for bundle in &selected {
            for ns in bundle.namespaces() {
                resolved.namespaces.insert(ns.name.clone(), ns);
            }
            for tool in bundle.tools() {
                let name = tool.descriptor().name;
                raw_tools.insert(name, tool);
            }
            for section in bundle.sections() {
                let key = section.key().to_owned();
                if key == "instructions" {
                    continue;
                }
                if !section_map.contains_key(&key) {
                    section_order.push(key.clone());
                }
                section_map.insert(key, section);
            }
            if let Some(hooks) = bundle.hooks() {
                resolved.hooks.push(hooks);
            }
        }

        let mut wrapped_tools: BTreeMap<String, Arc<dyn ToolHandler>> = BTreeMap::new();
        for (name, mut tool) in raw_tools {
            let mut valid = true;
            for bundle in &selected {
                let candidate = bundle.wrap_tool(Arc::clone(&tool));
                if candidate.descriptor().name != name {
                    valid = false;
                    break;
                }
                tool = candidate;
            }
            if valid {
                wrapped_tools.insert(name, tool);
            }
        }

        classify_agent_tools(agent, wrapped_tools, &mut resolved);
        resolved.sections = apply_section_wrappers(section_order, section_map, &selected);
        resolved
    }
}

fn classify_agent_tools(
    agent: &AgentState,
    wrapped_tools: BTreeMap<String, Arc<dyn ToolHandler>>,
    resolved: &mut ResolvedAgent,
) {
    for (name, tool) in wrapped_tools {
        let desc = tool.descriptor();
        let in_agent_tools = agent
            .tools
            .as_ref()
            .is_none_or(|allow| allow.iter().any(|n| n == &name));
        if !in_agent_tools {
            continue;
        }
        if desc.callers.contains(&ToolCaller::Tools) {
            resolved.callable.insert(name.clone(), Arc::clone(&tool));
        }
        if desc.callers.contains(&ToolCaller::Model) {
            let explicitly_enabled = agent.added_tools.iter().any(|n| n == &name)
                || agent
                    .model_tools
                    .as_ref()
                    .is_some_and(|allow| allow.iter().any(|n| n == &name))
                || agent
                    .tools
                    .as_ref()
                    .is_some_and(|allow| allow.iter().any(|n| n == &name));
            let passes_model_filter = agent
                .model_tools
                .as_ref()
                .is_none_or(|allow| allow.iter().any(|n| n == &name));

            if desc.deferred && !explicitly_enabled {
                resolved.deferred.insert(name);
            } else if passes_model_filter {
                resolved.tools.insert(name, tool);
            }
        }
    }
}

fn apply_section_wrappers(
    section_order: Vec<String>,
    mut section_map: BTreeMap<String, Arc<dyn PromptSectionHandler>>,
    selected: &[Arc<dyn ExtensionBundle>],
) -> Vec<Arc<dyn PromptSectionHandler>> {
    let mut out = Vec::new();
    for key in section_order {
        if let Some(mut sec) = section_map.remove(&key) {
            let mut valid = true;
            for bundle in selected {
                let candidate = bundle.wrap_section(Arc::clone(&sec));
                if candidate.key() != key {
                    valid = false;
                    break;
                }
                sec = candidate;
            }
            if valid {
                out.push(sec);
            }
        }
    }
    out
}
