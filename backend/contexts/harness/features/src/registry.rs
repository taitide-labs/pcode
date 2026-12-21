//! Hot-reloadable [`ExtensionRegistry`] resolving tools, sections, hooks, and custom tasks by name (`spec.md §7.1`).

use pcode_extension::{ExtensionBundle, ExtensionHooks, PromptSectionHandler, ToolHandler};
use pcode_harness_public::AgentState;
use pcode_session::TaskRegistry;
use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};

/// Resolved tools, prompt sections, and hooks for one turn from a conversation's [`AgentState`].
#[derive(Clone, Default)]
pub struct ResolvedAgent {
    /// Extension registry generation when this snapshot was captured.
    pub generation: u64,
    /// Resolved tools keyed by tool name.
    pub tools: BTreeMap<String, Arc<dyn ToolHandler>>,
    /// Ordered prompt sections from selected extensions.
    pub sections: Vec<Arc<dyn PromptSectionHandler>>,
    /// Ordered lifecycle hooks from selected extensions.
    pub hooks: Vec<Arc<dyn ExtensionHooks>>,
}

impl std::fmt::Debug for ResolvedAgent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResolvedAgent")
            .field("generation", &self.generation)
            .field("tool_count", &self.tools.len())
            .field("section_count", &self.sections.len())
            .field("hook_count", &self.hooks.len())
            .finish()
    }
}

#[derive(Default)]
struct RegistryState {
    generation: u64,
    bundles: BTreeMap<String, Arc<dyn ExtensionBundle>>,
}

/// Thread-safe catalog of versioned [`ExtensionBundle`]s; updates apply only to new work/re-entries.
#[derive(Clone, Default)]
pub struct ExtensionRegistry {
    inner: Arc<RwLock<RegistryState>>,
    task_registry: TaskRegistry,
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
    /// Creates an empty extension registry backed by `task_registry`.
    #[must_use]
    pub fn new(task_registry: TaskRegistry) -> Self {
        Self {
            inner: Arc::new(RwLock::new(RegistryState::default())),
            task_registry,
        }
    }

    /// Registers or hot-reloads an extension bundle, syncing its custom tasks into [`TaskRegistry`].
    pub fn register(&self, bundle: Arc<dyn ExtensionBundle>) {
        let meta = bundle.metadata();
        for task_handler in bundle.tasks() {
            self.task_registry.register(task_handler);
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

    /// Resolves tools, sections, and hooks selected by `agent` (`spec.md §7.1`).
    #[must_use]
    pub fn resolve_agent(&self, agent: &AgentState) -> ResolvedAgent {
        let Ok(guard) = self.inner.read() else {
            return ResolvedAgent::default();
        };
        let mut resolved = ResolvedAgent {
            generation: guard.generation,
            tools: BTreeMap::new(),
            sections: Vec::new(),
            hooks: Vec::new(),
        };

        let selected: Vec<Arc<dyn ExtensionBundle>> = match &agent.extensions {
            Some(names) => names
                .iter()
                .filter_map(|name| guard.bundles.get(name).cloned())
                .collect(),
            None => guard.bundles.values().cloned().collect(),
        };

        for bundle in selected {
            for tool in bundle.tools() {
                let tool_name = tool.descriptor().name;
                let allowed = agent
                    .tools
                    .as_ref()
                    .is_none_or(|allow| allow.iter().any(|n| n == &tool_name));
                if allowed {
                    resolved.tools.insert(tool_name, tool);
                }
            }
            resolved.sections.extend(bundle.sections());
            if let Some(hooks) = bundle.hooks() {
                resolved.hooks.push(hooks);
            }
        }
        resolved
    }
}
