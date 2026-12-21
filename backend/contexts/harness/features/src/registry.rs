//! Hot-reloadable [`ExtensionRegistry`] resolving tools, sections, hooks, and custom tasks by name (`spec.md §7.1`).

use pcode_delta::JsonValue;
use pcode_extension::{
    ExtensionBundle, ExtensionHooks, ExtensionTaskHandler, ExtensionTaskStep, PromptSectionHandler,
    ToolHandler,
};
use pcode_harness_public::{AgentState, HarnessSettings};
use pcode_session::{
    BoxFuture, CommitOptions, NextTaskState, Session, SessionError, TaskHandler, TaskRecord,
    TaskRegistry, TaskRuntime, WakeReason,
};
use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};

use crate::tasks::hook_ctx::ScopedTaskContext;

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
            let ctx = ScopedTaskContext {
                session,
                settings,
                runtime,
                call_id: String::new(),
                wake: wake.cloned(),
                checkpoint: Some(checkpoint.clone()),
            };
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
            let ctx = ScopedTaskContext {
                session,
                settings,
                runtime,
                call_id: String::new(),
                wake: None,
                checkpoint: Some(checkpoint.clone()),
            };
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
            if !ext_task.kind().starts_with("pi.") {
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
