mod hook_ctx;

use pcode_delta::{JsonObject, JsonValue};
use pcode_durable_engine::{
    BoxFuture, CommitOptions, NextTaskState, Session, SessionError, TaskRecord, WakeReason,
};
use pcode_extension::{
    CompositeParkGuard, ExtensionBundle, ExtensionError, ExtensionTaskHandler, ExtensionTaskStep,
    PromptSectionHandler, ToolCaller, ToolDescriptor, ToolExecutionContext, ToolExecutionOutput,
    ToolHandler,
};
use pcode_harness_domain::RESERVED_SYS_PREFIX;
use pcode_harness_public::{AgentState, HarnessSettings};

use pcode_durable_engine::{TaskHandler, TaskRegistry, TaskRuntime};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, RwLock};

use self::hook_ctx::ScopedTaskContext;
use pcode_extension::HookContext;
use pcode_harness_features::{
    CompactionExtensionPort, GenerationExtensionPort, ResolvedAgent, ToolContextOptions,
    ToolExtensionPort,
};

struct ExtensionTaskAdapter {
    inner: Arc<dyn ExtensionTaskHandler>,
    session: Session,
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
            .map_err(|err| SessionError::InvalidTaskState {
                detail: err.to_string(),
            })
    }

    fn migrate(
        &self,
        input: JsonValue,
        checkpoint: JsonValue,
        from_version: u32,
    ) -> Result<(JsonValue, JsonValue), SessionError> {
        self.inner
            .migrate(input, checkpoint, from_version)
            .map_err(|err| SessionError::InvalidTaskState {
                detail: err.to_string(),
            })
    }

    fn run_phase<'a>(
        &'a self,
        task: &'a TaskRecord,
        checkpoint: &'a JsonValue,
        wake: Option<&'a WakeReason>,
        runtime: &'a TaskRuntime,
    ) -> BoxFuture<'a, Result<(), SessionError>> {
        let handler = Arc::clone(&self.inner);
        let session = self.session.clone();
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
                .map_err(|err| SessionError::InvalidTaskState {
                    detail: err.to_string(),
                })?;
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
        let session = self.session.clone();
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
                .map_err(|err| SessionError::InvalidTaskState {
                    detail: err.to_string(),
                })?;
            runtime
                .commit(CommitOptions::default(), move |_w, _cur| {
                    Ok(Some(NextTaskState::Terminal { outcome }))
                })
                .await
        })
    }
}

struct GuardedInnerTool {
    inner: Arc<dyn ToolHandler>,
    guard: Arc<CompositeParkGuard>,
}

impl ToolHandler for GuardedInnerTool {
    fn descriptor(&self) -> ToolDescriptor {
        self.inner.descriptor()
    }

    fn execute<'a>(
        &'a self,
        arguments: &'a JsonObject,
        ctx: &'a dyn ToolExecutionContext,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        Box::pin(async move {
            let output = self.inner.execute(arguments, ctx).await?;
            Ok(self.guard.record_inner(output))
        })
    }

    fn cancel<'a>(
        &'a self,
        arguments: &'a JsonObject,
        ctx: &'a dyn ToolExecutionContext,
    ) -> BoxFuture<'a, Result<(), ExtensionError>> {
        self.inner.cancel(arguments, ctx)
    }

    fn subject(&self, arguments: &JsonObject, output: Option<&str>) -> Option<JsonValue> {
        self.inner.subject(arguments, output)
    }
}

struct ParkGuardedTool {
    bundle: Arc<dyn ExtensionBundle>,
    inner: Arc<dyn ToolHandler>,
    descriptor: ToolDescriptor,
}

impl ToolHandler for ParkGuardedTool {
    fn descriptor(&self) -> ToolDescriptor {
        self.descriptor.clone()
    }

    fn execute<'a>(
        &'a self,
        arguments: &'a JsonObject,
        ctx: &'a dyn ToolExecutionContext,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        Box::pin(async move {
            let guard = Arc::new(CompositeParkGuard::new());
            let guarded_inner: Arc<dyn ToolHandler> = Arc::new(GuardedInnerTool {
                inner: Arc::clone(&self.inner),
                guard: Arc::clone(&guard),
            });
            let wrapped = self.bundle.wrap_tool(guarded_inner);
            let output = wrapped.execute(arguments, ctx).await?;
            guard.validate_outer(output)
        })
    }

    fn cancel<'a>(
        &'a self,
        arguments: &'a JsonObject,
        ctx: &'a dyn ToolExecutionContext,
    ) -> BoxFuture<'a, Result<(), ExtensionError>> {
        Box::pin(async move {
            let wrapped = self.bundle.wrap_tool(Arc::clone(&self.inner));
            wrapped.cancel(arguments, ctx).await
        })
    }

    fn subject(&self, arguments: &JsonObject, output: Option<&str>) -> Option<JsonValue> {
        let wrapped = self.bundle.wrap_tool(Arc::clone(&self.inner));
        wrapped.subject(arguments, output)
    }
}

#[derive(Default)]
struct RegistryState {
    generation: u64,
    bundle_order: Vec<String>,
    bundles: BTreeMap<String, Arc<dyn ExtensionBundle>>,
}

#[derive(Clone)]
pub struct ExtensionRegistry {
    inner: Arc<RwLock<RegistryState>>,
    session: Session,
    task_registry: TaskRegistry,
    settings: HarnessSettings,
}

impl std::fmt::Debug for ExtensionRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let count = self.inner.read().map_or(0, |g| g.bundles.len());
        f.debug_struct("ExtensionRegistry")
            .field("bundle_count", &count)
            .finish_non_exhaustive()
    }
}

impl ExtensionRegistry {
    #[must_use]
    pub fn new(session: Session, task_registry: TaskRegistry, settings: HarnessSettings) -> Self {
        Self {
            inner: Arc::new(RwLock::new(RegistryState::default())),
            session,
            task_registry,
            settings,
        }
    }

    #[must_use]
    pub const fn task_registry(&self) -> &TaskRegistry {
        &self.task_registry
    }

    pub fn register(&self, bundle: Arc<dyn ExtensionBundle>) -> Result<(), ExtensionError> {
        let meta = bundle.metadata();
        if meta.name.is_empty() || meta.name.starts_with(RESERVED_SYS_PREFIX) {
            return Err(ExtensionError::invalid_input(format!(
                "extension bundle name `{}` must be non-empty and must not use reserved `{RESERVED_SYS_PREFIX}` prefix",
                meta.name
            )));
        }

        let mut seen_tools = BTreeSet::new();
        for tool in bundle.tools() {
            let name = tool.descriptor().name;
            if name.is_empty() || name.starts_with(RESERVED_SYS_PREFIX) {
                return Err(ExtensionError::invalid_input(format!(
                    "tool name `{name}` in extension `{}` must not be empty or use reserved `{RESERVED_SYS_PREFIX}` prefix",
                    meta.name
                )));
            }
            if !seen_tools.insert(name.clone()) {
                return Err(ExtensionError::invalid_input(format!(
                    "duplicate tool name `{name}` in extension `{}`",
                    meta.name
                )));
            }
        }

        let mut seen_sections = BTreeSet::new();
        for section in bundle.sections() {
            let key = section.key().to_owned();
            if key.is_empty() || !seen_sections.insert(key.clone()) {
                return Err(ExtensionError::invalid_input(format!(
                    "invalid or duplicate prompt section key `{key}` in extension `{}`",
                    meta.name
                )));
            }
        }

        let tasks = bundle.tasks();
        let mut seen_tasks = BTreeSet::new();
        for ext_task in &tasks {
            let kind = ext_task.kind();
            if kind.is_empty() || kind.starts_with(RESERVED_SYS_PREFIX) {
                return Err(ExtensionError::invalid_input(format!(
                    "task kind `{kind}` in extension `{}` must not be empty or use reserved `{RESERVED_SYS_PREFIX}` prefix",
                    meta.name
                )));
            }
            if !seen_tasks.insert(kind.to_owned()) {
                return Err(ExtensionError::invalid_input(format!(
                    "duplicate task kind `{kind}` in extension `{}`",
                    meta.name
                )));
            }
        }

        let new_kinds: BTreeSet<String> = tasks.iter().map(|t| t.kind().to_owned()).collect();
        let previous = {
            let mut guard = self.inner.write().map_err(|err| {
                ExtensionError::execution(format!("extension registry lock poisoned: {err}"))
            })?;
            guard.generation = guard.generation.saturating_add(1);
            if !guard.bundles.contains_key(&meta.name) {
                guard.bundle_order.push(meta.name.clone());
            }
            guard.bundles.insert(meta.name, bundle)
        };
        if let Some(old_bundle) = previous {
            for old_task in old_bundle.tasks() {
                if !new_kinds.contains(old_task.kind()) {
                    self.task_registry.unregister(old_task.kind());
                }
            }
        }
        for ext_task in tasks {
            self.task_registry.register(Arc::new(ExtensionTaskAdapter {
                inner: ext_task,
                session: self.session.clone(),
                settings: self.settings.clone(),
            }));
        }
        Ok(())
    }

    pub fn unregister(&self, name: &str) {
        let removed = {
            let Ok(mut guard) = self.inner.write() else {
                return;
            };
            guard.generation = guard.generation.saturating_add(1);
            guard.bundle_order.retain(|existing| existing != name);
            guard.bundles.remove(name)
        };
        if let Some(removed_bundle) = removed {
            for task_handler in removed_bundle.tasks() {
                self.task_registry.unregister(task_handler.kind());
            }
        }
    }

    #[must_use]
    pub fn generation(&self) -> u64 {
        self.inner.read().map_or(0, |g| g.generation)
    }

    #[must_use]
    pub fn resolve_agent(&self, agent: &AgentState) -> ResolvedAgent {
        let (generation, selected): (u64, Vec<Arc<dyn ExtensionBundle>>) = {
            let Ok(guard) = self.inner.read() else {
                return ResolvedAgent::default();
            };
            let selected = match &agent.extensions {
                Some(names) => names
                    .iter()
                    .filter_map(|name| guard.bundles.get(name).cloned())
                    .collect(),
                None => guard
                    .bundle_order
                    .iter()
                    .filter_map(|name| guard.bundles.get(name).cloned())
                    .collect(),
            };
            (guard.generation, selected)
        };
        let mut resolved = ResolvedAgent {
            generation,
            ..ResolvedAgent::default()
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
                let candidate_desc = candidate.descriptor();
                if candidate_desc.name != name {
                    valid = false;
                    break;
                }
                if !Arc::ptr_eq(&candidate, &tool) {
                    tool = Arc::new(ParkGuardedTool {
                        bundle: Arc::clone(bundle),
                        inner: tool,
                        descriptor: candidate_desc,
                    });
                }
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

impl ExtensionRegistry {
    fn build_tool_context<'a>(
        &self,
        runtime: &'a TaskRuntime,
        options: ToolContextOptions,
    ) -> ScopedTaskContext<'a> {
        let mut ctx = ScopedTaskContext::new(
            self.session.clone(),
            self.settings.clone(),
            runtime,
            options.call_id,
            options.wake,
            options.checkpoint,
        );
        if options.allow_nested_tools {
            ctx = ctx.with_extensions(self.clone(), options.caller_is_unsafe);
        }
        ctx
    }
}

impl GenerationExtensionPort for ExtensionRegistry {
    fn resolve_agent(&self, agent: &AgentState) -> ResolvedAgent {
        Self::resolve_agent(self, agent)
    }

    fn task_registry(&self) -> TaskRegistry {
        Self::task_registry(self).clone()
    }

    fn tool_context<'a>(
        &self,
        runtime: &'a TaskRuntime,
        options: ToolContextOptions,
    ) -> Box<dyn ToolExecutionContext + 'a> {
        Box::new(self.build_tool_context(runtime, options))
    }
}

impl CompactionExtensionPort for ExtensionRegistry {
    fn resolve_agent(&self, agent: &AgentState) -> ResolvedAgent {
        Self::resolve_agent(self, agent)
    }

    fn hook_context<'a>(&self, runtime: &'a TaskRuntime) -> Box<dyn HookContext + 'a> {
        Box::new(self.build_tool_context(runtime, ToolContextOptions::default()))
    }
}

impl ToolExtensionPort for ExtensionRegistry {
    fn resolve_agent(&self, agent: &AgentState) -> ResolvedAgent {
        Self::resolve_agent(self, agent)
    }

    fn tool_context<'a>(
        &self,
        runtime: &'a TaskRuntime,
        options: ToolContextOptions,
    ) -> Box<dyn ToolExecutionContext + 'a> {
        Box::new(self.build_tool_context(runtime, options))
    }
}
