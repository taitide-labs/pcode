mod commit_batch;
mod hook_ctx;

use pcode_backend_core::MonotonicCounter;
use pcode_contracts_core::{ConversationId, SelectionFilter, TaskId};
use pcode_delta::{JsonObject, JsonValue};
use pcode_durable_engine::{
    BoxFuture, CommitOptions, NextTaskState, Session, SessionError, TaskHandler, TaskRecord,
    TaskRegistry, TaskRuntime, TaskScheduler, WakeReason,
};
use pcode_extension::{
    CompositeParkGuard, ExtensionBundle, ExtensionError, ExtensionTaskHandler, HookContext,
    PromptSectionHandler, RunEndContext, ToolCaller, ToolDescriptor, ToolExecutionContext,
    ToolExecutionOutput, ToolHandler, ToolSubjectOutcome,
};
use pcode_harness_domain::RESERVED_SYS_PREFIX;
use pcode_harness_features::{
    CompactionExtensionPort, GenerationExtensionPort, Reporter, ResolvedAgent, ToolContextOptions,
    ToolExtensionPort,
};
use pcode_harness_public::{AgentState, HarnessSettings};
use pcode_model::ModelRouter;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, RwLock};

use self::commit_batch::convert_task_step;
use self::hook_ctx::{ScopedContextConfig, ScopedRunEndContext, ScopedTaskContext};

struct ExtensionTaskAdapter {
    extension_name: String,
    inner: Arc<dyn ExtensionTaskHandler>,
    session: Session,
    settings: HarnessSettings,
    extensions: ExtensionRegistry,
    reporter: Reporter,
    models: Option<ModelRouter>,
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
        let extensions = self.extensions.clone();
        let reporter = self.reporter.clone();
        let models = self.models.clone();
        let ext_name = self.extension_name.clone();
        Box::pin(async move {
            let ctx = ScopedTaskContext::new(
                session,
                settings,
                extensions,
                reporter,
                models,
                runtime,
                ScopedContextConfig {
                    wake: wake.cloned(),
                    checkpoint: Some(checkpoint.clone()),
                    extension_name: Some(ext_name),
                    ..ScopedContextConfig::default()
                },
            );
            let step = handler
                .run_phase(&task.input, checkpoint, wake, &ctx)
                .await
                .map_err(|err| SessionError::InvalidTaskState {
                    detail: err.to_string(),
                })?;
            if ctx.has_committed_state() {
                return Ok(());
            }
            let next_state =
                convert_task_step(step).map_err(|err| SessionError::InvalidTaskState {
                    detail: err.to_string(),
                })?;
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
        let extensions = self.extensions.clone();
        let reporter = self.reporter.clone();
        let models = self.models.clone();
        let ext_name = self.extension_name.clone();
        Box::pin(async move {
            let ctx = ScopedTaskContext::new(
                session,
                settings,
                extensions,
                reporter,
                models,
                runtime,
                ScopedContextConfig {
                    checkpoint: Some(checkpoint.clone()),
                    extension_name: Some(ext_name),
                    ..ScopedContextConfig::default()
                },
            );
            let outcome = handler
                .run_abort(&task.input, checkpoint, &ctx)
                .await
                .map_err(|err| SessionError::InvalidTaskState {
                    detail: err.to_string(),
                })?;
            if ctx.has_committed_state() {
                return Ok(());
            }
            runtime
                .commit(CommitOptions::default(), move |_w, _cur| {
                    Ok(Some(NextTaskState::Terminal { outcome }))
                })
                .await
        })
    }
}

type ParkGuardMap = Arc<Mutex<BTreeMap<TaskId, Arc<CompositeParkGuard>>>>;

struct GuardSlotCleanup {
    guards: ParkGuardMap,
    task_id: TaskId,
}

impl Drop for GuardSlotCleanup {
    fn drop(&mut self) {
        if let Ok(mut map) = self.guards.lock() {
            let _removed = map.remove(&self.task_id);
        }
    }
}

struct GuardedInnerTool {
    inner: Arc<dyn ToolHandler>,
    guards: ParkGuardMap,
}

impl ToolHandler for GuardedInnerTool {
    fn descriptor(&self) -> ToolDescriptor {
        self.inner.descriptor()
    }

    fn prepare_arguments(&self, raw: JsonObject) -> JsonObject {
        self.inner.prepare_arguments(raw)
    }

    fn execute<'a>(
        &'a self,
        arguments: &'a JsonObject,
        ctx: &'a dyn ToolExecutionContext,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        Box::pin(async move {
            let output = self.inner.execute(arguments, ctx).await?;
            let guard = self
                .guards
                .lock()
                .ok()
                .and_then(|map| map.get(&ctx.task_id()).cloned());
            match guard {
                Some(active) => Ok(active.record_inner(output)),
                None => Ok(output),
            }
        })
    }

    fn cancel<'a>(
        &'a self,
        arguments: &'a JsonObject,
        ctx: &'a dyn ToolExecutionContext,
    ) -> BoxFuture<'a, Result<(), ExtensionError>> {
        self.inner.cancel(arguments, ctx)
    }

    fn subject(
        &self,
        arguments: &JsonObject,
        outcome: Option<&ToolSubjectOutcome>,
    ) -> Option<JsonObject> {
        self.inner.subject(arguments, outcome)
    }
}

struct ParkGuardedTool {
    wrapped: Arc<dyn ToolHandler>,
    guards: ParkGuardMap,
    descriptor: ToolDescriptor,
}

impl ToolHandler for ParkGuardedTool {
    fn descriptor(&self) -> ToolDescriptor {
        self.descriptor.clone()
    }

    fn prepare_arguments(&self, raw: JsonObject) -> JsonObject {
        self.wrapped.prepare_arguments(raw)
    }

    fn execute<'a>(
        &'a self,
        arguments: &'a JsonObject,
        ctx: &'a dyn ToolExecutionContext,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        Box::pin(async move {
            let task_id = ctx.task_id();
            let guard = Arc::new(CompositeParkGuard::new());
            {
                let mut map = self.guards.lock().map_err(|err| {
                    ExtensionError::execution(format!("park guard lock poisoned: {err}"))
                })?;
                map.insert(task_id, Arc::clone(&guard));
            }
            let _cleanup = GuardSlotCleanup {
                guards: Arc::clone(&self.guards),
                task_id,
            };
            let output = self.wrapped.execute(arguments, ctx).await?;
            guard.validate_outer(output)
        })
    }

    fn cancel<'a>(
        &'a self,
        arguments: &'a JsonObject,
        ctx: &'a dyn ToolExecutionContext,
    ) -> BoxFuture<'a, Result<(), ExtensionError>> {
        self.wrapped.cancel(arguments, ctx)
    }

    fn subject(
        &self,
        arguments: &JsonObject,
        outcome: Option<&ToolSubjectOutcome>,
    ) -> Option<JsonObject> {
        self.wrapped.subject(arguments, outcome)
    }
}

#[derive(Default)]
struct RegistryState {
    generation: MonotonicCounter,
    bundle_order: Vec<String>,
    bundles: BTreeMap<String, Arc<dyn ExtensionBundle>>,
}

#[derive(Clone)]
pub struct ExtensionRegistry {
    inner: Arc<RwLock<RegistryState>>,
    session: Session,
    task_registry: TaskRegistry,
    settings: HarnessSettings,
    models: Option<ModelRouter>,
    reporter: Reporter,
    scheduler: Arc<RwLock<Option<TaskScheduler>>>,
}

impl std::fmt::Debug for ExtensionRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let count = self.inner.read().map_or(0, |g| g.bundles.len());
        f.debug_struct("ExtensionRegistry")
            .field("bundle_count", &count)
            .field("reporter", &self.reporter)
            .finish_non_exhaustive()
    }
}

impl ExtensionRegistry {
    #[must_use]
    pub fn new(
        session: Session,
        task_registry: TaskRegistry,
        settings: HarnessSettings,
        models: Option<ModelRouter>,
        reporter: Reporter,
    ) -> Self {
        Self {
            inner: Arc::new(RwLock::new(RegistryState::default())),
            session,
            task_registry,
            settings,
            models,
            reporter,
            scheduler: Arc::new(RwLock::new(None)),
        }
    }

    pub fn attach_scheduler(&self, scheduler: TaskScheduler) {
        if let Ok(mut guard) = self.scheduler.write() {
            *guard = Some(scheduler);
        }
    }

    pub fn detach_scheduler(&self) {
        if let Ok(mut guard) = self.scheduler.write() {
            *guard = None;
        }
    }

    pub(crate) fn scheduler(&self) -> Option<TaskScheduler> {
        self.scheduler.read().ok().and_then(|g| g.clone())
    }

    #[must_use]
    pub const fn task_registry(&self) -> &TaskRegistry {
        &self.task_registry
    }

    pub fn register(&self, bundle: Arc<dyn ExtensionBundle>) -> Result<(), ExtensionError> {
        let meta = bundle.metadata();
        validate_bundle_local(&meta.name, &*bundle)?;

        let tasks = bundle.tasks();
        let new_kinds: BTreeSet<String> = tasks.iter().map(|t| t.kind().to_owned()).collect();
        let previous = {
            let mut guard = self.inner.write().map_err(|err| {
                ExtensionError::execution(format!("extension registry lock poisoned: {err}"))
            })?;
            for (existing_name, existing_bundle) in &guard.bundles {
                if existing_name == &meta.name {
                    continue;
                }
                for existing_task in existing_bundle.tasks() {
                    if new_kinds.contains(existing_task.kind()) {
                        return Err(ExtensionError::invalid_input(format!(
                            "task kind `{}` in extension `{}` conflicts with already registered extension `{existing_name}`",
                            existing_task.kind(),
                            meta.name
                        )));
                    }
                }
            }
            let _next_gen = guard.generation.next_id().map_err(|err| {
                ExtensionError::execution(format!("extension registry generation overflow: {err}"))
            })?;
            if !guard.bundles.contains_key(&meta.name) {
                guard.bundle_order.push(meta.name.clone());
            }
            guard.bundles.insert(meta.name.clone(), bundle)
        };

        if let Some(old_bundle) = previous {
            for old_task in old_bundle.tasks() {
                if !new_kinds.contains(old_task.kind())
                    && let Err(err) = self.task_registry.unregister(old_task.kind())
                {
                    self.reporter.emit_extension_error(
                        None,
                        None,
                        Some(meta.name.clone()),
                        format!(
                            "failed to unregister replaced task `{}`: {err}",
                            old_task.kind()
                        ),
                    );
                }
            }
        }
        for ext_task in tasks {
            let adapter = Arc::new(ExtensionTaskAdapter {
                extension_name: meta.name.clone(),
                inner: ext_task,
                session: self.session.clone(),
                settings: self.settings.clone(),
                extensions: self.clone(),
                reporter: self.reporter.clone(),
                models: self.models.clone(),
            });
            let _gen = self
                .task_registry
                .register(adapter)
                .map_err(|err| ExtensionError::execution(err.to_string()))?;
        }
        Ok(())
    }

    pub fn unregister(&self, name: &str) {
        let removed = {
            let Ok(mut guard) = self.inner.write() else {
                return;
            };
            if let Err(err) = guard.generation.next_id() {
                self.reporter.emit_extension_error(
                    None,
                    None,
                    Some(name.to_owned()),
                    format!("extension registry generation overflow: {err}"),
                );
                return;
            }
            guard.bundle_order.retain(|existing| existing != name);
            guard.bundles.remove(name)
        };
        if let Some(removed_bundle) = removed {
            for task_handler in removed_bundle.tasks() {
                if let Err(err) = self.task_registry.unregister(task_handler.kind()) {
                    self.reporter.emit_extension_error(
                        None,
                        None,
                        Some(name.to_owned()),
                        format!("failed to unregister task `{}`: {err}", task_handler.kind()),
                    );
                }
            }
        }
    }

    #[must_use]
    pub fn generation(&self) -> u64 {
        self.inner.read().map_or(0, |g| g.generation.current())
    }

    #[must_use]
    pub fn resolve_agent(&self, agent: &AgentState) -> ResolvedAgent {
        let (generation, selected): (u64, Vec<Arc<dyn ExtensionBundle>>) = {
            let Ok(guard) = self.inner.read() else {
                return ResolvedAgent::default();
            };
            let selected = select_extensions(agent.extensions.as_ref(), &guard);
            (guard.generation.current(), selected)
        };
        let mut resolved = ResolvedAgent {
            generation,
            ..ResolvedAgent::default()
        };

        let mut raw_tool_order: Vec<String> = Vec::new();
        let mut raw_tools: BTreeMap<String, Arc<dyn ToolHandler>> = BTreeMap::new();
        let mut section_order: Vec<String> = Vec::new();
        let mut section_map: BTreeMap<String, Arc<dyn PromptSectionHandler>> = BTreeMap::new();

        for bundle in &selected {
            for ns in bundle.namespaces() {
                resolved.namespaces.insert(ns.name.clone(), ns);
            }
            for tool in bundle.tools() {
                let name = tool.descriptor().name;
                if !raw_tools.contains_key(&name) {
                    raw_tool_order.push(name.clone());
                }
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

        let wrapped_tools = self.apply_tool_wrappers(raw_tools, &selected);
        classify_agent_tools(agent, &raw_tool_order, &wrapped_tools, &mut resolved);
        resolved.sections = self.apply_section_wrappers(section_order, section_map, &selected);
        resolved
    }

    fn apply_tool_wrappers(
        &self,
        raw_tools: BTreeMap<String, Arc<dyn ToolHandler>>,
        selected: &[Arc<dyn ExtensionBundle>],
    ) -> BTreeMap<String, Arc<dyn ToolHandler>> {
        let mut wrapped_tools = BTreeMap::new();
        for (name, mut tool) in raw_tools {
            for bundle in selected {
                let guards: ParkGuardMap = Arc::new(Mutex::new(BTreeMap::new()));
                let guarded_inner: Arc<dyn ToolHandler> = Arc::new(GuardedInnerTool {
                    inner: Arc::clone(&tool),
                    guards: Arc::clone(&guards),
                });
                let wrapped = bundle.wrap_tool(Arc::clone(&guarded_inner));
                if Arc::ptr_eq(&wrapped, &guarded_inner) {
                    continue;
                }
                let wrapped_desc = wrapped.descriptor();
                if wrapped_desc.name != name {
                    let ext_name = bundle.metadata().name;
                    self.reporter.emit_extension_error(
                        None,
                        None,
                        Some(ext_name.clone()),
                        format!(
                            "extension `{ext_name}` wrap_tool tampered tool name from `{name}` to `{}`; skipping wrapper",
                            wrapped_desc.name
                        ),
                    );
                    continue;
                }
                tool = Arc::new(ParkGuardedTool {
                    wrapped,
                    guards,
                    descriptor: wrapped_desc,
                });
            }
            wrapped_tools.insert(name, tool);
        }
        wrapped_tools
    }

    fn apply_section_wrappers(
        &self,
        section_order: Vec<String>,
        mut section_map: BTreeMap<String, Arc<dyn PromptSectionHandler>>,
        selected: &[Arc<dyn ExtensionBundle>],
    ) -> Vec<Arc<dyn PromptSectionHandler>> {
        let mut out = Vec::new();
        for key in section_order {
            if let Some(mut sec) = section_map.remove(&key) {
                for bundle in selected {
                    let candidate = bundle.wrap_section(Arc::clone(&sec));
                    if candidate.key() != key {
                        let ext_name = bundle.metadata().name;
                        self.reporter.emit_extension_error(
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

    fn build_tool_context<'a>(
        &self,
        runtime: &'a TaskRuntime,
        options: ToolContextOptions,
    ) -> ScopedTaskContext<'a> {
        ScopedTaskContext::new(
            self.session.clone(),
            self.settings.clone(),
            self.clone(),
            self.reporter.clone(),
            self.models.clone(),
            runtime,
            ScopedContextConfig {
                call_id: options.call_id,
                wake: options.wake,
                checkpoint: options.checkpoint,
                caller_is_unsafe: options.caller_is_unsafe,
                allow_nested_tools: options.allow_nested_tools,
                output_limits: options.output_limits,
                progress: options.progress.unwrap_or(true),
                extension_name: None,
            },
        )
    }
}

fn validate_bundle_local(name: &str, bundle: &dyn ExtensionBundle) -> Result<(), ExtensionError> {
    if name.is_empty() || name.starts_with(RESERVED_SYS_PREFIX) {
        return Err(ExtensionError::invalid_input(format!(
            "extension bundle name `{name}` must be non-empty and must not use reserved `{RESERVED_SYS_PREFIX}` prefix"
        )));
    }

    let mut seen_tools = BTreeSet::new();
    for tool in bundle.tools() {
        let tool_name = tool.descriptor().name;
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

    Ok(())
}

fn select_extensions(
    filter: Option<&SelectionFilter>,
    state: &RegistryState,
) -> Vec<Arc<dyn ExtensionBundle>> {
    let names: Vec<String> = match filter {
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
    let mut seen = BTreeSet::new();
    names
        .into_iter()
        .filter(|name| seen.insert(name.clone()))
        .filter_map(|name| state.bundles.get(&name).cloned())
        .collect()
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

fn classify_agent_tools(
    agent: &AgentState,
    tool_order: &[String],
    wrapped_tools: &BTreeMap<String, Arc<dyn ToolHandler>>,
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
        let desc = tool.descriptor();
        if desc.callers.contains(&ToolCaller::Model) {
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
        let desc = tool.descriptor();
        if desc.callers.contains(&ToolCaller::Model) {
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
            resolved.deferred.insert(name.clone());
            resolved.deferred_descriptors.insert(name.clone(), desc);
        }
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

    fn run_end_context(&self, conversation_id: ConversationId) -> Box<dyn RunEndContext> {
        Box::new(ScopedRunEndContext::new(
            self.session.clone(),
            conversation_id,
            self.models.clone(),
        ))
    }

    fn models(&self) -> Option<ModelRouter> {
        self.models.clone()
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
