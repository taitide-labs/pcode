mod commit_batch;
mod hook_ctx;
mod resolve;
mod task_adapter;

use pcode_backend_core::MonotonicCounter;
use pcode_contracts_core::{ConversationId, ConversationRecord};
use pcode_durable_engine::{
    BoxFuture, NextTaskState, Session, SessionError, TaskId, TaskRegistry, TaskRuntime, WriteTx,
};
use pcode_extension::{
    ExtensionBundle, ExtensionCommitBatch, ExtensionError, ExtensionHooks, HookContext,
    PromptSectionHandler, RunEndContext, ToolDescriptor, ToolHandler, ToolWrapContext,
};
use pcode_harness_domain::{AgentCeiling, attenuate_agent_state_with_ceiling};
use pcode_harness_features::{
    CompactionExtensionPort, CompiledJsonSchema, ConversationCreatedPort, GenerationExtensionPort,
    Reporter, ResolvedAgent, ToolContextOptions, ToolExtensionPort,
};
use pcode_harness_public::{AgentState, HarnessSettings};
use pcode_model::ModelRouter;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, RwLock};

use self::commit_batch::{
    GateSleepSlotTarget, execute_gate_sleep_with_batch, run_on_conversation_created_in_tx,
};
use self::hook_ctx::{ScopedContextConfig, ScopedRunEndContext, ScopedTaskContext};
use self::resolve::{
    apply_section_wrappers, apply_tool_wrappers, classify_agent_tools, select_extensions,
    validate_and_compile_bundle,
};
use self::task_adapter::ExtensionTaskAdapter;

#[derive(Clone)]
struct RegisteredTool {
    handler: Arc<dyn ToolHandler>,
    descriptor: ToolDescriptor,
    parameters_validator: CompiledJsonSchema,
    structured_output_validator: Option<CompiledJsonSchema>,
}

#[derive(Clone)]
struct RegisteredBundle {
    bundle: Arc<dyn ExtensionBundle>,
    tools: Vec<RegisteredTool>,
}

#[derive(Default)]
struct RegistryState {
    generation: MonotonicCounter,
    bundle_order: Vec<String>,
    bundles: BTreeMap<String, RegisteredBundle>,
}

#[derive(Clone)]
pub struct ExtensionRegistry {
    inner: Arc<RwLock<RegistryState>>,
    session: Session,
    task_registry: TaskRegistry,
    settings: HarnessSettings,
    models: Option<ModelRouter>,
    reporter: Reporter,
    scheduler: Arc<RwLock<Option<pcode_durable_engine::TaskScheduler>>>,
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

    pub fn attach_scheduler(&self, scheduler: pcode_durable_engine::TaskScheduler) {
        if let Ok(mut guard) = self.scheduler.write() {
            *guard = Some(scheduler);
        }
    }

    pub fn detach_scheduler(&self) {
        if let Ok(mut guard) = self.scheduler.write() {
            *guard = None;
        }
    }

    pub(crate) fn scheduler(&self) -> Option<pcode_durable_engine::TaskScheduler> {
        self.scheduler.read().ok().and_then(|g| g.clone())
    }

    #[must_use]
    pub const fn task_registry(&self) -> &TaskRegistry {
        &self.task_registry
    }

    pub(crate) fn all_hooks(&self) -> Vec<Arc<dyn ExtensionHooks>> {
        let Ok(guard) = self.inner.read() else {
            return Vec::new();
        };
        guard
            .bundle_order
            .iter()
            .filter_map(|name| guard.bundles.get(name))
            .filter_map(|entry| entry.bundle.hooks())
            .collect()
    }

    pub fn register(&self, bundle: Arc<dyn ExtensionBundle>) -> Result<(), ExtensionError> {
        let meta = bundle.metadata();
        let compiled_tools = validate_and_compile_bundle(&meta.name, &*bundle)?;

        let tasks = bundle.tasks();
        let new_kinds: BTreeSet<String> = tasks.iter().map(|t| t.kind().to_owned()).collect();
        let previous = {
            let mut guard = self.inner.write().map_err(|err| {
                ExtensionError::execution(format!("extension registry lock poisoned: {err}"))
            })?;
            for (existing_name, existing_entry) in &guard.bundles {
                if existing_name == &meta.name {
                    continue;
                }
                for existing_task in existing_entry.bundle.tasks() {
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
            guard.bundles.insert(
                meta.name.clone(),
                RegisteredBundle {
                    bundle,
                    tools: compiled_tools,
                },
            )
        };

        if let Some(old_entry) = previous {
            for old_task in old_entry.bundle.tasks() {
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
        if let Some(removed_entry) = removed {
            for task_handler in removed_entry.bundle.tasks() {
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
    pub fn is_namespace_pending(&self, namespace: &str) -> bool {
        let Ok(guard) = self.inner.read() else {
            return false;
        };
        let mut pending = false;
        for name in &guard.bundle_order {
            if let Some(entry) = guard.bundles.get(name) {
                for ns in entry.bundle.namespaces() {
                    if ns.name == namespace {
                        pending = ns.pending;
                    }
                }
            }
        }
        pending
    }

    #[must_use]
    pub fn resolve_agent_with_ceiling(
        &self,
        agent: &AgentState,
        ceiling: Option<&AgentCeiling>,
    ) -> ResolvedAgent {
        match ceiling {
            Some(parent_ceiling) => {
                let clamped = attenuate_agent_state_with_ceiling(parent_ceiling, agent);
                self.resolve_agent_inner(&clamped, Some(parent_ceiling))
            }
            None => self.resolve_agent_inner(agent, None),
        }
    }

    #[must_use]
    pub fn resolve_agent(&self, agent: &AgentState) -> ResolvedAgent {
        self.resolve_agent_inner(agent, None)
    }

    fn resolve_agent_inner(
        &self,
        agent: &AgentState,
        ceiling: Option<&AgentCeiling>,
    ) -> ResolvedAgent {
        let (generation, selected): (u64, Vec<RegisteredBundle>) = {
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
        let mut raw_tools: BTreeMap<String, RegisteredTool> = BTreeMap::new();
        let mut section_order: Vec<String> = Vec::new();
        let mut section_map: BTreeMap<String, Arc<dyn PromptSectionHandler>> = BTreeMap::new();

        for entry in &selected {
            for ns in entry.bundle.namespaces() {
                resolved.namespaces.insert(ns.name.clone(), ns);
            }
            for reg_tool in &entry.tools {
                let name = reg_tool.descriptor.name.clone();
                if !raw_tools.contains_key(&name) {
                    raw_tool_order.push(name.clone());
                }
                raw_tools.insert(name, reg_tool.clone());
            }
            for section in entry.bundle.sections() {
                let key = section.key().to_owned();
                if key == "instructions" {
                    continue;
                }
                if !section_map.contains_key(&key) {
                    section_order.push(key.clone());
                }
                section_map.insert(key, section);
            }
            if let Some(hooks) = entry.bundle.hooks() {
                resolved.hook_extensions.push(entry.bundle.metadata().name);
                resolved.hooks.push(hooks);
            }
        }

        let wrapped_tools = apply_tool_wrappers(&self.reporter, raw_tools, &selected);
        classify_agent_tools(
            agent,
            ceiling,
            &raw_tool_order,
            &wrapped_tools,
            &mut resolved,
        );
        resolved.sections =
            apply_section_wrappers(&self.reporter, section_order, section_map, &selected);
        resolved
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
                is_root_conversation: options.is_root_conversation,
            },
        )
    }
}

impl ConversationCreatedPort for ExtensionRegistry {
    fn on_conversation_created_in_tx(
        &self,
        w: &mut WriteTx<'_>,
        record: &ConversationRecord,
        now_ms: u64,
    ) -> Result<(), SessionError> {
        let hooks = self.all_hooks();
        run_on_conversation_created_in_tx(
            w,
            &hooks,
            &self.task_registry,
            &self.settings,
            record,
            now_ms,
            0,
        )
    }
}

impl GenerationExtensionPort for ExtensionRegistry {
    fn resolve_agent(&self, agent: &AgentState) -> ResolvedAgent {
        Self::resolve_agent(self, agent)
    }

    fn resolve_agent_with_ceiling(
        &self,
        agent: &AgentState,
        ceiling: Option<&AgentCeiling>,
    ) -> ResolvedAgent {
        Self::resolve_agent_with_ceiling(self, agent, ceiling)
    }

    fn task_registry(&self) -> TaskRegistry {
        Self::task_registry(self).clone()
    }

    fn tool_context<'a>(
        &self,
        runtime: &'a TaskRuntime,
        options: ToolContextOptions,
    ) -> Box<dyn ToolWrapContext + 'a> {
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

    fn resolve_agent_with_ceiling(
        &self,
        agent: &AgentState,
        ceiling: Option<&AgentCeiling>,
    ) -> ResolvedAgent {
        Self::resolve_agent_with_ceiling(self, agent, ceiling)
    }

    fn hook_context<'a>(&self, runtime: &'a TaskRuntime) -> Box<dyn HookContext + 'a> {
        Box::new(self.build_tool_context(runtime, ToolContextOptions::default()))
    }
}

impl ToolExtensionPort for ExtensionRegistry {
    fn resolve_agent(&self, agent: &AgentState) -> ResolvedAgent {
        Self::resolve_agent(self, agent)
    }

    fn resolve_agent_with_ceiling(
        &self,
        agent: &AgentState,
        ceiling: Option<&AgentCeiling>,
    ) -> ResolvedAgent {
        Self::resolve_agent_with_ceiling(self, agent, ceiling)
    }

    fn tool_context<'a>(
        &self,
        runtime: &'a TaskRuntime,
        options: ToolContextOptions,
    ) -> Box<dyn ToolWrapContext + 'a> {
        Box::new(self.build_tool_context(runtime, options))
    }

    fn commit_sleep_with_batch<'a>(
        &'a self,
        runtime: &'a TaskRuntime,
        batch: ExtensionCommitBatch,
        next_state: NextTaskState,
        conversation_id: ConversationId,
        task_id: TaskId,
    ) -> BoxFuture<'a, Result<(), SessionError>> {
        let hooks = self.all_hooks();
        let registry = self.task_registry.clone();
        let settings = self.settings.clone();
        Box::pin(async move {
            execute_gate_sleep_with_batch(
                runtime,
                &registry,
                hooks,
                &settings,
                batch,
                next_state,
                GateSleepSlotTarget {
                    cid: conversation_id,
                    tid: task_id,
                },
            )
            .await
        })
    }
}
