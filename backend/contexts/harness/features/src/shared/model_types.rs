use pcode_contracts_core::{ConversationId, TaskId, WakeReason};
use pcode_delta::JsonValue;
use pcode_extension::{
    AgentSnapshot, ExtensionHooks, ExtensionNamespace, HarnessReport, ParentCallRef,
    PromptSectionHandler, ReportKind, ToolDescriptor, ToolHandler, ToolOutputLimits,
};
use pcode_harness_public::AgentState;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;

pub use pcode_model::{
    DeferredHandle, DeferredPollOutcome, ModelCallOptions, ModelCost, ModelInfo,
    ModelProviderError, ModelRef, ModelRequest, ModelResponse, ModelStreamEvent, ModelStreamSink,
    ModelToolDeclaration, ModelUsage, PayloadTransformFn,
};

pub type ReportSinkFn = Arc<dyn Fn(HarnessReport) + Send + Sync>;

#[derive(Clone, Default)]
pub struct Reporter {
    sink: Option<ReportSinkFn>,
}

impl Reporter {
    #[must_use]
    pub const fn new(sink: Option<ReportSinkFn>) -> Self {
        Self { sink }
    }

    #[must_use]
    pub const fn noop() -> Self {
        Self { sink: None }
    }

    pub fn emit(&self, report: HarnessReport) {
        if let Some(ref sink) = self.sink {
            sink(report);
        }
    }

    pub fn emit_extension_error(
        &self,
        conversation_id: Option<ConversationId>,
        task_id: Option<TaskId>,
        extension: Option<String>,
        message: impl Into<String>,
    ) {
        self.emit(HarnessReport {
            kind: ReportKind::ExtensionError,
            message: message.into(),
            conversation_id,
            task_id,
            extension,
        });
    }

    pub fn emit_task_error(
        &self,
        conversation_id: Option<ConversationId>,
        task_id: Option<TaskId>,
        extension: Option<String>,
        message: impl Into<String>,
    ) {
        self.emit(HarnessReport {
            kind: ReportKind::TaskError,
            message: message.into(),
            conversation_id,
            task_id,
            extension,
        });
    }

    pub fn emit_host_error(
        &self,
        conversation_id: Option<ConversationId>,
        task_id: Option<TaskId>,
        message: impl Into<String>,
    ) {
        self.emit(HarnessReport {
            kind: ReportKind::HostError,
            message: message.into(),
            conversation_id,
            task_id,
            extension: None,
        });
    }

    pub fn emit_listener_error(
        &self,
        conversation_id: Option<ConversationId>,
        message: impl Into<String>,
    ) {
        self.emit(HarnessReport {
            kind: ReportKind::ListenerError,
            message: message.into(),
            conversation_id,
            task_id: None,
            extension: None,
        });
    }

    pub fn emit_task_faulted(
        &self,
        conversation_id: Option<ConversationId>,
        task_id: Option<TaskId>,
        message: impl Into<String>,
    ) {
        self.emit(HarnessReport {
            kind: ReportKind::TaskFaulted,
            message: message.into(),
            conversation_id,
            task_id,
            extension: None,
        });
    }
}

impl fmt::Debug for Reporter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Reporter")
            .field("has_sink", &self.sink.is_some())
            .finish()
    }
}

#[derive(Clone, Default)]
pub struct OrderedTools {
    entries: Vec<(String, Arc<dyn ToolHandler>)>,
}

impl OrderedTools {
    #[must_use]
    pub const fn new() -> Self {
        Self {
            entries: Vec::new(),
        }
    }

    pub fn insert(&mut self, name: String, tool: Arc<dyn ToolHandler>) {
        if let Some((_, existing)) = self.entries.iter_mut().find(|(k, _)| k == &name) {
            *existing = tool;
        } else {
            self.entries.push((name, tool));
        }
    }

    #[must_use]
    pub fn get(&self, name: &str) -> Option<&Arc<dyn ToolHandler>> {
        self.entries.iter().find(|(k, _)| k == name).map(|(_, v)| v)
    }

    pub fn keys(&self) -> impl Iterator<Item = &String> {
        self.entries.iter().map(|(k, _)| k)
    }

    pub fn values(&self) -> impl Iterator<Item = &Arc<dyn ToolHandler>> {
        self.entries.iter().map(|(_, v)| v)
    }

    pub fn iter(&self) -> impl Iterator<Item = (&String, &Arc<dyn ToolHandler>)> {
        self.entries.iter().map(|(k, v)| (k, v))
    }

    #[must_use]
    pub const fn len(&self) -> usize {
        self.entries.len()
    }

    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

impl fmt::Debug for OrderedTools {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let names: Vec<&str> = self.entries.iter().map(|(k, _)| k.as_str()).collect();
        f.debug_struct("OrderedTools")
            .field("names", &names)
            .finish()
    }
}

#[derive(Clone, Default)]
pub struct ResolvedAgent {
    pub generation: u64,
    pub tools: OrderedTools,
    pub callable: BTreeMap<String, Arc<dyn ToolHandler>>,
    pub deferred: BTreeSet<String>,
    pub deferred_descriptors: BTreeMap<String, ToolDescriptor>,
    pub namespaces: BTreeMap<String, ExtensionNamespace>,
    pub sections: Vec<Arc<dyn PromptSectionHandler>>,
    pub hooks: Vec<Arc<dyn ExtensionHooks>>,
}

impl ResolvedAgent {
    #[must_use]
    pub fn to_agent_snapshot(
        &self,
        agent: &AgentState,
        effective_model: Option<ModelRef>,
    ) -> AgentSnapshot {
        let offered_tools = self.tools.values().map(|t| t.descriptor()).collect();
        let callable_tools = self.callable.values().map(|t| t.descriptor()).collect();
        let deferred_tools = self
            .deferred
            .iter()
            .filter_map(|name| {
                self.deferred_descriptors
                    .get(name)
                    .cloned()
                    .or_else(|| self.callable.get(name).map(|t| t.descriptor()))
            })
            .collect();
        let namespaces = self.namespaces.values().cloned().collect();
        AgentSnapshot {
            model: effective_model.or_else(|| agent.model.clone()),
            cwd: agent.cwd.clone(),
            offered_tools,
            callable_tools,
            deferred_tools,
            namespaces,
        }
    }
}

impl fmt::Debug for ResolvedAgent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ResolvedAgent")
            .field("generation", &self.generation)
            .field("tool_count", &self.tools.len())
            .field("callable_count", &self.callable.len())
            .field("deferred_count", &self.deferred.len())
            .field(
                "deferred_descriptor_count",
                &self.deferred_descriptors.len(),
            )
            .field("namespace_count", &self.namespaces.len())
            .field("section_count", &self.sections.len())
            .field("hook_count", &self.hooks.len())
            .finish()
    }
}

#[derive(Debug, Clone, Default)]
pub struct ToolContextOptions {
    pub call_id: String,
    pub wake: Option<WakeReason>,
    pub checkpoint: Option<JsonValue>,
    pub caller_is_unsafe: bool,
    pub allow_nested_tools: bool,
    pub parent: Option<ParentCallRef>,
    pub output_limits: Option<ToolOutputLimits>,
    pub progress: Option<bool>,
}
