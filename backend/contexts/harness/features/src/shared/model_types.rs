use pcode_contracts_core::{BoxFuture, ConversationId, TaskId, WakeReason};
use pcode_delta::{JsonObject, JsonValue};
use pcode_durable_engine::{DurableEvent, DurableEventSink};
use pcode_extension::{
    AgentSnapshot, ExtensionError, ExtensionHooks, ExtensionNamespace, HarnessReport,
    ParentCallRef, PromptSectionHandler, ReportKind, ToolDescriptor, ToolExecutionOutput,
    ToolHandler, ToolOutputLimits, ToolSubjectOutcome, ToolWrapContext, WrappedToolChain,
};
use pcode_harness_public::AgentState;
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use crate::automations::tool_call::{CompiledJsonSchema, ToolArgumentError};

pub use pcode_model::{
    DeferredHandle, DeferredPollOutcome, ModelCallOptions, ModelCost, ModelInfo,
    ModelProviderError, ModelProviderErrorKind, ModelRef, ModelRequest, ModelResponse,
    ModelStreamEvent, ModelStreamSink, ModelToolDeclaration, ModelUsage, PayloadTransformFn,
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

#[derive(Debug, Clone)]
pub struct ReporterDurableEventSink(Reporter);

impl ReporterDurableEventSink {
    #[must_use]
    pub const fn new(reporter: Reporter) -> Self {
        Self(reporter)
    }
}

impl DurableEventSink for ReporterDurableEventSink {
    fn emit(&self, event: DurableEvent) {
        match event {
            DurableEvent::MigrationFailed {
                task_id,
                task_kind,
                from_version,
                to_version,
                detail,
            } => self.0.emit(HarnessReport {
                kind: ReportKind::MigrationFailed,
                message: format!(
                    "task `{task_kind}` migration v{from_version}->v{to_version} failed: {detail}"
                ),
                conversation_id: None,
                task_id: Some(task_id),
                extension: None,
            }),
            DurableEvent::TaskOutdated {
                task_id,
                task_kind,
                task_version,
                handler_version,
            } => self.0.emit(HarnessReport {
                kind: ReportKind::TaskOutdated,
                message: format!(
                    "task `{task_kind}` version {task_version} is newer than handler version {handler_version}"
                ),
                conversation_id: None,
                task_id: Some(task_id),
                extension: None,
            }),
            DurableEvent::StorageFailed { operation, detail } => self.0.emit(HarnessReport {
                kind: ReportKind::StorageFailed,
                message: format!("storage operation `{operation}` failed: {detail}"),
                conversation_id: None,
                task_id: None,
                extension: None,
            }),
            _ => {}
        }
    }
}

#[derive(Clone)]
pub struct ResolvedTool {
    chain: WrappedToolChain,
    descriptor: ToolDescriptor,
    parameters_validator: CompiledJsonSchema,
    structured_output_validator: Option<CompiledJsonSchema>,
}

impl ResolvedTool {
    pub fn try_new(chain: WrappedToolChain) -> Result<Self, ToolArgumentError> {
        let descriptor = chain.descriptor();
        let parameters_validator = CompiledJsonSchema::compile(&descriptor.parameters_schema)?;
        let structured_output_validator = descriptor
            .structured_output_schema
            .as_ref()
            .map(CompiledJsonSchema::compile)
            .transpose()?;
        Ok(Self {
            chain,
            descriptor,
            parameters_validator,
            structured_output_validator,
        })
    }

    pub fn from_handler(handler: Arc<dyn ToolHandler>) -> Result<Self, ToolArgumentError> {
        Self::try_new(WrappedToolChain::new(handler))
    }

    #[must_use]
    pub const fn with_precompiled(
        chain: WrappedToolChain,
        descriptor: ToolDescriptor,
        parameters_validator: CompiledJsonSchema,
        structured_output_validator: Option<CompiledJsonSchema>,
    ) -> Self {
        Self {
            chain,
            descriptor,
            parameters_validator,
            structured_output_validator,
        }
    }

    #[must_use]
    pub const fn chain(&self) -> &WrappedToolChain {
        &self.chain
    }

    #[must_use]
    pub const fn descriptor(&self) -> &ToolDescriptor {
        &self.descriptor
    }

    #[must_use]
    pub const fn parameters_validator(&self) -> &Arc<jsonschema::Validator> {
        self.parameters_validator.as_arc()
    }

    #[must_use]
    pub fn structured_output_validator(&self) -> Option<&Arc<jsonschema::Validator>> {
        self.structured_output_validator
            .as_ref()
            .map(CompiledJsonSchema::as_arc)
    }

    #[must_use]
    pub fn prepare_arguments(&self, raw: JsonObject) -> JsonObject {
        self.chain.prepare_arguments(raw)
    }

    pub fn validate_arguments(&self, args: &JsonObject) -> Result<(), ToolArgumentError> {
        self.parameters_validator.validate_arguments(args)
    }

    pub fn validate_structured_output(&self, value: &JsonValue) -> Result<(), ToolArgumentError> {
        match self.structured_output_validator {
            Some(ref validator) => validator.validate_value(value),
            None => Ok(()),
        }
    }

    pub fn execute<'a>(
        &'a self,
        arguments: &'a JsonObject,
        ctx: &'a dyn ToolWrapContext,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        self.chain.execute(arguments, ctx)
    }

    pub fn cancel<'a>(
        &'a self,
        arguments: &'a JsonObject,
        ctx: &'a dyn ToolWrapContext,
    ) -> BoxFuture<'a, Result<(), ExtensionError>> {
        self.chain.cancel(arguments, ctx)
    }

    #[must_use]
    pub fn subject(
        &self,
        arguments: &JsonObject,
        outcome: Option<&ToolSubjectOutcome>,
    ) -> Option<JsonObject> {
        self.chain.subject(arguments, outcome)
    }
}

impl fmt::Debug for ResolvedTool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ResolvedTool")
            .field("name", &self.descriptor.name)
            .field(
                "has_structured_output_validator",
                &self.structured_output_validator.is_some(),
            )
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Default)]
pub struct OrderedTools {
    entries: Vec<(String, Arc<ResolvedTool>)>,
}

impl OrderedTools {
    #[must_use]
    pub const fn new() -> Self {
        Self {
            entries: Vec::new(),
        }
    }

    pub fn insert(&mut self, name: String, tool: Arc<ResolvedTool>) {
        if let Some((_, existing)) = self.entries.iter_mut().find(|(k, _)| k == &name) {
            *existing = tool;
        } else {
            self.entries.push((name, tool));
        }
    }

    #[must_use]
    pub fn get(&self, name: &str) -> Option<&Arc<ResolvedTool>> {
        self.entries.iter().find(|(k, _)| k == name).map(|(_, v)| v)
    }

    pub fn keys(&self) -> impl Iterator<Item = &String> {
        self.entries.iter().map(|(k, _)| k)
    }

    pub fn values(&self) -> impl Iterator<Item = &Arc<ResolvedTool>> {
        self.entries.iter().map(|(_, v)| v)
    }

    pub fn iter(&self) -> impl Iterator<Item = (&String, &Arc<ResolvedTool>)> {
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
pub struct OrderedDescriptors {
    entries: Vec<ToolDescriptor>,
}

impl OrderedDescriptors {
    #[must_use]
    pub const fn new() -> Self {
        Self {
            entries: Vec::new(),
        }
    }

    pub fn insert(&mut self, descriptor: ToolDescriptor) {
        if let Some(existing) = self.entries.iter_mut().find(|d| d.name == descriptor.name) {
            *existing = descriptor;
        } else {
            self.entries.push(descriptor);
        }
    }

    #[must_use]
    pub fn contains(&self, name: &str) -> bool {
        self.entries.iter().any(|d| d.name == name)
    }

    #[must_use]
    pub fn get(&self, name: &str) -> Option<&ToolDescriptor> {
        self.entries.iter().find(|d| d.name == name)
    }

    pub fn iter(&self) -> std::slice::Iter<'_, ToolDescriptor> {
        self.entries.iter()
    }

    #[must_use]
    pub fn as_slice(&self) -> &[ToolDescriptor] {
        &self.entries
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

impl<'a> IntoIterator for &'a OrderedDescriptors {
    type Item = &'a ToolDescriptor;
    type IntoIter = std::slice::Iter<'a, ToolDescriptor>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

impl fmt::Debug for OrderedDescriptors {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let names: Vec<&str> = self.entries.iter().map(|d| d.name.as_str()).collect();
        f.debug_struct("OrderedDescriptors")
            .field("names", &names)
            .finish()
    }
}

#[derive(Clone, Default)]
pub struct ResolvedAgent {
    pub generation: u64,
    pub tools: OrderedTools,
    pub callable: OrderedTools,
    pub deferred: OrderedDescriptors,
    pub namespaces: BTreeMap<String, ExtensionNamespace>,
    pub sections: Vec<Arc<dyn PromptSectionHandler>>,
    pub hooks: Vec<Arc<dyn ExtensionHooks>>,
    pub hook_extensions: Vec<String>,
}

impl ResolvedAgent {
    #[must_use]
    pub fn to_agent_snapshot(
        &self,
        agent: &AgentState,
        effective_model: Option<ModelRef>,
    ) -> AgentSnapshot {
        let offered_tools = self
            .tools
            .values()
            .map(|t| t.descriptor().clone())
            .collect();
        let callable_tools = self
            .callable
            .values()
            .map(|t| t.descriptor().clone())
            .collect();
        let deferred_tools = self.deferred.as_slice().to_vec();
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
            .field("namespace_count", &self.namespaces.len())
            .field("section_count", &self.sections.len())
            .field("hook_count", &self.hooks.len())
            .field("hook_extensions", &self.hook_extensions)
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
    pub is_root_conversation: Option<bool>,
}
