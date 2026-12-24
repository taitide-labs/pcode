use pcode_contracts_core::{
    AbortScope, BoxFuture, CancelToken, ConversationId, DocumentAddress, EntryId, EntryPageQuery,
    EntryRecord, Page, SignalSpec, SignalState, SubmissionId, TaskId, TaskOutcome, TaskRecord,
    WakeReason,
};
use pcode_delta::{JsonObject, JsonValue};
use pcode_model::ModelRouter;
use std::fmt;
use std::sync::Arc;

use crate::{
    AgentPatch, AgentSnapshot, ExtensionCommitBatch, ExtensionCommitReceipt, ExtensionError,
    ExtensionSubmitDraft, HookContext, NestedToolOutcome, NestedToolRequest, OutputSkip,
    OutputWindow, ParkTicket, RetainedOutput, ToolDescriptor, ToolDiagnostic, ToolExecutionOutput,
    ToolHandler, ToolPark, ToolSubjectOutcome, ToolWrapContext,
};

/// Leaf execution context granted exclusively to a [`ToolHandler`] during [`ToolHandler::execute`].
///
/// Wrappers receive `&dyn ToolWrapContext` and cannot construct [`ToolExecutionContext`], ensuring
/// [`ParkTicket`] tokens can only be minted by a leaf tool handler.
pub struct ToolExecutionContext<'a> {
    inner: &'a dyn ToolWrapContext,
}

impl<'a> ToolExecutionContext<'a> {
    pub(crate) const fn new(inner: &'a dyn ToolWrapContext) -> Self {
        Self { inner }
    }

    /// Mints an unforgeable [`ParkTicket`] authorizing [`ToolExecutionOutput::Park`].
    #[must_use]
    pub const fn park(&self, park: ToolPark) -> ParkTicket {
        ParkTicket::new(park)
    }
}

impl fmt::Debug for ToolExecutionContext<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ToolExecutionContext")
            .field("conversation_id", &self.inner.conversation_id())
            .field("task_id", &self.inner.task_id())
            .field("call_id", &self.inner.call_id())
            .finish_non_exhaustive()
    }
}

impl HookContext for ToolExecutionContext<'_> {
    fn conversation_id(&self) -> ConversationId {
        self.inner.conversation_id()
    }

    fn task_id(&self) -> TaskId {
        self.inner.task_id()
    }

    fn now_ms(&self) -> u64 {
        self.inner.now_ms()
    }

    fn cancel_token(&self) -> CancelToken {
        self.inner.cancel_token()
    }

    fn is_cancelled(&self) -> bool {
        self.inner.is_cancelled()
    }

    fn read_signal<'a>(
        &'a self,
        spec: &'a SignalSpec,
        key: &'a str,
    ) -> BoxFuture<'a, Result<Option<SignalState>, ExtensionError>> {
        self.inner.read_signal(spec, key)
    }

    fn memo_put<'a>(
        &'a self,
        name: &'a str,
        candidate: JsonValue,
    ) -> BoxFuture<'a, Result<JsonValue, ExtensionError>> {
        self.inner.memo_put(name, candidate)
    }

    fn snapshot_doc<'a>(
        &'a self,
        address: &'a DocumentAddress,
    ) -> BoxFuture<'a, Result<Option<Arc<JsonObject>>, ExtensionError>> {
        self.inner.snapshot_doc(address)
    }

    fn get_entry(
        &self,
        entry_id: EntryId,
    ) -> BoxFuture<'_, Result<Option<EntryRecord>, ExtensionError>> {
        self.inner.get_entry(entry_id)
    }

    fn list_entries<'a>(
        &'a self,
        query: &'a EntryPageQuery,
    ) -> BoxFuture<'a, Result<Page<EntryRecord>, ExtensionError>> {
        self.inner.list_entries(query)
    }

    fn agent_snapshot(&self) -> BoxFuture<'_, Result<AgentSnapshot, ExtensionError>> {
        self.inner.agent_snapshot()
    }

    fn models(&self) -> Option<ModelRouter> {
        self.inner.models()
    }
}

impl ToolWrapContext for ToolExecutionContext<'_> {
    fn call_id(&self) -> &str {
        self.inner.call_id()
    }

    fn wake(&self) -> Option<&WakeReason> {
        self.inner.wake()
    }

    fn checkpoint(&self) -> Option<&JsonValue> {
        self.inner.checkpoint()
    }

    fn output_window(&self) -> Option<OutputWindow> {
        self.inner.output_window()
    }

    fn report_output(
        &self,
        chunk: String,
        skipped: Option<OutputSkip>,
    ) -> BoxFuture<'_, Result<(), ExtensionError>> {
        self.inner.report_output(chunk, skipped)
    }

    fn retained_output(&self) -> RetainedOutput {
        self.inner.retained_output()
    }

    fn report_details(&self, value: JsonValue) -> BoxFuture<'_, Result<(), ExtensionError>> {
        self.inner.report_details(value)
    }

    fn record_diagnostic(
        &self,
        diagnostic: ToolDiagnostic,
    ) -> BoxFuture<'_, Result<(), ExtensionError>> {
        self.inner.record_diagnostic(diagnostic)
    }

    fn commit_batch(
        &self,
        batch: ExtensionCommitBatch,
    ) -> BoxFuture<'_, Result<ExtensionCommitReceipt, ExtensionError>> {
        self.inner.commit_batch(batch)
    }

    fn create_owned_conversation(
        &self,
        agent_patch: Option<AgentPatch>,
    ) -> BoxFuture<'_, Result<ConversationId, ExtensionError>> {
        self.inner.create_owned_conversation(agent_patch)
    }

    fn submit(
        &self,
        conversation_id: ConversationId,
        draft: ExtensionSubmitDraft,
    ) -> BoxFuture<'_, Result<SubmissionId, ExtensionError>> {
        self.inner.submit(conversation_id, draft)
    }

    fn abort_conversation(
        &self,
        conversation_id: ConversationId,
        scope: AbortScope,
    ) -> BoxFuture<'_, Result<(), ExtensionError>> {
        self.inner.abort_conversation(conversation_id, scope)
    }

    fn wait_for_idle(
        &self,
        conversation_id: ConversationId,
    ) -> BoxFuture<'_, Result<(), ExtensionError>> {
        self.inner.wait_for_idle(conversation_id)
    }

    fn configure_agent(
        &self,
        conversation_id: ConversationId,
        patch: AgentPatch,
    ) -> BoxFuture<'_, Result<(), ExtensionError>> {
        self.inner.configure_agent(conversation_id, patch)
    }

    fn conversation_entries<'a>(
        &'a self,
        conversation_id: ConversationId,
        query: &'a EntryPageQuery,
    ) -> BoxFuture<'a, Result<Page<EntryRecord>, ExtensionError>> {
        self.inner.conversation_entries(conversation_id, query)
    }

    fn get_task(
        &self,
        task_id: TaskId,
    ) -> BoxFuture<'_, Result<Option<TaskRecord>, ExtensionError>> {
        self.inner.get_task(task_id)
    }

    fn wait_for_task(&self, task_id: TaskId) -> BoxFuture<'_, Result<TaskOutcome, ExtensionError>> {
        self.inner.wait_for_task(task_id)
    }

    fn task_outcomes<'a>(
        &'a self,
        ids: &'a [TaskId],
    ) -> BoxFuture<'a, Result<Vec<TaskOutcome>, ExtensionError>> {
        self.inner.task_outcomes(ids)
    }

    fn execute_tool(
        &self,
        req: NestedToolRequest,
    ) -> BoxFuture<'_, Result<NestedToolOutcome, ExtensionError>> {
        self.inner.execute_tool(req)
    }
}

/// Continuation handle passed into a [`ToolWrapper`] representing the remaining wrapper chain
/// and leaf [`ToolHandler`].
pub trait NextTool: Send + Sync {
    fn descriptor(&self) -> ToolDescriptor;

    fn prepare_arguments(&self, raw: JsonObject) -> JsonObject;

    fn execute<'a>(
        &'a self,
        arguments: &'a JsonObject,
        ctx: &'a dyn ToolWrapContext,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>>;

    fn cancel<'a>(
        &'a self,
        arguments: &'a JsonObject,
        ctx: &'a dyn ToolWrapContext,
    ) -> BoxFuture<'a, Result<(), ExtensionError>>;

    fn subject(
        &self,
        arguments: &JsonObject,
        outcome: Option<&ToolSubjectOutcome>,
    ) -> Option<JsonObject>;
}

/// Middleware layer decorating a [`ToolHandler`] without gaining authority to forge
/// [`ParkTicket`] tokens.
pub trait ToolWrapper: Send + Sync {
    fn descriptor(&self, inner: &ToolDescriptor) -> ToolDescriptor {
        inner.clone()
    }

    fn prepare_arguments(&self, raw: JsonObject, next: &dyn NextTool) -> JsonObject {
        next.prepare_arguments(raw)
    }

    fn execute<'a>(
        &'a self,
        arguments: &'a JsonObject,
        ctx: &'a dyn ToolWrapContext,
        next: &'a dyn NextTool,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        next.execute(arguments, ctx)
    }

    fn cancel<'a>(
        &'a self,
        arguments: &'a JsonObject,
        ctx: &'a dyn ToolWrapContext,
        next: &'a dyn NextTool,
    ) -> BoxFuture<'a, Result<(), ExtensionError>> {
        next.cancel(arguments, ctx)
    }

    fn subject(
        &self,
        arguments: &JsonObject,
        outcome: Option<&ToolSubjectOutcome>,
        next: &dyn NextTool,
    ) -> Option<JsonObject> {
        next.subject(arguments, outcome)
    }
}

struct ChainNode<'a> {
    inner: &'a dyn ToolHandler,
    wrappers: &'a [Arc<dyn ToolWrapper>],
}

impl NextTool for ChainNode<'_> {
    fn descriptor(&self) -> ToolDescriptor {
        resolve_tool_descriptor(self.inner, self.wrappers)
    }

    fn prepare_arguments(&self, raw: JsonObject) -> JsonObject {
        match self.wrappers.split_last() {
            Some((outer, rest)) => {
                let next = ChainNode {
                    inner: self.inner,
                    wrappers: rest,
                };
                outer.prepare_arguments(raw, &next)
            }
            None => self.inner.prepare_arguments(raw),
        }
    }

    fn execute<'a>(
        &'a self,
        arguments: &'a JsonObject,
        ctx: &'a dyn ToolWrapContext,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        match self.wrappers.split_last() {
            Some((outer, rest)) => Box::pin(async move {
                let next = ChainNode {
                    inner: self.inner,
                    wrappers: rest,
                };
                outer.execute(arguments, ctx, &next).await
            }),
            None => Box::pin(async move {
                let exec_ctx = ToolExecutionContext::new(ctx);
                self.inner.execute(arguments, &exec_ctx).await
            }),
        }
    }

    fn cancel<'a>(
        &'a self,
        arguments: &'a JsonObject,
        ctx: &'a dyn ToolWrapContext,
    ) -> BoxFuture<'a, Result<(), ExtensionError>> {
        match self.wrappers.split_last() {
            Some((outer, rest)) => Box::pin(async move {
                let next = ChainNode {
                    inner: self.inner,
                    wrappers: rest,
                };
                outer.cancel(arguments, ctx, &next).await
            }),
            None => self.inner.cancel(arguments, ctx),
        }
    }

    fn subject(
        &self,
        arguments: &JsonObject,
        outcome: Option<&ToolSubjectOutcome>,
    ) -> Option<JsonObject> {
        match self.wrappers.split_last() {
            Some((outer, rest)) => {
                let next = ChainNode {
                    inner: self.inner,
                    wrappers: rest,
                };
                outer.subject(arguments, outcome, &next)
            }
            None => self.inner.subject(arguments, outcome),
        }
    }
}

/// Resolves the effective [`ToolDescriptor`] by folding `wrappers` from innermost to outermost
/// over `inner.descriptor()`.
#[must_use]
pub fn resolve_tool_descriptor(
    inner: &dyn ToolHandler,
    wrappers: &[Arc<dyn ToolWrapper>],
) -> ToolDescriptor {
    wrappers
        .iter()
        .fold(inner.descriptor(), |descriptor, wrapper| {
            wrapper.descriptor(&descriptor)
        })
}

/// Runs `prepare_arguments` through `wrappers` (outermost to innermost) down to `inner`.
#[must_use]
pub fn prepare_tool_arguments_chain(
    inner: &dyn ToolHandler,
    wrappers: &[Arc<dyn ToolWrapper>],
    raw: JsonObject,
) -> JsonObject {
    ChainNode { inner, wrappers }.prepare_arguments(raw)
}

/// Executes a tool chain from outermost [`ToolWrapper`] down to the leaf [`ToolHandler`],
/// minting [`ToolExecutionContext`] only at the leaf boundary.
pub fn execute_tool_chain<'a>(
    inner: &'a dyn ToolHandler,
    wrappers: &'a [Arc<dyn ToolWrapper>],
    arguments: &'a JsonObject,
    ctx: &'a dyn ToolWrapContext,
) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
    Box::pin(async move {
        let node = ChainNode { inner, wrappers };
        node.execute(arguments, ctx).await
    })
}

/// Cancels a tool chain from outermost [`ToolWrapper`] down to the leaf [`ToolHandler`].
pub fn cancel_tool_chain<'a>(
    inner: &'a dyn ToolHandler,
    wrappers: &'a [Arc<dyn ToolWrapper>],
    arguments: &'a JsonObject,
    ctx: &'a dyn ToolWrapContext,
) -> BoxFuture<'a, Result<(), ExtensionError>> {
    Box::pin(async move {
        let node = ChainNode { inner, wrappers };
        node.cancel(arguments, ctx).await
    })
}

/// Computes the tool subject through `wrappers` (outermost to innermost) down to `inner`.
#[must_use]
pub fn tool_subject_chain(
    inner: &dyn ToolHandler,
    wrappers: &[Arc<dyn ToolWrapper>],
    arguments: &JsonObject,
    outcome: Option<&ToolSubjectOutcome>,
) -> Option<JsonObject> {
    ChainNode { inner, wrappers }.subject(arguments, outcome)
}

/// Composed leaf [`ToolHandler`] plus zero or more [`ToolWrapper`] layers ordered from innermost
/// to outermost.
#[derive(Clone)]
pub struct WrappedToolChain {
    inner: Arc<dyn ToolHandler>,
    wrappers: Vec<Arc<dyn ToolWrapper>>,
}

impl WrappedToolChain {
    /// Creates an unwrapped chain around a leaf [`ToolHandler`].
    #[must_use]
    pub fn new(inner: Arc<dyn ToolHandler>) -> Self {
        Self {
            inner,
            wrappers: Vec::new(),
        }
    }

    /// Creates a chain from a leaf [`ToolHandler`] and wrappers ordered innermost to outermost.
    #[must_use]
    pub fn with_wrappers(inner: Arc<dyn ToolHandler>, wrappers: Vec<Arc<dyn ToolWrapper>>) -> Self {
        Self { inner, wrappers }
    }

    /// Pushes a new outermost [`ToolWrapper`] onto the chain.
    pub fn wrap(&mut self, wrapper: Arc<dyn ToolWrapper>) {
        self.wrappers.push(wrapper);
    }

    /// Returns the leaf [`ToolHandler`].
    #[must_use]
    pub const fn inner(&self) -> &Arc<dyn ToolHandler> {
        &self.inner
    }

    /// Returns the ordered wrapper slice from innermost to outermost.
    #[must_use]
    pub fn wrappers(&self) -> &[Arc<dyn ToolWrapper>] {
        &self.wrappers
    }

    /// Computes the composed [`ToolDescriptor`].
    #[must_use]
    pub fn descriptor(&self) -> ToolDescriptor {
        resolve_tool_descriptor(self.inner.as_ref(), &self.wrappers)
    }

    /// Prepares raw arguments through the wrapper chain and leaf tool.
    #[must_use]
    pub fn prepare_arguments(&self, raw: JsonObject) -> JsonObject {
        prepare_tool_arguments_chain(self.inner.as_ref(), &self.wrappers, raw)
    }

    /// Executes the wrapper chain and leaf tool.
    pub fn execute<'a>(
        &'a self,
        arguments: &'a JsonObject,
        ctx: &'a dyn ToolWrapContext,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        execute_tool_chain(self.inner.as_ref(), &self.wrappers, arguments, ctx)
    }

    /// Cancels the wrapper chain and leaf tool.
    pub fn cancel<'a>(
        &'a self,
        arguments: &'a JsonObject,
        ctx: &'a dyn ToolWrapContext,
    ) -> BoxFuture<'a, Result<(), ExtensionError>> {
        cancel_tool_chain(self.inner.as_ref(), &self.wrappers, arguments, ctx)
    }

    /// Computes the tool subject through the wrapper chain and leaf tool.
    #[must_use]
    pub fn subject(
        &self,
        arguments: &JsonObject,
        outcome: Option<&ToolSubjectOutcome>,
    ) -> Option<JsonObject> {
        tool_subject_chain(self.inner.as_ref(), &self.wrappers, arguments, outcome)
    }
}

impl NextTool for WrappedToolChain {
    fn descriptor(&self) -> ToolDescriptor {
        Self::descriptor(self)
    }

    fn prepare_arguments(&self, raw: JsonObject) -> JsonObject {
        Self::prepare_arguments(self, raw)
    }

    fn execute<'a>(
        &'a self,
        arguments: &'a JsonObject,
        ctx: &'a dyn ToolWrapContext,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        Self::execute(self, arguments, ctx)
    }

    fn cancel<'a>(
        &'a self,
        arguments: &'a JsonObject,
        ctx: &'a dyn ToolWrapContext,
    ) -> BoxFuture<'a, Result<(), ExtensionError>> {
        Self::cancel(self, arguments, ctx)
    }

    fn subject(
        &self,
        arguments: &JsonObject,
        outcome: Option<&ToolSubjectOutcome>,
    ) -> Option<JsonObject> {
        Self::subject(self, arguments, outcome)
    }
}

impl fmt::Debug for WrappedToolChain {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WrappedToolChain")
            .field("tool", &self.descriptor().name)
            .field("wrapper_count", &self.wrappers.len())
            .finish_non_exhaustive()
    }
}
