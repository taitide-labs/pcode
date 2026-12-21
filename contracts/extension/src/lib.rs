//! Runtime-free versioned extension contract (`ADR-0004`) with zero dependency on `backend/*`.

mod traits;
mod types;

pub use pcode_contracts_core::{
    BoxFuture, ContractError, ConversationId, DocumentAddress, DocumentScopeKey, EntryId,
    JoinPolicy, SignalKey, SignalMigrateFn, SignalSpec, SignalState, SignalValidateFn,
    SubmissionId, TaskId, TaskOutcome, TaskOutcomeError, WakeReason,
};
pub use traits::{
    ExtensionBundle, ExtensionHooks, ExtensionTaskHandler, ExtensionTaskRuntime, HookContext,
    PromptSectionHandler, ToolExecutionContext, ToolHandler,
};
pub use types::{
    AfterToolDecision, AfterToolInput, AfterToolsDecision, BeforeToolDecision, ExtensionMetadata,
    ExtensionTaskStep, HookTaskRequest, PromptInput, ReplayPolicy, ToolControl, ToolDescriptor,
    ToolExecutionOutput, ToolPark, YieldHookDecision,
};
