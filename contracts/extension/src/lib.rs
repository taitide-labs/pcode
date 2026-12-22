//! Pure versioned Extension Contract for zero-intrusion Harness extensions (`ADR-0004`).

mod traits;
mod types;

pub use pcode_contracts_core::{
    BoxFuture, ConversationId, DocumentAddress, DocumentScopeKey, EntryId, JoinPolicy, SignalKey,
    SignalSpec, SignalState, SubmissionId, TaskId, TaskOutcome, TaskOutcomeError, WakeReason,
};
pub use traits::{
    ExtensionBundle, ExtensionHooks, ExtensionTaskHandler, ExtensionTaskRuntime, HookContext,
    PromptSectionHandler, ToolExecutionContext, ToolHandler,
};
pub use types::{
    AfterToolDecision, AfterToolInput, AfterToolsDecision, BeforeCompactDecision,
    BeforeCompactInput, BeforeToolDecision, ExtensionMetadata, ExtensionNamespace,
    ExtensionTaskStep, HarnessReport, HookTaskRequest, NestedToolExecutionResult,
    NestedToolOutcome, NestedToolRequest, PromptInput, ReplayPolicy, ReportKind, RunEndKind,
    RunEndSummary, ToolCaller, ToolControl, ToolDescriptor, ToolExecutionOutput, ToolPark,
    YieldHookDecision,
};
