//! Versioned zero-I/O extension contract isolating external tools, prompt sections,
//! lifecycle hooks, declarative commit batches, and custom durable tasks from the kernel.

#![deny(clippy::exhaustive_enums)]

mod agent;
mod batch;
mod error;
mod traits;
mod types;
mod wrapper;

pub use agent::{
    AgentPatch, AgentState, CompactionOverride, CompactionSettings, FieldPatch,
    ResolvedCompactionPolicy, SamplingTemperature,
};
pub use batch::{
    BatchConversationTarget, DocumentPolicy, ExtensionCommitBatch, ExtensionCommitReceipt,
    ExtensionSubmitDraft, ExtensionWriteOp, LocalConvRef,
};
pub use error::ExtensionError;
pub use pcode_contracts_core::{
    AbortReason, AbortScope, BoxFuture, CancelToken, CompactString, ContextEdit, ConversationId,
    ConversationOwner, ConversationOwnership, ConversationParent, ConversationRecord, Cursor,
    DocumentAddress, DocumentScopeKey, EntryDraft, EntryHead, EntryId, EntryPageQuery, EntryRecord,
    JoinPolicy, OnAbortPolicy, Page, ScanOrder, SelectionFilter, SignalKey, SignalSpec,
    SignalState, SmallVec, SubmissionId, SubmissionNotify, SubmissionStatus, TaskEnvelopeState,
    TaskId, TaskOutcome, TaskOutcomeError, TaskRecord, TaskStatus, ToolExecutionMode, WakeReason,
    WhenBusy, WhenIdle,
};
pub use pcode_model::{
    AssistantContentBlock, AssistantMessage, AssistantStopReason, ModelCost, ModelInfo,
    ModelMessage, ModelProviderError, ModelRef, ModelRefError, ModelRouter, ModelToolDeclaration,
    ModelUsage, PICO_PER_USD, PicoUsd, ToolResultContentBlock, UserContentBlock,
};
pub use traits::{
    ExtensionBundle, ExtensionHooks, ExtensionTaskHandler, ExtensionTaskRuntime, HookContext,
    PromptSectionHandler, RunEndContext, ToolHandler, ToolWrapContext,
};
pub use types::{
    AfterToolDecision, AfterToolInput, AfterToolsDecision, AgentSnapshot, BeforeCompactDecision,
    BeforeCompactInput, BeforeToolDecision, DiagnosticSeverity, ExtensionMetadata,
    ExtensionNamespace, ExtensionTaskStep, HarnessReport, HookPhase, HookTaskRequest,
    NAMESPACE_READY_SIGNAL, NestedToolExecutionResult, NestedToolOutcome, NestedToolRequest,
    OutputRetain, OutputSkip, OutputWindow, ParentCallRef, ParkTicket, PromptInput, ReplayPolicy,
    ReportKind, RetainedOutput, RunAnswerReason, RunCut, RunEnd, RunSummary, ToolCaller,
    ToolControl, ToolDescriptor, ToolDiagnostic, ToolExecutionOutput, ToolHookCall,
    ToolOutputLimits, ToolPark, ToolSubjectOutcome, YieldHookDecision, namespace_ready_signal_key,
};
pub use wrapper::{
    NextTool, ToolExecutionContext, ToolWrapper, WrappedToolChain, cancel_tool_chain,
    execute_tool_chain, prepare_tool_arguments_chain, resolve_tool_descriptor, tool_subject_chain,
};
