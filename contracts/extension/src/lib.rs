//! Versioned zero-I/O extension contract isolating external tools, prompt sections,
//! lifecycle hooks, declarative commit batches, and custom durable tasks from the kernel.

#![deny(clippy::exhaustive_enums)]

mod agent;
mod batch;
mod error;
mod park_guard;
mod traits;
mod types;

pub use agent::{
    AgentPatch, AgentState, CompactionOverride, CompactionSettings, FieldPatch,
    ResolvedCompactionPolicy,
};
pub use batch::{
    BatchConversationTarget, ExtensionCommitBatch, ExtensionCommitReceipt, ExtensionSubmitDraft,
    ExtensionWriteOp, LocalConvRef,
};
pub use error::ExtensionError;
pub use park_guard::CompositeParkGuard;
pub use pcode_contracts_core::{
    AbortScope, BoxFuture, CancelToken, ContextEdit, ConversationId, Cursor, DocumentAddress,
    DocumentScopeKey, EntryDraft, EntryHead, EntryId, EntryPageQuery, EntryRecord, JoinPolicy,
    OnAbortPolicy, Page, ScanOrder, SelectionFilter, SignalKey, SignalSpec, SignalState,
    SubmissionId, SubmissionNotify, SubmissionStatus, TaskId, TaskOutcome, TaskOutcomeError,
    TaskRecord, TaskStatus, ToolExecutionMode, WakeReason, WhenBusy, WhenIdle,
};
pub use pcode_model::{
    AssistantContentBlock, AssistantMessage, AssistantStopReason, ModelCost, ModelInfo,
    ModelMessage, ModelProviderError, ModelRef, ModelRefError, ModelRouter, ModelToolDeclaration,
    ModelUsage, PICO_PER_USD, PicoUsd, ToolResultContentBlock, UserContentBlock,
};
pub use traits::{
    ExtensionBundle, ExtensionHooks, ExtensionTaskHandler, ExtensionTaskRuntime, HookContext,
    PromptSectionHandler, RunEndContext, ToolExecutionContext, ToolHandler,
};
pub use types::{
    AfterToolDecision, AfterToolInput, AfterToolsDecision, AgentSnapshot, BeforeCompactDecision,
    BeforeCompactInput, BeforeToolDecision, DiagnosticSeverity, ExtensionMetadata,
    ExtensionNamespace, ExtensionTaskStep, HarnessReport, HookTaskRequest,
    NestedToolExecutionResult, NestedToolOutcome, NestedToolRequest, OutputRetain, OutputSkip,
    OutputWindow, ParentCallRef, PromptInput, ReplayPolicy, ReportKind, RetainedOutput,
    RunAnswerReason, RunCut, RunEnd, RunSummary, ToolCaller, ToolControl, ToolDescriptor,
    ToolDiagnostic, ToolExecutionOutput, ToolHookCall, ToolOutputLimits, ToolPark,
    ToolSubjectOutcome, YieldHookDecision,
};
