//! Versioned zero-intrusion extension contract (`ADR-0004`) shared between the Harness kernel
//! and external extensions (coding tools, approval gates, subagents, plan/code modes).

mod traits;
mod types;

pub use traits::{
    ExtensionBundle, ExtensionHooks, HookContext, PromptSectionHandler, ToolExecutionContext,
    ToolHandler,
};
pub use types::{
    AfterToolDecision, AfterToolInput, AfterToolsDecision, BeforeToolDecision, ExtensionMetadata,
    HookTaskRequest, PromptInput, ReplayPolicy, ToolControl, ToolDescriptor, ToolExecutionOutput,
    ToolPark, YieldHookDecision,
};
