//! CQRS vertical slices, ports, extension registry, cleanup hook, and built-in durable tasks
//! (`pcode.generation` v3, `pcode.tool` v5, `pcode.compaction` v1) for the Harness bounded context.

pub mod cleanup;
pub mod commands;
pub mod doc_ops;
pub mod ports;
pub mod queries;
pub mod registry;
pub mod tasks;

pub use cleanup::HarnessCleanupHook;
pub use ports::{
    DeferredPollOutcome, ModelProvider, ModelProviderError, ModelRequest, ModelResponse,
    ModelStreamSink, ModelUsage,
};
pub use registry::{ExtensionRegistry, ResolvedAgent};
pub use tasks::{CompactionTaskHandler, GenerationTaskHandler, ToolTaskHandler};
