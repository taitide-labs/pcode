//! CQRS vertical slices, ports, extension registry, cleanup hook, and built-in durable tasks
//! (`pi.generation` v3, `pi.tool` v5, `pi.compaction` v1) for the Harness bounded context.

pub mod cleanup;
pub mod commands;
pub mod doc_ops;
pub mod ports;
pub mod queries;
pub mod registry;
pub mod tasks;

pub use cleanup::HarnessCleanupHook;
pub use ports::{
    ModelProvider, ModelProviderError, ModelRequest, ModelResponse, ModelStreamSink, ModelUsage,
};
pub use registry::{ExtensionRegistry, ResolvedAgent};
pub use tasks::{CompactionTaskHandler, GenerationTaskHandler, ToolTaskHandler};
