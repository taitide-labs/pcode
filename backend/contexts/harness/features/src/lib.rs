//! Vertical slices (CQRS commands & queries), built-in tasks (`generation`, `tool`, `compaction`),
//! and hot-reloadable [`ExtensionRegistry`] of the Harness bounded context.

pub mod cleanup;
pub mod commands;
pub(crate) mod doc_ops;
pub mod ports;
pub mod queries;
pub mod registry;
pub mod tasks;

pub use cleanup::HarnessCleanupHook;
pub use ports::{
    ModelProvider, ModelRequest, ModelResponse, ModelStopReason, ModelToolCall, ModelUsage,
};
pub use registry::{ExtensionRegistry, ResolvedAgent};
pub use tasks::{CompactionTaskHandler, GenerationTaskHandler, ToolTaskHandler};
