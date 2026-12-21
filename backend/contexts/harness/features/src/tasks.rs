//! Built-in durable Harness tasks (`pi.generation` v3, `pi.tool` v5, `pi.compaction` v1).

mod compaction;
mod generation;
pub(crate) mod hook_ctx;
mod tool;

pub use compaction::CompactionTaskHandler;
pub use generation::GenerationTaskHandler;
pub use tool::ToolTaskHandler;
