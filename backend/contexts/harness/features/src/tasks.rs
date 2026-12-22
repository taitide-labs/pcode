//! Built-in durable Harness tasks (`pcode.generation` v3, `pcode.tool` v5, `pcode.compaction` v1).

mod compaction;
mod generation;
pub(crate) mod hook_ctx;
mod tool;

pub use compaction::CompactionTaskHandler;
pub use generation::GenerationTaskHandler;
pub use tool::ToolTaskHandler;
