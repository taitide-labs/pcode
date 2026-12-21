//! Three built-in durable tasks (`pi.generation`, `pi.tool`, `pi.compaction`, `spec.md §8`).

mod compaction;
mod generation;
pub(crate) mod hook_ctx;
mod tool;

pub use compaction::CompactionTaskHandler;
pub use generation::GenerationTaskHandler;
pub use tool::ToolTaskHandler;
