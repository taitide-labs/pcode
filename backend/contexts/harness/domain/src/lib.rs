//! Pure, zero-I/O domain core of the Harness bounded context (`harness:INV-01..08`).

pub mod compaction;
pub mod error;
pub mod inbox;
pub mod live;
pub mod primitives;
pub mod prompt;
#[cfg(test)]
mod tests;

pub use compaction::{CompactionSelection, estimate_message_tokens, select_compaction_range};
pub use error::HarnessError;
pub use inbox::{
    BoundaryKind, BoundarySelection, InboxState, decode_entry_draft, encode_entry_draft,
    has_queued_reset, is_display_only_write, is_stale_head_write, select_boundary,
    withdraw_on_abort,
};
pub use live::{
    CompactionFailure, LiveState, RunFailure, RunState, ToolSlot, ToolSlotStatus, UsageCounters,
    UsageState,
};
pub use primitives::{
    DOC_AGENT, DOC_INBOX, DOC_LIVE, DOC_PROVIDER, DOC_USAGE, ENTRY_ASSISTANT, ENTRY_COMPACTION,
    ENTRY_RESET, ENTRY_SYSTEM, ENTRY_TOOL_RESULT, ENTRY_USER, SIGNAL_SUBMISSION_SETTLED,
    TASK_COMPACTION, TASK_GENERATION, TASK_TOOL, agent_doc_spec, inbox_doc_spec, live_doc_spec,
    provider_doc_spec, submission_settled_signal_spec, usage_doc_spec,
};
pub use prompt::{PromptDiff, compute_system_prompt_diff};
