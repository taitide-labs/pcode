mod attenuation;
mod checkpoints;
mod compaction;
mod context;
mod docs;
mod error;
mod inbox;
#[cfg(kani)]
mod kani_proofs;
mod live;
mod messages;
mod primitives;
mod prompt;
mod typed_delta;

pub use attenuation::{
    AgentCeiling, allows_tool_name, attenuate_agent_state, attenuate_agent_state_with_ceiling,
    attenuate_selection_filter, ceiling_unlocks_deferred,
};
pub use checkpoints::{
    CompactionCheckpoint, CompactionTaskInput, GenerationCheckpoint, GenerationTaskResult,
    PrepareTrigger, ToolCheckpoint, ToolTaskInput, ToolTaskResult,
};
pub use compaction::{
    CompactionSelection, ThresholdCompactionDecision, background_compaction_threshold,
    blocking_compaction_threshold, estimate_context_tokens, estimate_message_tokens,
    evaluate_threshold_compaction, evaluate_threshold_compaction_with_extra_tokens,
    extract_summary_source_text, messages_before_cut, select_compaction_range,
    should_trigger_threshold_compaction, wrap_compaction_summary,
};
pub use context::{ContextWindowCache, DerivedContext, EntryContribution, derive_context};
pub use docs::{
    DOC_AGENT, DOC_INBOX, DOC_LIVE, DOC_NESTED_CALL, DOC_PROVIDER, DOC_USAGE, ENTRY_ASSISTANT,
    ENTRY_COMPACTION, ENTRY_RESET, ENTRY_SYSTEM, ENTRY_TOOL_RESULT, ENTRY_USER,
    RESERVED_SYS_PREFIX, SIGNAL_NAMESPACE_READY, SIGNAL_SUBMISSION_SETTLED, TASK_COMPACTION,
    TASK_GENERATION, TASK_TOOL, agent_doc_spec, inbox_doc_spec, live_doc_spec,
    namespace_ready_signal_spec, provider_doc_spec, submission_settled_signal_spec, usage_doc_spec,
};
pub use error::HarnessError;
pub use inbox::{
    BoundaryKind, BoundarySelection, ConversationActivity, InboxQueueState, InboxState,
    InputAdmissionDecision, QueuedInputMode, WriteAdmissionDecision, WriteHeadState,
    decide_input_admission, decide_write_admission, decode_entry_draft, encode_entry_draft,
    has_queued_reset, is_display_only_write, is_stale_head_write, select_boundary,
    withdraw_on_abort,
};
pub use live::{
    CompactionFailure, CompactionRetry, CompactionStatus, LiveGenerationMessage, LiveState,
    ProviderState, RunFailure, RunStage, RunState, ToolSlot, ToolSlotStatus, UsageState,
};
pub use messages::{
    AssistantContentBlock, AssistantMessage, AssistantStopReason, DeferredHandle, ImageBlock,
    MessageRole, ModelMessage, ModelToolDeclaration, ModelUsage, SystemMessage, TextBlock,
    ThinkingBlock, ToolCallBlock, ToolCallRef, ToolResultContentBlock, ToolResultMessage,
    UserContentBlock, UserMessage,
};
pub use primitives::{
    BuiltinTaskKind, EntryKind, RequestId, SubmissionKind, UnansweredReason, ValidatedWindow,
    WriteKind,
};
pub use prompt::{
    INSTRUCTIONS_SECTION_KEY, PromptDiff, compute_system_prompt_diff, order_sections,
    plan_system_prompt_diff, plan_system_prompt_diff_from_baseline, replay_active_tools,
    replay_sections,
};
pub use typed_delta::{
    apply_stream_event_with_ops, diff_json_objects, set_generation_message_with_ops,
};
