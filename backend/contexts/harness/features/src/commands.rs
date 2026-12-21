//! CQRS write slices (conversation lifecycle, agent configure, submit, abort, compact, reset).

use pcode_harness_domain::HarnessError;
use pcode_harness_public::{
    AgentState, CompactionReason, ConversationAbortResult, HarnessSettings, SubmitDraft,
    SubmitOutcome,
};
use pcode_session::{
    ConversationId, ConversationOwnership, EntryId, Session, TaskId, TaskScheduler,
};

/// Creates a new Harness conversation with all 5 built-in documents (`spec.md §2.2`).
pub async fn create_conversation(
    session: &Session,
    ownership: ConversationOwnership,
    agent: Option<AgentState>,
) -> Result<ConversationId, HarnessError> {
    let _unused = (session, ownership, agent);
    Err(HarnessError::NotImplemented)
}

/// Forks a conversation at `at_entry_id`, preserving `AsOf` `pi.agent` and fresh `pi.live`/`pi.inbox`/`pi.usage`.
pub async fn fork_conversation(
    session: &Session,
    parent_id: ConversationId,
    at_entry_id: EntryId,
    ownership: ConversationOwnership,
) -> Result<ConversationId, HarnessError> {
    let _unused = (session, parent_id, at_entry_id, ownership);
    Err(HarnessError::NotImplemented)
}

/// Updates `pi.agent` configuration for `conversation_id`.
pub async fn configure_agent(
    session: &Session,
    conversation_id: ConversationId,
    agent: AgentState,
) -> Result<(), HarnessError> {
    let _unused = (session, conversation_id, agent);
    Err(HarnessError::NotImplemented)
}

/// Admits an Input, Write, or Continue submission with idempotency and boundary rules (`spec.md §6`).
pub async fn submit(
    session: &Session,
    settings: &HarnessSettings,
    conversation_id: ConversationId,
    draft: SubmitDraft,
) -> Result<SubmitOutcome, HarnessError> {
    let _unused = (session, settings, conversation_id, draft);
    Err(HarnessError::NotImplemented)
}

/// Atomically withdraws non-kept queued inputs and marks live tasks for cancellation (`spec.md §5.4, §6`).
pub async fn abort_conversation(
    scheduler: &TaskScheduler,
    conversation_id: ConversationId,
    include_background: bool,
) -> Result<ConversationAbortResult, HarnessError> {
    let _unused = (scheduler, conversation_id, include_background);
    Err(HarnessError::NotImplemented)
}

/// Triggers a manual or background `pi.compaction` task (`spec.md §8.7`).
pub async fn start_compaction(
    session: &Session,
    conversation_id: ConversationId,
    reason: CompactionReason,
    instructions: Option<String>,
) -> Result<TaskId, HarnessError> {
    let _unused = (session, conversation_id, reason, instructions);
    Err(HarnessError::NotImplemented)
}

/// Appends or queues a `pi.reset` (`head: SelfEntry`) entry (`spec.md §2.2, §6`).
pub async fn reset_conversation(
    session: &Session,
    settings: &HarnessSettings,
    conversation_id: ConversationId,
    handoff: Option<String>,
) -> Result<SubmitOutcome, HarnessError> {
    let _unused = (session, settings, conversation_id, handoff);
    Err(HarnessError::NotImplemented)
}
