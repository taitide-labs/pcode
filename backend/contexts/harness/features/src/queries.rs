//! CQRS zero-replay read slices (`ConversationView`, `TaskGraph`, `DerivedContext`, `Usage`).

use pcode_harness_domain::{HarnessError, UsageState};
use pcode_harness_public::{ConversationView, ConversationWindow, TaskGraph};
use pcode_session::{ConversationId, DerivedContext, EntryId, Session, TaskRegistry};

/// Reads the sliding-window [`ConversationView`] with mounted built-in documents (`spec.md §9.3`).
pub async fn conversation_view(
    session: &Session,
    conversation_id: ConversationId,
    window: ConversationWindow,
) -> Result<ConversationView, HarnessError> {
    let _unused = (session, conversation_id, window);
    Err(HarnessError::NotImplemented)
}

/// Projects the live [`TaskGraph`] across the Session with derived `blocked` reasons (`spec.md §9.4`).
pub async fn task_graph(
    session: &Session,
    registry: &TaskRegistry,
) -> Result<TaskGraph, HarnessError> {
    let _unused = (session, registry);
    Err(HarnessError::NotImplemented)
}

/// Derives active model context for `conversation_id`, optionally cut off at `at` (`spec.md §2.1`).
pub async fn derived_context(
    session: &Session,
    conversation_id: ConversationId,
    at: Option<EntryId>,
) -> Result<DerivedContext, HarnessError> {
    let _unused = (session, conversation_id, at);
    Err(HarnessError::NotImplemented)
}

/// Reads the conversation's `pi.usage` spend ledger (`spec.md §8.6`).
pub async fn conversation_usage(
    session: &Session,
    conversation_id: ConversationId,
) -> Result<UsageState, HarnessError> {
    let _unused = (session, conversation_id);
    Err(HarnessError::NotImplemented)
}
