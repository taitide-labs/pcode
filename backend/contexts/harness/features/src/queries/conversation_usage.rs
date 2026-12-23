use pcode_durable_engine::{ConversationId, Session};
use pcode_harness_domain::{DOC_USAGE, HarnessError, UsageState};

use crate::shared::doc_ops::read_doc_typed;

pub async fn conversation_usage(
    session: &Session,
    conversation_id: ConversationId,
) -> Result<UsageState, HarnessError> {
    Ok(read_doc_typed(session, conversation_id, DOC_USAGE).await?)
}

pub async fn session_usage(session: &Session) -> Result<UsageState, HarnessError> {
    let convs = session.scan_all_conversations().await?;
    let mut total = UsageState::default();
    for conv in convs {
        let usage: UsageState = read_doc_typed(session, conv.id, DOC_USAGE).await?;
        total.merge(&usage);
    }
    Ok(total)
}
