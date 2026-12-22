use pcode_durable_engine::{ConversationId, Session};
use pcode_harness_domain::{DOC_USAGE, HarnessError, UsageState};

use crate::shared::doc_ops::read_doc_typed;

pub async fn conversation_usage(
    session: &Session,
    conversation_id: ConversationId,
) -> Result<UsageState, HarnessError> {
    Ok(read_doc_typed(session, conversation_id, DOC_USAGE).await?)
}
