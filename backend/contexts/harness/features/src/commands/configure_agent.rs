use pcode_durable_engine::{CommitOptions, ConversationId, Session};
use pcode_harness_domain::{HarnessError, agent_doc_spec};
use pcode_harness_public::AgentState;

use crate::shared::doc_ops::write_doc_diff;

pub async fn configure_agent(
    session: &Session,
    conversation_id: ConversationId,
    agent: AgentState,
) -> Result<(), HarnessError> {
    session
        .commit(CommitOptions::default(), async move |tx| {
            let _conv = tx.conversation(conversation_id).await?;
            tx.write(move |w| write_doc_diff(w, conversation_id, &agent_doc_spec(), &agent))
        })
        .await?;
    Ok(())
}
