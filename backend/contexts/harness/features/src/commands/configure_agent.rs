use pcode_durable_engine::{CommitOptions, ConversationId, Session, SessionError};
use pcode_harness_domain::{HarnessError, agent_doc_spec};
use pcode_harness_public::{AgentPatch, AgentState};

use crate::shared::doc_ops::{mutate_doc_in_tx, write_doc_diff};

pub async fn configure_agent(
    session: &Session,
    conversation_id: ConversationId,
    patch: AgentPatch,
) -> Result<(), HarnessError> {
    session
        .commit(CommitOptions::default(), async move |tx| {
            let Some(_conv) = tx.conversation(conversation_id).await? else {
                return Err(SessionError::ConversationNotFound {
                    id: conversation_id,
                });
            };
            tx.write(move |w| {
                mutate_doc_in_tx::<AgentState, _, _>(w, conversation_id, &agent_doc_spec(), |s| {
                    patch.apply_to(s);
                    Ok(())
                })
            })
        })
        .await?;
    Ok(())
}

pub async fn set_agent_state(
    session: &Session,
    conversation_id: ConversationId,
    agent: AgentState,
) -> Result<(), HarnessError> {
    session
        .commit(CommitOptions::default(), async move |tx| {
            let Some(_conv) = tx.conversation(conversation_id).await? else {
                return Err(SessionError::ConversationNotFound {
                    id: conversation_id,
                });
            };
            tx.write(move |w| write_doc_diff(w, conversation_id, &agent_doc_spec(), &agent))
        })
        .await?;
    Ok(())
}
