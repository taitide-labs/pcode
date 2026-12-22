use pcode_durable_engine::{CommitOptions, ConversationId, ConversationOwnership, Session};
use pcode_harness_domain::{DOC_AGENT, HarnessError};
use pcode_harness_public::AgentState;

use crate::shared::doc_ops::{create_builtin_docs_for_new_conversation, read_candidate_doc_typed};

pub async fn create_conversation(
    session: &Session,
    ownership: ConversationOwnership,
    agent: Option<AgentState>,
) -> Result<ConversationId, HarnessError> {
    let now_ms = session.clock().now_ms();
    let cid = session
        .commit(CommitOptions::default(), async move |tx| {
            tx.write(move |w| {
                let effective_agent = match (agent, &ownership) {
                    (Some(explicit), _) => Some(explicit),
                    (None, ConversationOwnership::Task(owner)) => {
                        let inherited: AgentState =
                            read_candidate_doc_typed(w, owner.conversation_id, DOC_AGENT)?;
                        Some(inherited)
                    }
                    (None, ConversationOwnership::Ownerless) => None,
                };
                let cid = w.create_conversation(ownership)?;
                create_builtin_docs_for_new_conversation(
                    w,
                    cid,
                    effective_agent.as_ref(),
                    true,
                    now_ms,
                )?;
                Ok(cid)
            })
        })
        .await?;
    Ok(cid)
}
