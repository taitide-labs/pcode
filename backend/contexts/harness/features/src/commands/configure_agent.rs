use pcode_durable_engine::{CommitOptions, ConversationId, Session, SessionError};
use pcode_harness_domain::{
    AgentCeiling, HarnessError, agent_doc_spec, attenuate_agent_state_with_ceiling,
};
use pcode_harness_public::{AgentPatch, AgentState};

use crate::shared::doc_ops::{
    mutate_doc_in_tx, parent_and_owner_ids, prefetch_agent_ceiling_in_read_tx,
    read_candidate_agent_ceiling_in_tx, write_doc_diff,
};

pub fn apply_attenuated_patch(
    ceiling: Option<&AgentCeiling>,
    state: &mut AgentState,
    patch: &AgentPatch,
) {
    patch.apply_to(state);
    if let Some(parent_ceiling) = ceiling {
        *state = attenuate_agent_state_with_ceiling(parent_ceiling, state);
    }
}

pub async fn configure_agent(
    session: &Session,
    conversation_id: ConversationId,
    patch: AgentPatch,
) -> Result<(), HarnessError> {
    session
        .commit(CommitOptions::default(), move |tx| {
            let Some(conv) = tx.conversation(conversation_id)? else {
                return Err(SessionError::ConversationNotFound {
                    id: conversation_id,
                });
            };
            let parent_starts = parent_and_owner_ids(&conv);
            if !parent_starts.is_empty() {
                let _prefetched = prefetch_agent_ceiling_in_read_tx(&tx, &parent_starts)?;
            }
            tx.write(move |w| {
                let ceiling = read_candidate_agent_ceiling_in_tx(w, &parent_starts)?;
                mutate_doc_in_tx::<AgentState, _, _>(w, conversation_id, &agent_doc_spec(), |s| {
                    apply_attenuated_patch(ceiling.as_ref(), s, &patch);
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
    mut agent: AgentState,
) -> Result<(), HarnessError> {
    session
        .commit(CommitOptions::default(), move |tx| {
            let Some(conv) = tx.conversation(conversation_id)? else {
                return Err(SessionError::ConversationNotFound {
                    id: conversation_id,
                });
            };
            let parent_starts = parent_and_owner_ids(&conv);
            if !parent_starts.is_empty() {
                let _prefetched = prefetch_agent_ceiling_in_read_tx(&tx, &parent_starts)?;
            }
            tx.write(move |w| {
                if let Some(ceiling) = read_candidate_agent_ceiling_in_tx(w, &parent_starts)? {
                    agent = attenuate_agent_state_with_ceiling(&ceiling, &agent);
                }
                write_doc_diff(w, conversation_id, &agent_doc_spec(), &agent)
            })
        })
        .await?;
    Ok(())
}
