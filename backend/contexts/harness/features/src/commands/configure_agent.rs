use pcode_durable_engine::{CommitOptions, ConversationId, Session, SessionError};
use pcode_harness_domain::{DOC_AGENT, HarnessError, agent_doc_spec, attenuate_agent_state};
use pcode_harness_public::{AgentPatch, AgentState};

use crate::shared::doc_ops::{
    conv_doc_addr, mutate_doc_in_tx, read_candidate_doc_typed, write_doc_diff,
};

pub fn apply_attenuated_patch(
    ceiling: Option<&AgentState>,
    state: &mut AgentState,
    patch: &AgentPatch,
) {
    patch.apply_to(state);
    if let Some(parent_ceiling) = ceiling {
        attenuate_agent_state(parent_ceiling, state);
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
            let parent_cid = conv
                .parent
                .as_ref()
                .map(|p| p.conversation_id)
                .or_else(|| conv.owner.as_ref().map(|o| o.conversation_id));
            let parent_addr = parent_cid
                .map(|cid| conv_doc_addr(cid, DOC_AGENT))
                .transpose()?;
            if let Some(ref addr) = parent_addr {
                let _prefetched = tx.find_doc(addr)?;
            }
            tx.write(move |w| {
                let ceiling = match parent_cid {
                    Some(pcid) => Some(read_candidate_doc_typed::<AgentState>(w, pcid, DOC_AGENT)?),
                    None => None,
                };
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
            let parent_cid = conv
                .parent
                .as_ref()
                .map(|p| p.conversation_id)
                .or_else(|| conv.owner.as_ref().map(|o| o.conversation_id));
            let parent_addr = parent_cid
                .map(|cid| conv_doc_addr(cid, DOC_AGENT))
                .transpose()?;
            if let Some(ref addr) = parent_addr {
                let _prefetched = tx.find_doc(addr)?;
            }
            tx.write(move |w| {
                if let Some(pcid) = parent_cid {
                    let ceiling: AgentState = read_candidate_doc_typed(w, pcid, DOC_AGENT)?;
                    attenuate_agent_state(&ceiling, &mut agent);
                }
                write_doc_diff(w, conversation_id, &agent_doc_spec(), &agent)
            })
        })
        .await?;
    Ok(())
}
