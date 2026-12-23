use pcode_durable_engine::{
    CommitOptions, ConversationId, ConversationOwnership, ROOT_CONVERSATION_ID, Session,
    SessionError, WriteTx,
};
use pcode_harness_domain::{DOC_AGENT, HarnessError};
use pcode_harness_public::{AgentPatch, AgentState};

use crate::shared::doc_ops::{create_builtin_docs_for_new_conversation, read_candidate_doc_typed};

pub fn create_conversation_in_tx(
    w: &mut WriteTx<'_>,
    ownership: ConversationOwnership,
    agent_patch: Option<&AgentPatch>,
    now_ms: u64,
) -> Result<ConversationId, SessionError> {
    let effective_agent = match &ownership {
        ConversationOwnership::Task(owner) => {
            let mut inherited: AgentState =
                read_candidate_doc_typed(w, owner.conversation_id, DOC_AGENT)?;
            if let Some(patch) = agent_patch {
                patch.apply_to(&mut inherited);
            }
            Some(inherited)
        }
        ConversationOwnership::Ownerless => agent_patch.map(|patch| {
            let mut state = AgentState::default();
            patch.apply_to(&mut state);
            state
        }),
    };
    let cid = w.create_conversation(ownership)?;
    create_builtin_docs_for_new_conversation(w, cid, effective_agent.as_ref(), true, now_ms)?;
    Ok(cid)
}

pub async fn create_conversation(
    session: &Session,
    ownership: ConversationOwnership,
    agent_patch: Option<AgentPatch>,
) -> Result<ConversationId, HarnessError> {
    let now_ms = session.clock().now_ms();
    let cid = session
        .commit(CommitOptions::default(), async move |tx| {
            tx.write(move |w| create_conversation_in_tx(w, ownership, agent_patch.as_ref(), now_ms))
        })
        .await?;
    Ok(cid)
}

pub async fn ensure_root_conversation(session: &Session) -> Result<ConversationId, HarnessError> {
    let read_only = session.is_read_only();
    let now_ms = session.clock().now_ms();
    let cid = session
        .commit(CommitOptions::default(), async move |tx| {
            if tx.conversation(ROOT_CONVERSATION_ID).await?.is_some() {
                return Ok(tx.read_only(ROOT_CONVERSATION_ID));
            }
            if read_only {
                return Err(SessionError::ReadOnlySession);
            }
            tx.write(move |w| {
                let record = w.create_root_conversation()?;
                create_builtin_docs_for_new_conversation(w, record.id, None, true, now_ms)?;
                Ok(record.id)
            })
        })
        .await?;
    Ok(cid)
}
