use pcode_durable_engine::{
    CommitOptions, ConversationId, ConversationOwnership, ConversationRecord, ROOT_CONVERSATION_ID,
    Session, SessionError, WriteTx,
};
use pcode_harness_domain::{HarnessError, attenuate_agent_state_with_ceiling};
use pcode_harness_public::{AgentPatch, AgentState};
use std::sync::Arc;

use crate::shared::doc_ops::{
    create_builtin_docs_for_new_conversation, prefetch_agent_ceiling_in_read_tx,
    read_candidate_agent_ceiling_in_tx,
};

pub trait ConversationCreatedPort: Send + Sync {
    fn on_conversation_created_in_tx(
        &self,
        w: &mut WriteTx<'_>,
        record: &ConversationRecord,
        now_ms: u64,
    ) -> Result<(), SessionError>;
}

pub fn create_conversation_in_tx_with_hook(
    w: &mut WriteTx<'_>,
    ownership: ConversationOwnership,
    agent_patch: Option<&AgentPatch>,
    now_ms: u64,
    on_created: Option<&dyn ConversationCreatedPort>,
) -> Result<ConversationId, SessionError> {
    let effective_agent = match &ownership {
        ConversationOwnership::Task(owner) => {
            let ceiling = read_candidate_agent_ceiling_in_tx(w, &[owner.conversation_id])?;
            let mut inherited = ceiling.as_ref().map_or_default(|c| c.effective.clone());
            if let Some(patch) = agent_patch {
                patch.apply_to(&mut inherited);
                if let Some(ref c) = ceiling {
                    inherited = attenuate_agent_state_with_ceiling(c, &inherited);
                }
            }
            Some(inherited)
        }
        ConversationOwnership::Ownerless => agent_patch.map(|patch| {
            let mut state = AgentState::default();
            patch.apply_to(&mut state);
            state
        }),
    };
    let owner = match &ownership {
        ConversationOwnership::Ownerless => None,
        ConversationOwnership::Task(owner) => Some(owner.clone()),
    };
    let cid = w.create_conversation(ownership)?;
    create_builtin_docs_for_new_conversation(w, cid, effective_agent.as_ref(), true, now_ms)?;
    if let Some(hook) = on_created {
        let record = w
            .collect_candidate_conversations()?
            .into_iter()
            .find(|c| c.id == cid)
            .unwrap_or(ConversationRecord {
                id: cid,
                parent: None,
                root_conversation_id: owner.as_ref().map(|o| o.conversation_id),
                owner,
            });
        hook.on_conversation_created_in_tx(w, &record, now_ms)?;
    }
    Ok(cid)
}

pub fn create_conversation_in_tx(
    w: &mut WriteTx<'_>,
    ownership: ConversationOwnership,
    agent_patch: Option<&AgentPatch>,
    now_ms: u64,
) -> Result<ConversationId, SessionError> {
    create_conversation_in_tx_with_hook(w, ownership, agent_patch, now_ms, None)
}

pub async fn create_conversation_with_hook(
    session: &Session,
    ownership: ConversationOwnership,
    agent_patch: Option<AgentPatch>,
    on_created: Option<Arc<dyn ConversationCreatedPort>>,
) -> Result<ConversationId, HarnessError> {
    let now_ms = session.clock().now_ms();
    let cid = session
        .commit(CommitOptions::default(), move |tx| {
            if let ConversationOwnership::Task(ref owner) = ownership {
                let _prefetched = prefetch_agent_ceiling_in_read_tx(&tx, &[owner.conversation_id])?;
            }
            tx.write(move |w| {
                create_conversation_in_tx_with_hook(
                    w,
                    ownership,
                    agent_patch.as_ref(),
                    now_ms,
                    on_created.as_deref(),
                )
            })
        })
        .await?;
    Ok(cid)
}

pub async fn create_conversation(
    session: &Session,
    ownership: ConversationOwnership,
    agent_patch: Option<AgentPatch>,
) -> Result<ConversationId, HarnessError> {
    create_conversation_with_hook(session, ownership, agent_patch, None).await
}

pub async fn ensure_root_conversation_with_hook(
    session: &Session,
    on_created: Option<Arc<dyn ConversationCreatedPort>>,
) -> Result<ConversationId, HarnessError> {
    let read_only = session.is_read_only();
    let now_ms = session.clock().now_ms();
    let cid = session
        .commit(CommitOptions::default(), move |tx| {
            if tx.conversation(ROOT_CONVERSATION_ID)?.is_some() {
                return Ok(tx.read_only(ROOT_CONVERSATION_ID));
            }
            if read_only {
                return Err(SessionError::ReadOnlySession);
            }
            tx.write(move |w| {
                let record = w.create_root_conversation()?;
                create_builtin_docs_for_new_conversation(w, record.id, None, true, now_ms)?;
                if let Some(hook) = on_created.as_deref() {
                    hook.on_conversation_created_in_tx(w, &record, now_ms)?;
                }
                Ok(record.id)
            })
        })
        .await?;
    Ok(cid)
}

pub async fn ensure_root_conversation(session: &Session) -> Result<ConversationId, HarnessError> {
    ensure_root_conversation_with_hook(session, None).await
}
