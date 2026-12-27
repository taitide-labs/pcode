use pcode_durable_engine::{
    CommitOptions, ConversationId, ConversationOwnership, ConversationParent, ConversationRecord,
    EntryId, Session, SessionError, WriteTx,
};
use pcode_harness_domain::{
    AgentCeiling, DOC_AGENT, HarnessError, agent_doc_spec, attenuate_agent_state_with_ceiling,
};
use pcode_harness_public::{AgentPatch, AgentState};
use std::sync::Arc;

use crate::shared::doc_ops::{
    conv_doc_addr, create_builtin_docs_for_new_conversation, mutate_doc_in_tx,
    prefetch_agent_ceiling_in_read_tx, read_candidate_agent_ceiling_in_tx,
};

use super::create_conversation::ConversationCreatedPort;

pub fn fork_conversation_in_tx_with_hook(
    w: &mut WriteTx<'_>,
    parent_id: ConversationId,
    at_entry_id: EntryId,
    ownership: ConversationOwnership,
    agent_patch: Option<&AgentPatch>,
    now_ms: u64,
    on_created: Option<&dyn ConversationCreatedPort>,
) -> Result<ConversationId, SessionError> {
    let owner = match &ownership {
        ConversationOwnership::Ownerless => None,
        ConversationOwnership::Task(owner) => Some(owner.clone()),
    };
    let mut ceiling_starts = vec![parent_id];
    if let Some(ref o) = owner
        && o.conversation_id != parent_id
    {
        ceiling_starts.push(o.conversation_id);
    }
    let combined_ceiling = read_candidate_agent_ceiling_in_tx(w, &ceiling_starts)?;
    let has_owner = owner.is_some();
    let child_id = w.fork_conversation(parent_id, at_entry_id, ownership)?;
    let has_agent = w
        .find_doc_id(&conv_doc_addr(child_id, DOC_AGENT)?)?
        .is_some();
    if has_agent {
        create_builtin_docs_for_new_conversation(w, child_id, None, false, now_ms)?;
        if agent_patch.is_some() || has_owner || combined_ceiling.is_some() {
            mutate_doc_in_tx::<AgentState, _, _>(w, child_id, &agent_doc_spec(), |state| {
                let mut effective_ceiling = AgentCeiling::single(state.clone());
                if let Some(ref ext_ceiling) = combined_ceiling {
                    effective_ceiling.extend_from(ext_ceiling);
                }
                if let Some(patch) = agent_patch {
                    patch.apply_to(state);
                }
                *state = attenuate_agent_state_with_ceiling(&effective_ceiling, state);
                Ok(())
            })?;
        }
    } else {
        let initial_agent = if let Some(ceiling) = combined_ceiling {
            let mut state = ceiling.effective.clone();
            if let Some(patch) = agent_patch {
                patch.apply_to(&mut state);
                state = attenuate_agent_state_with_ceiling(&ceiling, &state);
            }
            Some(state)
        } else {
            agent_patch.map(|patch| {
                let mut state = AgentState::default();
                patch.apply_to(&mut state);
                state
            })
        };
        create_builtin_docs_for_new_conversation(
            w,
            child_id,
            initial_agent.as_ref(),
            true,
            now_ms,
        )?;
    }
    if let Some(hook) = on_created {
        let record = w
            .collect_candidate_conversations()?
            .into_iter()
            .find(|c| c.id == child_id)
            .unwrap_or(ConversationRecord {
                id: child_id,
                parent: Some(ConversationParent {
                    conversation_id: parent_id,
                    at: at_entry_id,
                }),
                owner,
                root_conversation_id: Some(parent_id),
            });
        hook.on_conversation_created_in_tx(w, &record, now_ms)?;
    }
    Ok(child_id)
}

pub async fn fork_conversation_with_hook(
    session: &Session,
    parent_id: ConversationId,
    at_entry_id: EntryId,
    ownership: ConversationOwnership,
    on_created: Option<Arc<dyn ConversationCreatedPort>>,
) -> Result<ConversationId, HarnessError> {
    let now_ms = session.clock().now_ms();
    let cid = session
        .commit(CommitOptions::default(), move |tx| {
            tx.prepare_fork(parent_id, at_entry_id)?;
            let mut starts = vec![parent_id];
            if let ConversationOwnership::Task(ref o) = ownership
                && o.conversation_id != parent_id
            {
                starts.push(o.conversation_id);
            }
            let _prefetched = prefetch_agent_ceiling_in_read_tx(&tx, &starts)?;
            tx.write(move |w| {
                fork_conversation_in_tx_with_hook(
                    w,
                    parent_id,
                    at_entry_id,
                    ownership,
                    None,
                    now_ms,
                    on_created.as_deref(),
                )
            })
        })
        .await?;
    Ok(cid)
}

pub async fn fork_conversation(
    session: &Session,
    parent_id: ConversationId,
    at_entry_id: EntryId,
    ownership: ConversationOwnership,
) -> Result<ConversationId, HarnessError> {
    fork_conversation_with_hook(session, parent_id, at_entry_id, ownership, None).await
}
