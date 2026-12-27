use pcode_durable_engine::{
    ConversationId, ConversationRecord, ROOT_CONVERSATION_ID, ReadTx, Session, SessionError,
    WriteTx,
};
use pcode_harness_domain::{AgentCeiling, DOC_AGENT};
use pcode_harness_public::AgentState;
use std::collections::{BTreeMap, BTreeSet};

use super::{conv_doc_addr, read_candidate_doc_typed, read_doc_typed};

const MAX_CEILING_DEPTH: usize = 64;

fn push_ancestors(record: &ConversationRecord, stack: &mut Vec<ConversationId>) {
    if let Some(ref parent) = record.parent {
        stack.push(parent.conversation_id);
    }
    if let Some(ref owner) = record.owner {
        stack.push(owner.conversation_id);
    }
}

fn collect_ancestor_chain(
    convs: &BTreeMap<ConversationId, ConversationRecord>,
    starts: &[ConversationId],
) -> Vec<ConversationId> {
    let mut visited = BTreeSet::new();
    let mut ordered = Vec::new();
    let mut stack: Vec<ConversationId> = starts.to_vec();
    while let Some(cid) = stack.pop() {
        if ordered.len() >= MAX_CEILING_DEPTH {
            break;
        }
        if !visited.insert(cid) {
            continue;
        }
        ordered.push(cid);
        if let Some(record) = convs.get(&cid) {
            push_ancestors(record, &mut stack);
        }
    }
    ordered
}

pub fn fold_agent_ceiling(states: impl IntoIterator<Item = AgentState>) -> Option<AgentCeiling> {
    AgentCeiling::from_ancestors(states.into_iter().collect())
}

pub fn prefetch_agent_ceiling_in_read_tx(
    tx: &ReadTx<'_>,
    starts: &[ConversationId],
) -> Result<Vec<ConversationId>, SessionError> {
    let mut visited = BTreeSet::new();
    let mut ordered = Vec::new();
    let mut stack: Vec<ConversationId> = starts.to_vec();
    while let Some(cid) = stack.pop() {
        if ordered.len() >= MAX_CEILING_DEPTH {
            break;
        }
        if !visited.insert(cid) {
            continue;
        }
        let addr = conv_doc_addr(cid, DOC_AGENT)?;
        let _prefetched = tx.find_doc(&addr)?;
        ordered.push(cid);
        if let Some(record) = tx.conversation(cid)? {
            push_ancestors(&record, &mut stack);
        }
    }
    Ok(ordered)
}

pub fn read_candidate_agent_ceiling_in_tx(
    w: &mut WriteTx<'_>,
    starts: &[ConversationId],
) -> Result<Option<AgentCeiling>, SessionError> {
    if starts.is_empty() {
        return Ok(None);
    }
    let convs: BTreeMap<ConversationId, ConversationRecord> = w
        .collect_candidate_conversations()?
        .into_iter()
        .map(|c| (c.id, c))
        .collect();
    let ordered = collect_ancestor_chain(&convs, starts);
    let mut states = Vec::with_capacity(ordered.len());
    for cid in ordered {
        states.push(read_candidate_doc_typed::<AgentState>(w, cid, DOC_AGENT)?);
    }
    Ok(fold_agent_ceiling(states))
}

pub fn parent_and_owner_ids(record: &ConversationRecord) -> Vec<ConversationId> {
    let mut out = Vec::with_capacity(2);
    if let Some(ref parent) = record.parent {
        out.push(parent.conversation_id);
    }
    if let Some(ref owner) = record.owner
        && !out.contains(&owner.conversation_id)
    {
        out.push(owner.conversation_id);
    }
    out
}

pub fn is_conversation_authorized_for(
    convs: &BTreeMap<ConversationId, ConversationRecord>,
    self_cid: ConversationId,
    target_cid: ConversationId,
) -> bool {
    if target_cid == self_cid || self_cid == ROOT_CONVERSATION_ID {
        return true;
    }
    let mut visited = BTreeSet::new();
    let mut stack = vec![target_cid];
    while let Some(cid) = stack.pop() {
        if visited.len() >= MAX_CEILING_DEPTH {
            break;
        }
        if !visited.insert(cid) {
            continue;
        }
        let Some(record) = convs.get(&cid) else {
            continue;
        };
        if let Some(ref owner) = record.owner {
            if owner.conversation_id == self_cid {
                return true;
            }
            stack.push(owner.conversation_id);
        }
        if let Some(ref parent) = record.parent {
            if parent.conversation_id == self_cid {
                return true;
            }
            stack.push(parent.conversation_id);
        }
    }
    false
}

pub async fn resolve_agent_ceiling_session(
    session: &Session,
    conversation_id: ConversationId,
) -> Result<Option<AgentCeiling>, SessionError> {
    let Some(conv) = session.get_conversation(conversation_id).await? else {
        return Ok(None);
    };
    let mut stack = parent_and_owner_ids(&conv);
    if stack.is_empty() {
        return Ok(None);
    }
    let mut visited = BTreeSet::new();
    let mut states = Vec::new();
    while let Some(cid) = stack.pop() {
        if states.len() >= MAX_CEILING_DEPTH {
            break;
        }
        if !visited.insert(cid) {
            continue;
        }
        states.push(read_doc_typed::<AgentState>(session, cid, DOC_AGENT).await?);
        if let Some(record) = session.get_conversation(cid).await? {
            push_ancestors(&record, &mut stack);
        }
    }
    Ok(fold_agent_ceiling(states))
}
