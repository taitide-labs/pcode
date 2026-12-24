use pcode_durable_engine::{ConversationId, EntryId, Session};
use pcode_harness_domain::{DerivedContext, HarnessError, derive_context};

use crate::shared::context_cache::ContextCache;
use crate::shared::doc_ops::{
    latest_active_head_in_chain_session, load_visible_entries, load_visible_entries_from,
};

pub async fn derived_context(
    session: &Session,
    conversation_id: ConversationId,
    at: Option<EntryId>,
) -> Result<DerivedContext, HarnessError> {
    let visible = match at {
        None => {
            let head = latest_active_head_in_chain_session(session, conversation_id).await?;
            load_visible_entries_from(session, conversation_id, head, None).await?
        }
        Some(cutoff) => load_visible_entries(session, conversation_id, Some(cutoff)).await?,
    };
    Ok(derive_context(&visible))
}

pub async fn derived_context_cached(
    cache: &ContextCache,
    conversation_id: ConversationId,
    at: Option<EntryId>,
) -> Result<DerivedContext, HarnessError> {
    Ok(cache.derived_at(conversation_id, at).await?)
}
