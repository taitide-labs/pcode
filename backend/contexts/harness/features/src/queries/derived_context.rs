use pcode_durable_engine::{ConversationId, EntryId, Session};
use pcode_harness_domain::{DerivedContext, HarnessError, derive_context};

use crate::shared::doc_ops::load_visible_entries;

pub async fn derived_context(
    session: &Session,
    conversation_id: ConversationId,
    at: Option<EntryId>,
) -> Result<DerivedContext, HarnessError> {
    let visible = load_visible_entries(session, conversation_id, at).await?;
    Ok(derive_context(&visible))
}
