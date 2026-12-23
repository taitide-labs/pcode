use pcode_durable_engine::{
    CommitOptions, ConversationId, ConversationOwnership, EntryId, Session,
};
use pcode_harness_domain::{DOC_AGENT, HarnessError};

use crate::shared::doc_ops::{conv_doc_addr, create_builtin_docs_for_new_conversation};

pub async fn fork_conversation(
    session: &Session,
    parent_id: ConversationId,
    at_entry_id: EntryId,
    ownership: ConversationOwnership,
) -> Result<ConversationId, HarnessError> {
    let now_ms = session.clock().now_ms();
    let cid = session
        .commit(CommitOptions::default(), move |tx| {
            tx.prepare_fork(parent_id, at_entry_id)?;
            tx.write(move |w| {
                let child_id = w.fork_conversation(parent_id, at_entry_id, ownership)?;
                let has_agent = w
                    .find_doc_id(&conv_doc_addr(child_id, DOC_AGENT))?
                    .is_some();
                create_builtin_docs_for_new_conversation(w, child_id, None, !has_agent, now_ms)?;
                Ok(child_id)
            })
        })
        .await?;
    Ok(cid)
}
