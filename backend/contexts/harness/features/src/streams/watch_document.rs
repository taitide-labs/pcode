use pcode_durable_engine::{ConversationId, DocumentWatch, Session, SessionError};
use pcode_harness_domain::{DOC_LIVE, HarnessError};

use crate::shared::doc_ops::conv_doc_addr;

pub async fn watch_conversation_doc(
    session: &Session,
    conversation_id: ConversationId,
    kind: &str,
) -> Result<DocumentWatch, HarnessError> {
    let addr = conv_doc_addr(conversation_id, kind)?;
    session.watch_doc(&addr).await?.ok_or_else(|| {
        HarnessError::Session(SessionError::DocumentMismatch {
            kind: kind.to_owned(),
        })
    })
}

pub async fn watch_live(
    session: &Session,
    conversation_id: ConversationId,
) -> Result<DocumentWatch, HarnessError> {
    watch_conversation_doc(session, conversation_id, DOC_LIVE).await
}
