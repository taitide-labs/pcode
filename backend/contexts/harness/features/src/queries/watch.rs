//! Incremental document watch entrypoints exposing `Session::watch_doc` for Harness views (`spec.md §9`).

use pcode_harness_domain::{DOC_LIVE, HarnessError};
use pcode_session::{ConversationId, DocumentWatch, Session, SessionError};

use crate::doc_ops::conv_doc_addr;

/// Subscribes to incremental `pcode-delta` frames for a conversation-scoped document kind.
pub async fn watch_conversation_doc(
    session: &Session,
    conversation_id: ConversationId,
    kind: &str,
) -> Result<DocumentWatch, HarnessError> {
    let addr = conv_doc_addr(conversation_id, kind);
    session.watch_doc(&addr).await?.ok_or_else(|| {
        HarnessError::Session(SessionError::DocumentMismatch {
            kind: kind.to_owned(),
        })
    })
}

/// Subscribes to live streaming generation & tool slot deltas on `pi.live` (`spec.md §8.2, §9`).
pub async fn watch_live(
    session: &Session,
    conversation_id: ConversationId,
) -> Result<DocumentWatch, HarnessError> {
    watch_conversation_doc(session, conversation_id, DOC_LIVE).await
}
