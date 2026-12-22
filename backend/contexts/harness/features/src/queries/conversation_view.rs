use pcode_durable_engine::{ConversationId, Session, SessionError};
use pcode_harness_domain::{HarnessError, ValidatedWindow};
use pcode_harness_public::{ConversationView, ConversationWindow};

use crate::shared::doc_ops::{load_visible_entries, read_builtin_docs_map};

pub async fn conversation_view(
    session: &Session,
    conversation_id: ConversationId,
    window: ConversationWindow,
) -> Result<ConversationView, HarnessError> {
    let validated = ValidatedWindow::try_from(window)?;
    let Some(conversation) = session.get_conversation(conversation_id).await? else {
        return Err(HarnessError::Session(SessionError::ConversationNotFound {
            id: conversation_id,
        }));
    };
    let visible = load_visible_entries(session, conversation_id, None).await?;
    let docs = read_builtin_docs_map(session, conversation_id).await?;

    let start_idx = match validated.from_entry() {
        Some(from_id) => {
            let pos = visible.partition_point(|e| e.id < from_id);
            let tail_len = visible.len().saturating_sub(pos);
            if tail_len <= validated.max() {
                pos
            } else {
                visible.len().saturating_sub(validated.min())
            }
        }
        None => visible.len().saturating_sub(validated.min()),
    };

    let before = (start_idx > 0)
        .then(|| visible.get(start_idx.saturating_sub(1)).map(|e| e.id))
        .flatten();
    let entries = visible.get(start_idx..).unwrap_or_default().to_vec();

    Ok(ConversationView {
        conversation,
        entries,
        before,
        docs,
    })
}
