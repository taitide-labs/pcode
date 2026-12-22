use pcode_durable_engine::{ConversationId, EntryDraft, EntryHead, Session};
use pcode_harness_domain::{ENTRY_RESET, HarnessError, ModelMessage};
use pcode_harness_public::{HarnessSettings, SubmitDraft, SubmitOutcome};

use super::submit::submit;

pub async fn reset_conversation(
    session: &Session,
    settings: &HarnessSettings,
    conversation_id: ConversationId,
    handoff: Option<String>,
) -> Result<SubmitOutcome, HarnessError> {
    let model = handoff.map(|text| vec![ModelMessage::User { content: text }.to_json()]);
    submit(
        session,
        settings,
        conversation_id,
        SubmitDraft::Write {
            draft: EntryDraft {
                kind: ENTRY_RESET.to_owned(),
                model,
                data: None,
                head: Some(EntryHead::SelfEntry),
                edits: Vec::new(),
                by_task_id: None,
            },
            request_id: None,
            notify: None,
        },
    )
    .await
}
