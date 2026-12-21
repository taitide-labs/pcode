//! Compaction task admission registering live status in `pi.live.compactions` (`spec.md §8.7`).

use pcode_harness_domain::{
    CompactionCheckpoint, CompactionStatus, CompactionTaskInput, HarnessError, LiveState,
    TASK_COMPACTION, live_doc_spec,
};
use pcode_harness_public::CompactionReason;
use pcode_session::{
    CommitOptions, ConversationId, Session, SessionError, TaskCreateOptions, TaskId, TaskOwnership,
    WriteTx,
};

use crate::doc_ops::mutate_doc_in_tx;

/// Creates a `pi.compaction` v1 task inside `w` and atomically registers it in `pi.live.compactions`.
pub fn spawn_compaction_in_tx(
    w: &mut WriteTx<'_>,
    conversation_id: ConversationId,
    ownership: TaskOwnership,
    reason: CompactionReason,
    instructions: Option<String>,
) -> Result<TaskId, SessionError> {
    let blocking = matches!(ownership, TaskOwnership::Task(_));
    let input = serde_json::to_value(CompactionTaskInput {
        reason,
        instructions,
    })
    .map_err(|err| SessionError::InvalidTaskState {
        detail: err.to_string(),
    })?;
    let cp = CompactionCheckpoint::Select.to_json()?;
    let task_id = w.create_task(
        TASK_COMPACTION,
        1,
        input,
        cp,
        &TaskCreateOptions {
            ownership,
            conversation_id,
            background: !blocking,
            abandon_on_restart: false,
        },
    )?;
    mutate_doc_in_tx::<LiveState, _, _>(w, conversation_id, &live_doc_spec(), move |live| {
        live.upsert_compaction(CompactionStatus {
            task_id,
            trigger: reason,
            blocking,
            attempt: 1,
            retry: None,
        });
        Ok(())
    })?;
    Ok(task_id)
}

/// Starts a conversation-owned (non-blocking) `pi.compaction` task (`spec.md §8.7`).
pub async fn start_compaction(
    session: &Session,
    conversation_id: ConversationId,
    reason: CompactionReason,
    instructions: Option<String>,
) -> Result<TaskId, HarnessError> {
    let task_id = session
        .commit(CommitOptions::default(), async move |tx| {
            let Some(_conv) = tx.conversation(conversation_id).await? else {
                return Err(SessionError::ConversationNotFound {
                    id: conversation_id,
                });
            };
            tx.write(move |w| {
                spawn_compaction_in_tx(
                    w,
                    conversation_id,
                    TaskOwnership::Conversation,
                    reason,
                    instructions,
                )
            })
        })
        .await?;
    Ok(task_id)
}
