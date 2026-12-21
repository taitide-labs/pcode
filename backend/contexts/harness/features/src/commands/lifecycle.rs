//! Conversation lifecycle write commands (create, fork, configure, abort, reset).

use pcode_harness_domain::{
    DOC_INBOX, ENTRY_RESET, HarnessError, InboxState, ModelMessage, agent_doc_spec, inbox_doc_spec,
    withdraw_on_abort,
};
use pcode_harness_public::{
    AgentState, ConversationAbortResult, HarnessSettings, SubmitDraft, SubmitOutcome,
    WithdrawnInput,
};
use pcode_session::{
    CommitOptions, ConversationId, ConversationOwnership, EntryDraft, EntryHead, EntryId, Session,
    SubmissionStatus, TaskScheduler,
};

use crate::doc_ops::{
    conv_doc_addr, create_builtin_docs_for_new_conversation, load_candidate_submissions,
    read_candidate_doc_typed, settle_submission, write_doc_diff,
};

use super::submit::submit;

/// Creates a new Harness conversation with all 5 built-in documents (`spec.md §2.2`).
pub async fn create_conversation(
    session: &Session,
    ownership: ConversationOwnership,
    agent: Option<AgentState>,
) -> Result<ConversationId, HarnessError> {
    let cid = session
        .commit(CommitOptions::default(), async move |tx| {
            tx.write(move |w| {
                let cid = w.create_conversation(ownership)?;
                create_builtin_docs_for_new_conversation(w, cid, agent.as_ref(), true)?;
                Ok(cid)
            })
        })
        .await?;
    Ok(cid)
}

/// Forks a conversation at `at_entry_id`, preserving `AsOf` `pi.agent` and fresh live/inbox/usage docs.
pub async fn fork_conversation(
    session: &Session,
    parent_id: ConversationId,
    at_entry_id: EntryId,
    ownership: ConversationOwnership,
) -> Result<ConversationId, HarnessError> {
    let cid = session
        .commit(CommitOptions::default(), async move |tx| {
            tx.write(move |w| {
                let child_id = w.fork_conversation(parent_id, at_entry_id, ownership)?;
                let has_agent = w
                    .find_doc_id(&conv_doc_addr(child_id, "pi.agent"))?
                    .is_some();
                create_builtin_docs_for_new_conversation(w, child_id, None, !has_agent)?;
                Ok(child_id)
            })
        })
        .await?;
    Ok(cid)
}

/// Updates `pi.agent` configuration for `conversation_id`.
pub async fn configure_agent(
    session: &Session,
    conversation_id: ConversationId,
    agent: AgentState,
) -> Result<(), HarnessError> {
    session
        .commit(CommitOptions::default(), async move |tx| {
            let _conv = tx.conversation(conversation_id).await?;
            tx.write(move |w| write_doc_diff(w, conversation_id, &agent_doc_spec(), &agent))
        })
        .await?;
    Ok(())
}

/// Atomically withdraws non-kept queued inputs and marks live tasks for cancellation (`spec.md §5.4, §6`).
pub async fn abort_conversation(
    scheduler: &TaskScheduler,
    conversation_id: ConversationId,
    include_background: bool,
) -> Result<ConversationAbortResult, HarnessError> {
    let session = scheduler.session();
    let now_ms = session.clock().now_ms();
    let withdrawn = session
        .commit(CommitOptions::default(), async move |tx| {
            let _conv = tx.conversation(conversation_id).await?;
            tx.write(move |w| {
                let inbox: InboxState = read_candidate_doc_typed(w, conversation_id, DOC_INBOX)?;
                let (to_withdraw, retained) = withdraw_on_abort(&inbox);
                if to_withdraw.is_empty() {
                    return Ok(Vec::new());
                }
                let subs = load_candidate_submissions(
                    w,
                    to_withdraw
                        .iter()
                        .map(pcode_harness_public::InboxItem::submission_id),
                )?;
                write_doc_diff(
                    w,
                    conversation_id,
                    &inbox_doc_spec(),
                    &InboxState { items: retained },
                )?;
                for item in &to_withdraw {
                    if let Some(sub) = subs.get(&item.submission_id()).cloned() {
                        settle_submission(
                            w,
                            sub,
                            SubmissionStatus::Unanswered,
                            None,
                            Some("aborted"),
                            now_ms,
                        )?;
                    }
                }
                Ok(to_withdraw
                    .into_iter()
                    .map(|item| WithdrawnInput {
                        conversation_id,
                        item,
                    })
                    .collect())
            })
        })
        .await?;

    let aborted_tasks = scheduler
        .abort_conversation(conversation_id, include_background)
        .await?;
    Ok(ConversationAbortResult {
        withdrawn,
        aborted_tasks,
    })
}

/// Submits a `pi.reset` write with `head: SelfEntry` and optional handoff text.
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
