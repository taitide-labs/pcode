//! Conversation lifecycle write commands (create, fork, configure, atomic abort, reset).

use pcode_harness_domain::{
    DOC_AGENT, DOC_INBOX, ENTRY_RESET, HarnessError, InboxState, ModelMessage, agent_doc_spec,
    inbox_doc_spec, withdraw_on_abort,
};
use pcode_harness_public::{
    AgentState, ConversationAbortResult, HarnessSettings, SubmitDraft, SubmitOutcome,
    WithdrawnInput,
};
use pcode_session::{
    CommitOptions, ConversationId, ConversationOwnership, EntryDraft, EntryHead, EntryId, Session,
    SubmissionStatus, TaskEnvelopeData, TaskScheduler, TaskStatus,
    ordinary_conversation_live_tasks,
};

use crate::doc_ops::{
    conv_doc_addr, create_builtin_docs_for_new_conversation, load_candidate_submissions,
    read_candidate_doc_typed, settle_submission, write_doc_diff,
};

use super::submit::submit;

/// Creates a new Harness conversation with all 5 built-in documents.
///
/// For `Task`-owned conversations when `agent` is `None`, performs a one-time copy of the owner
/// conversation's persisted `pcode.agent`.
pub async fn create_conversation(
    session: &Session,
    ownership: ConversationOwnership,
    agent: Option<AgentState>,
) -> Result<ConversationId, HarnessError> {
    let now_ms = session.clock().now_ms();
    let cid = session
        .commit(CommitOptions::default(), async move |tx| {
            tx.write(move |w| {
                let effective_agent = if agent.is_some() {
                    agent
                } else if let ConversationOwnership::Task(ref owner) = ownership {
                    let inherited: AgentState =
                        read_candidate_doc_typed(w, owner.conversation_id, DOC_AGENT)?;
                    Some(inherited)
                } else {
                    None
                };
                let cid = w.create_conversation(ownership)?;
                create_builtin_docs_for_new_conversation(
                    w,
                    cid,
                    effective_agent.as_ref(),
                    true,
                    now_ms,
                )?;
                Ok(cid)
            })
        })
        .await?;
    Ok(cid)
}

/// Forks a conversation at `at_entry_id`, preserving `AsOf` `pcode.agent` and fresh live/inbox/usage/provider docs.
pub async fn fork_conversation(
    session: &Session,
    parent_id: ConversationId,
    at_entry_id: EntryId,
    ownership: ConversationOwnership,
) -> Result<ConversationId, HarnessError> {
    let now_ms = session.clock().now_ms();
    let cid = session
        .commit(CommitOptions::default(), async move |tx| {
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

/// Updates `pcode.agent` configuration for `conversation_id`.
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

/// Atomically withdraws non-kept queued inputs and marks live tasks for cancellation in a single
/// commit.
pub async fn abort_conversation(
    scheduler: &TaskScheduler,
    conversation_id: ConversationId,
    include_background: bool,
) -> Result<ConversationAbortResult, HarnessError> {
    let session = scheduler.session();
    let now_ms = session.clock().now_ms();
    let all_tasks = session.scan_all_tasks().await?;
    let all_convs = session.scan_all_conversations().await?;
    let target_ids = ordinary_conversation_live_tasks(
        conversation_id,
        include_background,
        &all_tasks,
        &all_convs,
    );

    let (withdrawn, aborted_tasks) = session
        .commit(CommitOptions::default(), async move |tx| {
            let _conv = tx.conversation(conversation_id).await?;
            let mut fetched_tasks = Vec::with_capacity(target_ids.len());
            for tid in target_ids {
                if let Some(rec) = tx.task(tid).await? {
                    fetched_tasks.push(rec);
                }
            }
            tx.write(move |w| {
                let inbox: InboxState = read_candidate_doc_typed(w, conversation_id, DOC_INBOX)?;
                let (to_withdraw, retained) = withdraw_on_abort(&inbox);
                let mut withdrawn = Vec::with_capacity(to_withdraw.len());
                if !to_withdraw.is_empty() {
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
                    for item in to_withdraw {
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
                        withdrawn.push(WithdrawnInput {
                            conversation_id,
                            item,
                        });
                    }
                }

                let mut marked = Vec::new();
                for mut rec in fetched_tasks {
                    if rec.status == TaskStatus::Terminal {
                        continue;
                    }
                    let mut env = TaskEnvelopeData::from_record(&rec)?;
                    let upgrading = rec.abort_requested
                        && env.abort_reason == Some(pcode_session::AbortReason::Restart);
                    if !rec.abort_requested || upgrading {
                        rec.abort_requested = true;
                        rec.restarts = 0;
                        env.abort_reason = None;
                        env.write_into(&mut rec)?;
                        w.upsert_task(rec.clone())?;
                        marked.push(rec.id);
                    }
                }
                Ok((withdrawn, marked))
            })
        })
        .await?;

    Ok(ConversationAbortResult {
        withdrawn,
        aborted_tasks,
    })
}

/// Submits a `pcode.reset` write with `head: SelfEntry` and optional handoff text.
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
