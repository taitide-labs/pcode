//! CQRS write slices (conversation lifecycle, agent configure, submit, abort, compact, reset).

mod submit;

use pcode_harness_domain::{
    DOC_INBOX, ENTRY_RESET, HarnessError, InboxState, TASK_COMPACTION, agent_doc_spec,
    inbox_doc_spec, withdraw_on_abort,
};
use pcode_harness_public::{
    AgentState, CompactionReason, ConversationAbortResult, HarnessSettings, SubmitDraft,
    SubmitOutcome, WithdrawnInput,
};
use pcode_session::{
    CommitOptions, ConversationId, ConversationOwnership, EntryDraft, EntryHead, EntryId, Session,
    SubmissionStatus, TaskCreateOptions, TaskId, TaskOwnership, TaskScheduler,
};
use serde_json::json;

use crate::doc_ops::{
    conv_doc_addr, create_builtin_docs_for_new_conversation, parse_doc_or_default,
    replace_doc_typed, settle_submission,
};

pub use self::submit::{BoundaryApplied, BoundaryParams, apply_boundary_in_tx, submit};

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

/// Forks a conversation at `at_entry_id`, preserving `AsOf` `pi.agent` and fresh `pi.live`/`pi.inbox`/`pi.usage`.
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
            tx.write(move |w| replace_doc_typed(w, conversation_id, &agent_doc_spec(), &agent))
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
            let inbox_doc = tx
                .find_doc(&conv_doc_addr(conversation_id, DOC_INBOX))
                .await?;
            let inbox: InboxState = parse_doc_or_default(inbox_doc.as_ref());
            let (to_withdraw, retained) = withdraw_on_abort(&inbox);
            if to_withdraw.is_empty() {
                return Ok(tx.read_only(Vec::new()));
            }
            let mut sub_records = Vec::with_capacity(to_withdraw.len());
            for item in &to_withdraw {
                if let Some(sub) = tx.submission(item.submission_id()).await? {
                    sub_records.push(sub);
                }
            }
            tx.write(move |w| {
                replace_doc_typed(
                    w,
                    conversation_id,
                    &inbox_doc_spec(),
                    &InboxState { items: retained },
                )?;
                for sub in sub_records {
                    settle_submission(
                        w,
                        sub,
                        SubmissionStatus::Withdrawn,
                        None,
                        Some("aborted"),
                        now_ms,
                    )?;
                }
                let out: Vec<WithdrawnInput> = to_withdraw
                    .into_iter()
                    .map(|item| WithdrawnInput {
                        conversation_id,
                        item,
                    })
                    .collect();
                Ok(out)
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

/// Triggers a manual or background `pi.compaction` task (`spec.md §8.7`).
pub async fn start_compaction(
    session: &Session,
    conversation_id: ConversationId,
    reason: CompactionReason,
    instructions: Option<String>,
) -> Result<TaskId, HarnessError> {
    let background = matches!(reason, CompactionReason::Threshold);
    let tid = session
        .commit(CommitOptions::default(), async move |tx| {
            let _conv = tx.conversation(conversation_id).await?;
            tx.write(move |w| {
                w.create_task(
                    TASK_COMPACTION,
                    1,
                    json!({ "reason": reason, "instructions": instructions }),
                    json!({ "phase": "select" }),
                    &TaskCreateOptions {
                        ownership: TaskOwnership::Conversation,
                        conversation_id,
                        background,
                        abandon_on_restart: false,
                    },
                )
            })
        })
        .await?;
    Ok(tid)
}

/// Appends or queues a `pi.reset` (`head: SelfEntry`) entry (`spec.md §2.2, §6`).
pub async fn reset_conversation(
    session: &Session,
    settings: &HarnessSettings,
    conversation_id: ConversationId,
    handoff: Option<String>,
) -> Result<SubmitOutcome, HarnessError> {
    let model = handoff.map(|text| vec![json!({ "role": "user", "content": text })]);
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
