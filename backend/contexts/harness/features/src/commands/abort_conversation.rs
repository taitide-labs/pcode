use pcode_durable_engine::{
    AbortReason, CommitOptions, ConversationId, SubmissionStatus, TaskEnvelopeData, TaskScheduler,
    TaskStatus, ordinary_conversation_live_tasks,
};
use pcode_harness_domain::{
    DOC_INBOX, HarnessError, InboxState, UnansweredReason, inbox_doc_spec, withdraw_on_abort,
};
use pcode_harness_public::{ConversationAbortResult, InboxItem, WithdrawnInput};

use crate::shared::doc_ops::{
    load_candidate_submissions, read_candidate_doc_typed, settle_submission, write_doc_diff,
};

pub async fn abort_conversation(
    scheduler: &TaskScheduler,
    conversation_id: ConversationId,
    include_background: bool,
) -> Result<ConversationAbortResult, HarnessError> {
    let session = scheduler.session();
    let now_ms = session.clock().now_ms();

    let (mut withdrawn, aborted_tasks) = session
        .commit(CommitOptions::default(), async move |tx| {
            let Some(_conv) = tx.conversation(conversation_id).await? else {
                return Err(pcode_durable_engine::SessionError::ConversationNotFound {
                    id: conversation_id,
                });
            };
            tx.write(move |w| {
                let all_tasks = w.collect_candidate_tasks()?;
                let all_convs = w.collect_candidate_conversations()?;
                let target_ids = ordinary_conversation_live_tasks(
                    conversation_id,
                    include_background,
                    &all_tasks,
                    &all_convs,
                );

                let inbox: InboxState = read_candidate_doc_typed(w, conversation_id, DOC_INBOX)?;
                let (to_withdraw, retained) = withdraw_on_abort(&inbox);
                let mut withdrawn = Vec::with_capacity(to_withdraw.len());
                if !to_withdraw.is_empty() {
                    let subs = load_candidate_submissions(
                        w,
                        to_withdraw.iter().map(InboxItem::submission_id),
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
                                Some(UnansweredReason::Aborted.as_str()),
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
                for tid in target_ids {
                    let Some(mut rec) = w.candidate_task(tid)? else {
                        continue;
                    };
                    if rec.status == TaskStatus::Terminal {
                        continue;
                    }
                    let mut env = TaskEnvelopeData::from_record(&rec)?;
                    let upgrading =
                        rec.abort_requested && env.abort_reason == Some(AbortReason::Restart);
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

    let _reconciled = scheduler.reconcile().await?;
    withdrawn.sort_by_key(|w| (w.conversation_id, w.item.submission_id()));
    Ok(ConversationAbortResult {
        withdrawn,
        aborted_tasks,
    })
}
