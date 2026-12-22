use pcode_durable_engine::{CommitOptions, Session, SubmissionId, SubmissionStatus};
use pcode_harness_domain::{DOC_INBOX, HarnessError, InboxState, UnansweredReason, inbox_doc_spec};

use crate::shared::doc_ops::{read_candidate_doc_typed, settle_submission, write_doc_diff};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AbortSubmissionResult {
    Withdrawn,
    AlreadyPlaced,
    Settled,
    NotFound,
}

pub async fn abort_submission(
    session: &Session,
    submission_id: SubmissionId,
) -> Result<AbortSubmissionResult, HarnessError> {
    let now_ms = session.clock().now_ms();
    session
        .commit(CommitOptions::default(), async move |tx| {
            let Some(sub) = tx.submission(submission_id).await? else {
                return Ok(tx.read_only(AbortSubmissionResult::NotFound));
            };
            match sub.status {
                SubmissionStatus::Placed => {
                    return Ok(tx.read_only(AbortSubmissionResult::AlreadyPlaced));
                }
                SubmissionStatus::Done | SubmissionStatus::Unanswered => {
                    return Ok(tx.read_only(AbortSubmissionResult::Settled));
                }
                SubmissionStatus::Queued => {}
            }
            let cid = sub.conversation_id;
            tx.write(move |w| {
                let mut inbox: InboxState = read_candidate_doc_typed(w, cid, DOC_INBOX)?;
                inbox.items.retain(|it| it.submission_id() != submission_id);
                write_doc_diff(w, cid, &inbox_doc_spec(), &inbox)?;
                settle_submission(
                    w,
                    sub,
                    SubmissionStatus::Unanswered,
                    None,
                    Some(UnansweredReason::Aborted.as_str()),
                    now_ms,
                )?;
                Ok(AbortSubmissionResult::Withdrawn)
            })
        })
        .await
        .map_err(HarnessError::from)
}
