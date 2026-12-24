use pcode_delta::JsonValue;
use pcode_durable_engine::{
    CommitOptions, ConversationId, EntryDraft, EntryHead, EntryId, NextTaskState, SessionError,
    SubmissionStatus, TaskId, TaskOutcome, TaskOutcomeError, TaskRecord, TaskRuntime,
};
use pcode_harness_domain::{
    CompactionCheckpoint, CompactionFailure, CompactionRetry, ENTRY_COMPACTION, LiveState,
    ModelMessage, ModelUsage, is_stale_head_write, live_doc_spec,
};
use pcode_harness_public::{CompactionReason, CompactionResult, SubmitDraft};
use pcode_model::ModelRef;
use serde_json::json;

use crate::commands::{commit_admit, prepare_admit};
use crate::shared::doc_ops::{mutate_doc_in_tx, record_model_usage_in_tx};

use super::{CompactionRetryRequest, CompactionTaskHandler, SummarizeTransition};

pub(super) fn encode_result(res: &CompactionResult) -> JsonValue {
    serde_json::to_value(res).unwrap_or_else(|_| json!({}))
}

pub(super) fn resolve_locked_model(locked: ModelRef, fallback: &ModelRef) -> ModelRef {
    if locked.provider().trim().is_empty() || locked.model_id().trim().is_empty() {
        fallback.clone()
    } else {
        locked
    }
}

impl CompactionTaskHandler {
    pub(super) async fn complete_and_cleanup(
        &self,
        cid: ConversationId,
        tid: TaskId,
        result: CompactionResult,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let payload = encode_result(&result);
        runtime
            .commit(CommitOptions::default(), move |w, _cur| {
                mutate_doc_in_tx::<LiveState, _, _>(w, cid, &live_doc_spec(), |live| {
                    let _removed = live.remove_compaction(tid);
                    if result.entry_id.is_some() {
                        live.compaction_failure = None;
                    }
                    Ok(())
                })?;
                Ok(Some(NextTaskState::Terminal {
                    outcome: TaskOutcome::Completed { result: payload },
                }))
            })
            .await
    }

    pub(super) async fn fail_and_cleanup(
        &self,
        cid: ConversationId,
        tid: TaskId,
        trigger: CompactionReason,
        message: String,
        usage_model: Option<(String, ModelUsage)>,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        runtime
            .commit(CommitOptions::default(), move |w, _cur| {
                if let Some((ref model_key, usage)) = usage_model {
                    record_model_usage_in_tx(w, cid, model_key, usage)?;
                }
                mutate_doc_in_tx::<LiveState, _, _>(w, cid, &live_doc_spec(), |live| {
                    let _removed = live.remove_compaction(tid);
                    live.compaction_failure = Some(CompactionFailure {
                        task_id: tid,
                        trigger,
                        error: message.clone(),
                    });
                    Ok(())
                })?;
                Ok(Some(NextTaskState::Terminal {
                    outcome: TaskOutcome::Failed {
                        error: TaskOutcomeError {
                            message,
                            detail: None,
                        },
                        result: None,
                    },
                }))
            })
            .await
    }

    pub(super) async fn place_summary(
        &self,
        task: &TaskRecord,
        first_kept: EntryId,
        summary_text: String,
        usage_model: Option<(String, ModelUsage)>,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let cid = task.conversation_id;
        let tid = task.id;
        let blocking = task.owner_task_id.is_some();

        let summary_draft = EntryDraft {
            kind: ENTRY_COMPACTION.to_owned(),
            model: Some(vec![ModelMessage::user_text(summary_text)]),
            data: Some(json!({ "firstKept": first_kept.get() })),
            head: Some(EntryHead::Entry(first_kept)),
            edits: Vec::new(),
            by_task_id: Some(tid),
        };

        if blocking {
            return self
                .place_blocking_summary(cid, tid, first_kept, summary_draft, usage_model, runtime)
                .await;
        }
        self.place_background_summary(cid, tid, summary_draft, usage_model, runtime)
            .await
    }

    async fn place_blocking_summary(
        &self,
        cid: ConversationId,
        tid: TaskId,
        first_kept: EntryId,
        summary_draft: EntryDraft,
        usage_model: Option<(String, ModelUsage)>,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        runtime
            .commit(CommitOptions::default(), move |w, _cur| {
                if let Some((ref model_key, usage)) = usage_model {
                    record_model_usage_in_tx(w, cid, model_key, usage)?;
                }
                let active_start = w.latest_active_head(cid)?;
                let stale = is_stale_head_write(Some(EntryHead::Entry(first_kept)), active_start);
                let res = if stale {
                    CompactionResult {
                        entry_id: None,
                        submission_id: None,
                        skipped: true,
                    }
                } else {
                    let eid = w.append_entry(cid, summary_draft)?;
                    CompactionResult {
                        entry_id: Some(eid),
                        submission_id: None,
                        skipped: false,
                    }
                };
                mutate_doc_in_tx::<LiveState, _, _>(w, cid, &live_doc_spec(), |live| {
                    let _removed = live.remove_compaction(tid);
                    if res.entry_id.is_some() {
                        live.compaction_failure = None;
                    }
                    Ok(())
                })?;
                Ok(Some(NextTaskState::Terminal {
                    outcome: TaskOutcome::Completed {
                        result: encode_result(&res),
                    },
                }))
            })
            .await
    }

    async fn place_background_summary(
        &self,
        cid: ConversationId,
        tid: TaskId,
        summary_draft: EntryDraft,
        usage_model: Option<(String, ModelUsage)>,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let settings = self.settings.clone();
        let now_ms = runtime.now_ms();
        let write_submit = SubmitDraft::Write {
            draft: summary_draft,
            request_id: Some(format!("compaction:{}", tid.get())),
            notify: None,
        };
        runtime
            .commit_with_read(
                CommitOptions::default(),
                move |tx, _cur| {
                    prepare_admit(tx, &settings, cid, write_submit)
                        .map(|p| p.with_now_ms(now_ms))
                        .map_err(|err| SessionError::InvalidTaskState {
                            detail: err.to_string(),
                        })
                },
                move |w, _cur, prepared| {
                    if let Some((ref model_key, usage)) = usage_model {
                        record_model_usage_in_tx(w, cid, model_key, usage)?;
                    }
                    let outcome = commit_admit(w, prepared).map_err(|err| {
                        SessionError::InvalidTaskState {
                            detail: err.to_string(),
                        }
                    })?;
                    mutate_doc_in_tx::<LiveState, _, _>(w, cid, &live_doc_spec(), |live| {
                        let _removed = live.remove_compaction(tid);
                        if outcome.entry_id.is_some() {
                            live.compaction_failure = None;
                        }
                        Ok(())
                    })?;
                    let res = CompactionResult {
                        entry_id: outcome.entry_id,
                        submission_id: Some(outcome.submission_id),
                        skipped: outcome.status == SubmissionStatus::Unanswered,
                    };
                    Ok((
                        (),
                        Some(NextTaskState::Terminal {
                            outcome: TaskOutcome::Completed {
                                result: encode_result(&res),
                            },
                        }),
                    ))
                },
            )
            .await
    }

    pub(super) async fn schedule_compaction_retry(
        &self,
        cid: ConversationId,
        tid: TaskId,
        retry: CompactionRetryRequest,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let from_ms = runtime.now_ms();
        let delay = self
            .settings
            .retry
            .delay_ms(retry.attempt.saturating_sub(1));
        let until = from_ms.saturating_add(delay);
        let next_attempt = retry.attempt.saturating_add(1);
        let cp = CompactionCheckpoint::Retry {
            tail: retry.tail,
            first_kept: retry.first_kept,
            attempt: next_attempt,
            until,
            error: retry.detail.clone(),
            model: retry.model,
            thinking_level: retry.thinking_level,
        }
        .to_json()?;
        let detail = retry.detail;
        runtime
            .commit(CommitOptions::default(), move |w, _cur| {
                mutate_doc_in_tx::<LiveState, _, _>(w, cid, &live_doc_spec(), |live| {
                    if let Some(slot) = live.compactions.iter_mut().find(|c| c.task_id == tid) {
                        slot.attempt = next_attempt;
                        slot.retry = Some(CompactionRetry {
                            from: from_ms,
                            at: until,
                            error: detail,
                        });
                    }
                    Ok(())
                })?;
                Ok(Some(NextTaskState::Sleeping {
                    checkpoint: cp,
                    until: Some(until),
                    signals: Vec::new(),
                }))
            })
            .await
    }

    pub(super) async fn run_retry(
        &self,
        task: &TaskRecord,
        transition: SummarizeTransition,
        runtime: &TaskRuntime,
    ) -> Result<(), SessionError> {
        let cid = task.conversation_id;
        let tid = task.id;
        let cp = CompactionCheckpoint::Summarize {
            tail: transition.tail,
            first_kept: transition.first_kept,
            attempt: transition.attempt,
            model: transition.model,
            thinking_level: transition.thinking_level,
        }
        .to_json()?;
        runtime
            .commit(CommitOptions::default(), move |w, _cur| {
                mutate_doc_in_tx::<LiveState, _, _>(w, cid, &live_doc_spec(), |live| {
                    if let Some(slot) = live.compactions.iter_mut().find(|c| c.task_id == tid) {
                        slot.retry = None;
                    }
                    Ok(())
                })?;
                Ok(Some(NextTaskState::Running { checkpoint: cp }))
            })
            .await
    }
}
