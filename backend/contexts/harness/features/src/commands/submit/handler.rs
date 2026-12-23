use pcode_contracts_core::{OnAbortPolicy, SubmissionNotify, WhenBusy, WhenIdle};
use pcode_durable_engine::{
    CommitOptions, ConversationId, ConversationRecord, EntryDraft, EntryId, EntryQuery, ReadTx,
    ScanOrder, Session, SessionError, SubmissionId, SubmissionRecord, SubmissionStatus, WriteTx,
};
use pcode_harness_domain::{
    BoundaryKind, ConversationActivity, EntryKind, HarnessError, InboxQueueState, InboxState,
    InputAdmissionDecision, LiveState, QueuedInputMode, RequestId, RunState, SubmissionKind,
    UnansweredReason, UserContentBlock, WriteAdmissionDecision, WriteHeadState, WriteKind,
    decide_input_admission, decide_write_admission, encode_entry_draft, has_queued_reset,
    inbox_doc_spec, is_stale_head_write, live_doc_spec,
};
use pcode_harness_public::{HarnessSettings, InboxItem, SubmitDraft, SubmitOutcome};
use serde_json::json;
use std::collections::BTreeSet;

use crate::shared::doc_ops::{
    append_user_input_entry, extract_answer_entry_id, load_candidate_submissions,
    read_candidate_live_and_inbox, settle_submission, spawn_generation_task, write_doc_diff,
};

use super::workflow::{BoundaryParams, apply_boundary_in_tx};

fn draft_kind(draft: &SubmitDraft) -> Result<SubmissionKind, HarnessError> {
    match draft {
        SubmitDraft::Input { .. } => Ok(SubmissionKind::Input),
        SubmitDraft::Write { .. } => Ok(SubmissionKind::Write),
        SubmitDraft::Continue { .. } => Ok(SubmissionKind::Continue),
        _ => Err(HarnessError::InvalidEntryKind {
            detail: "unsupported submit draft variant".to_owned(),
        }),
    }
}

fn draft_request_id(draft: &SubmitDraft) -> Option<&str> {
    match draft {
        SubmitDraft::Input { request_id, .. }
        | SubmitDraft::Write { request_id, .. }
        | SubmitDraft::Continue { request_id, .. } => request_id.as_deref(),
        _ => None,
    }
}

fn submission_data(notify: Option<&SubmissionNotify>) -> serde_json::Value {
    match notify {
        Some(n) => json!({ "notify": n }),
        None => json!({}),
    }
}

fn validate_draft(draft: &SubmitDraft) -> Result<(), HarnessError> {
    let _kind = draft_kind(draft)?;
    if let Some(req_id) = draft_request_id(draft) {
        let _validated_req = RequestId::try_new(req_id.to_owned())?;
    }
    match draft {
        SubmitDraft::Input {
            entry_kind: Some(kind),
            ..
        } => {
            let _validated = EntryKind::try_new(kind.clone())?;
            Ok(())
        }
        SubmitDraft::Write { draft, .. } => {
            let _validated = EntryKind::try_new(draft.kind.clone())?;
            Ok(())
        }
        SubmitDraft::Input {
            entry_kind: None, ..
        }
        | SubmitDraft::Continue { .. }
        | _ => Ok(()),
    }
}

async fn latest_active_head_in_chain(
    tx: &ReadTx<'_>,
    start: &ConversationRecord,
) -> Result<Option<EntryId>, SessionError> {
    if let Some(head) = tx.latest_active_head(start.id).await? {
        return Ok(Some(head));
    }
    let mut visited = BTreeSet::new();
    visited.insert(start.id);
    let mut current_parent = start.parent.clone();
    let mut bound: Option<EntryId> = None;

    while let Some(parent) = current_parent {
        if !visited.insert(parent.conversation_id) {
            break;
        }
        let effective_max = match bound {
            Some(prev) => Some(prev.min(parent.at)),
            None => Some(parent.at),
        };
        bound = effective_max;
        let mut cursor = None;
        loop {
            let page = tx
                .scan_entries(
                    &EntryQuery {
                        conversation_id: parent.conversation_id,
                        min_entry_id: None,
                        max_entry_id: effective_max,
                        order: ScanOrder::Descending,
                    },
                    128,
                    cursor,
                )
                .await?;
            for entry in &page.items {
                if let Some(head) = entry.head {
                    return Ok(Some(head));
                }
            }
            match page.next {
                Some(next) => cursor = Some(next),
                None => break,
            }
        }
        current_parent = tx
            .conversation(parent.conversation_id)
            .await?
            .and_then(|c| c.parent);
    }
    Ok(None)
}

#[derive(Debug, Clone)]
enum PreparedAdmissionInner {
    Deduplicated(SubmitOutcome),
    Ready(Box<ReadyAdmission>),
}

#[derive(Debug, Clone)]
struct ReadyAdmission {
    conversation_id: ConversationId,
    settings: HarnessSettings,
    active_start: Option<EntryId>,
    draft: SubmitDraft,
    now_ms: u64,
}

#[derive(Debug, Clone)]
pub struct PreparedAdmission {
    inner: PreparedAdmissionInner,
}

impl PreparedAdmission {
    #[must_use]
    pub const fn is_deduplicated(&self) -> bool {
        matches!(self.inner, PreparedAdmissionInner::Deduplicated(_))
    }

    #[must_use]
    pub fn with_now_ms(mut self, now_ms: u64) -> Self {
        if let PreparedAdmissionInner::Ready(ref mut ready) = self.inner {
            ready.now_ms = now_ms;
        }
        self
    }

    pub fn for_new_conversation(
        conversation_id: ConversationId,
        settings: &HarnessSettings,
        draft: SubmitDraft,
        now_ms: u64,
    ) -> Result<Self, HarnessError> {
        validate_draft(&draft)?;
        Ok(Self {
            inner: PreparedAdmissionInner::Ready(Box::new(ReadyAdmission {
                conversation_id,
                settings: settings.clone(),
                active_start: None,
                draft,
                now_ms,
            })),
        })
    }

    fn into_deduplicated(self) -> Result<SubmitOutcome, Self> {
        match self.inner {
            PreparedAdmissionInner::Deduplicated(outcome) => Ok(outcome),
            ready @ PreparedAdmissionInner::Ready(_) => Err(Self { inner: ready }),
        }
    }
}

pub async fn prepare_admit(
    tx: &ReadTx<'_>,
    settings: &HarnessSettings,
    conversation_id: ConversationId,
    draft: SubmitDraft,
) -> Result<PreparedAdmission, HarnessError> {
    validate_draft(&draft)?;
    let expected_kind = draft_kind(&draft)?;
    let Some(conv) = tx.conversation(conversation_id).await? else {
        return Err(HarnessError::Session(SessionError::ConversationNotFound {
            id: conversation_id,
        }));
    };
    if let Some(req_id) = draft_request_id(&draft)
        && let Some(existing) = tx.submission_by_request_id(conversation_id, req_id).await?
    {
        if SubmissionKind::parse(&existing.kind) != Some(expected_kind) {
            return Err(HarnessError::RequestIdConflict {
                request_id: req_id.to_owned(),
            });
        }
        return Ok(PreparedAdmission {
            inner: PreparedAdmissionInner::Deduplicated(SubmitOutcome {
                submission_id: existing.id,
                status: existing.status,
                deduplicated: true,
                entry_id: None,
                run_task_id: None,
            }),
        });
    }

    let active_start = latest_active_head_in_chain(tx, &conv).await?;
    Ok(PreparedAdmission {
        inner: PreparedAdmissionInner::Ready(Box::new(ReadyAdmission {
            conversation_id,
            settings: settings.clone(),
            active_start,
            draft,
            now_ms: 0,
        })),
    })
}

pub fn commit_admit(
    w: &mut WriteTx<'_>,
    prepared: PreparedAdmission,
) -> Result<SubmitOutcome, HarnessError> {
    let ready = match prepared.inner {
        PreparedAdmissionInner::Deduplicated(outcome) => return Ok(outcome),
        PreparedAdmissionInner::Ready(ready) => *ready,
    };
    let cid = ready.conversation_id;
    let staged_head = w.latest_active_head(cid)?;
    let mut active_start = match (ready.active_start, staged_head) {
        (Some(a), Some(b)) => Some(a.max(b)),
        (a, b) => a.or(b),
    };
    let (mut live, mut inbox) = read_candidate_live_and_inbox(w, cid)?;
    let mut ctx = AdmitContext {
        conversation_id: cid,
        live: &mut live,
        inbox: &mut inbox,
        settings: &ready.settings,
        active_start: &mut active_start,
        now_ms: ready.now_ms,
    };
    admit_in_tx(w, &mut ctx, ready.draft)?
}

pub(crate) struct AdmitContext<'a> {
    pub(crate) conversation_id: ConversationId,
    pub(crate) live: &'a mut LiveState,
    pub(crate) inbox: &'a mut InboxState,
    pub(crate) settings: &'a HarnessSettings,
    pub(crate) active_start: &'a mut Option<EntryId>,
    pub(crate) now_ms: u64,
}

impl AdmitContext<'_> {
    const fn activity(&self) -> ConversationActivity {
        match self.live.run {
            Some(_) => ConversationActivity::Busy,
            None => ConversationActivity::Idle,
        }
    }
}

pub async fn submit(
    session: &Session,
    settings: &HarnessSettings,
    conversation_id: ConversationId,
    draft: SubmitDraft,
) -> Result<SubmitOutcome, HarnessError> {
    validate_draft(&draft)?;
    let now_ms = session.clock().now_ms();
    let settings_owned = settings.clone();

    session
        .commit(CommitOptions::default(), async move |tx| {
            let prepared = match prepare_admit(&tx, &settings_owned, conversation_id, draft).await {
                Ok(p) => p.with_now_ms(now_ms),
                Err(HarnessError::Session(err)) => return Err(err),
                Err(err) => return Ok(tx.read_only(Err(err))),
            };
            match prepared.into_deduplicated() {
                Ok(outcome) => Ok(tx.read_only(Ok(outcome))),
                Err(ready) => tx.write(move |w| match commit_admit(w, ready) {
                    Ok(outcome) => Ok(Ok(outcome)),
                    Err(HarnessError::Session(err)) => Err(err),
                    Err(err) => Ok(Err(err)),
                }),
            }
        })
        .await?
}

fn admit_in_tx(
    w: &mut WriteTx<'_>,
    ctx: &mut AdmitContext<'_>,
    draft: SubmitDraft,
) -> Result<Result<SubmitOutcome, HarnessError>, SessionError> {
    match draft {
        SubmitDraft::Input {
            content,
            request_id,
            when_busy,
            when_idle,
            on_abort,
            entry_kind,
            entry_data,
            notify,
        } => admit_input_in_tx(
            w,
            ctx,
            InputDraftParams {
                content,
                request_id,
                when_busy,
                when_idle,
                on_abort,
                entry_kind,
                entry_data,
                notify,
            },
        ),
        SubmitDraft::Write {
            draft: entry_draft,
            request_id,
            notify,
        } => admit_write_in_tx(w, ctx, entry_draft, request_id, notify.as_ref()),
        SubmitDraft::Continue { request_id, notify } => {
            admit_continue_in_tx(w, ctx, request_id, notify.as_ref())
        }
        _ => Ok(Err(HarnessError::InvalidEntryKind {
            detail: "unsupported submit draft variant".to_owned(),
        })),
    }
}

struct InputDraftParams {
    content: Vec<UserContentBlock>,
    request_id: Option<String>,
    when_busy: WhenBusy,
    when_idle: WhenIdle,
    on_abort: OnAbortPolicy,
    entry_kind: Option<String>,
    entry_data: Option<serde_json::Value>,
    notify: Option<SubmissionNotify>,
}

fn enqueue_input_item(
    sid: SubmissionId,
    mode: QueuedInputMode,
    params: InputDraftParams,
) -> InboxItem {
    match mode {
        QueuedInputMode::Steer => InboxItem::Steer {
            id: sid,
            content: params.content,
            entry_kind: params.entry_kind,
            entry_data: params.entry_data,
            on_abort: params.on_abort,
        },
        QueuedInputMode::FollowUp => InboxItem::FollowUp {
            id: sid,
            content: params.content,
            entry_kind: params.entry_kind,
            entry_data: params.entry_data,
            on_abort: params.on_abort,
        },
    }
}

fn admit_idle_behind_inbox_in_tx(
    w: &mut WriteTx<'_>,
    ctx: &mut AdmitContext<'_>,
    sid: SubmissionId,
    params: InputDraftParams,
) -> Result<SubmitOutcome, SessionError> {
    w.upsert_submission(SubmissionRecord {
        id: sid,
        conversation_id: ctx.conversation_id,
        request_id: params.request_id.clone(),
        kind: SubmissionKind::Input.as_str().to_owned(),
        status: SubmissionStatus::Queued,
        data: submission_data(params.notify.as_ref()),
    })?;
    ctx.inbox
        .items
        .push(enqueue_input_item(sid, QueuedInputMode::FollowUp, params));
    let applied = apply_boundary_in_tx(
        w,
        ctx.inbox,
        ctx.active_start,
        &BoundaryParams {
            conversation_id: ctx.conversation_id,
            boundary: BoundaryKind::Final,
            settings: ctx.settings,
            now_ms: ctx.now_ms,
            by_task_id: None,
        },
    )?;
    let run_task_id = if applied.placed_user_ids.is_empty() {
        None
    } else {
        let gen_id = spawn_generation_task(w, ctx.conversation_id)?;
        ctx.live.run = Some(RunState::new_active(
            gen_id,
            applied.placed_user_ids.clone(),
            applied.first_entry_id,
        ));
        ctx.live.run_failure = None;
        write_doc_diff(w, ctx.conversation_id, &live_doc_spec(), ctx.live)?;
        Some(gen_id)
    };
    let status = if applied.placed_user_ids.contains(&sid) {
        SubmissionStatus::Placed
    } else {
        SubmissionStatus::Queued
    };
    Ok(SubmitOutcome {
        submission_id: sid,
        status,
        deduplicated: false,
        entry_id: applied.first_entry_id,
        run_task_id,
    })
}

fn admit_input_in_tx(
    w: &mut WriteTx<'_>,
    ctx: &mut AdmitContext<'_>,
    params: InputDraftParams,
) -> Result<Result<SubmitOutcome, HarnessError>, SessionError> {
    let decision = decide_input_admission(
        ctx.activity(),
        ctx.inbox.items.is_empty(),
        params.when_busy,
        params.when_idle,
    );
    match decision {
        InputAdmissionDecision::RejectBusy => Ok(Err(HarnessError::ConversationBusy {
            conversation_id: ctx.conversation_id,
        })),
        InputAdmissionDecision::RejectIdle => Ok(Err(HarnessError::ConversationIdle {
            conversation_id: ctx.conversation_id,
        })),
        InputAdmissionDecision::Enqueue(mode) => {
            let sid = w.alloc_submission_id()?;
            w.upsert_submission(SubmissionRecord {
                id: sid,
                conversation_id: ctx.conversation_id,
                request_id: params.request_id.clone(),
                kind: SubmissionKind::Input.as_str().to_owned(),
                status: SubmissionStatus::Queued,
                data: submission_data(params.notify.as_ref()),
            })?;
            ctx.inbox.items.push(enqueue_input_item(sid, mode, params));
            write_doc_diff(w, ctx.conversation_id, &inbox_doc_spec(), ctx.inbox)?;
            Ok(Ok(SubmitOutcome {
                submission_id: sid,
                status: SubmissionStatus::Queued,
                deduplicated: false,
                entry_id: None,
                run_task_id: None,
            }))
        }
        InputAdmissionDecision::PlaceAndStartRun {
            drain_existing_inbox: true,
        } => {
            let sid = w.alloc_submission_id()?;
            Ok(Ok(admit_idle_behind_inbox_in_tx(w, ctx, sid, params)?))
        }
        InputAdmissionDecision::PlaceAndStartRun {
            drain_existing_inbox: false,
        } => {
            let sid = w.alloc_submission_id()?;
            w.upsert_submission(SubmissionRecord {
                id: sid,
                conversation_id: ctx.conversation_id,
                request_id: params.request_id,
                kind: SubmissionKind::Input.as_str().to_owned(),
                status: SubmissionStatus::Placed,
                data: submission_data(params.notify.as_ref()),
            })?;
            let eid = append_user_input_entry(
                w,
                ctx.conversation_id,
                params.content,
                params.entry_kind,
                params.entry_data,
                None,
            )?;
            let gen_id = spawn_generation_task(w, ctx.conversation_id)?;
            ctx.live.run = Some(RunState::new_active(gen_id, vec![sid], Some(eid)));
            ctx.live.run_failure = None;
            write_doc_diff(w, ctx.conversation_id, &live_doc_spec(), ctx.live)?;

            Ok(Ok(SubmitOutcome {
                submission_id: sid,
                status: SubmissionStatus::Placed,
                deduplicated: false,
                entry_id: Some(eid),
                run_task_id: Some(gen_id),
            }))
        }
    }
}

fn flush_idle_queue_with_write(
    w: &mut WriteTx<'_>,
    ctx: &mut AdmitContext<'_>,
    sid: SubmissionId,
    entry_draft: &EntryDraft,
    request_id: Option<String>,
    notify: Option<&SubmissionNotify>,
) -> Result<Result<SubmitOutcome, HarnessError>, SessionError> {
    w.upsert_submission(SubmissionRecord {
        id: sid,
        conversation_id: ctx.conversation_id,
        request_id,
        kind: SubmissionKind::Write.as_str().to_owned(),
        status: SubmissionStatus::Queued,
        data: submission_data(notify),
    })?;
    ctx.inbox.items.push(InboxItem::Write {
        id: sid,
        entry: encode_entry_draft(entry_draft),
    });
    let applied = apply_boundary_in_tx(
        w,
        ctx.inbox,
        ctx.active_start,
        &BoundaryParams {
            conversation_id: ctx.conversation_id,
            boundary: BoundaryKind::Final,
            settings: ctx.settings,
            now_ms: ctx.now_ms,
            by_task_id: None,
        },
    )?;
    let run_task_id = if applied.placed_user_ids.is_empty() {
        None
    } else {
        let gen_id = spawn_generation_task(w, ctx.conversation_id)?;
        ctx.live.run = Some(RunState::new_active(
            gen_id,
            applied.placed_user_ids,
            applied.first_entry_id,
        ));
        ctx.live.run_failure = None;
        write_doc_diff(w, ctx.conversation_id, &live_doc_spec(), ctx.live)?;
        Some(gen_id)
    };
    let settled = load_candidate_submissions(w, [sid])?;
    let final_status = settled
        .get(&sid)
        .map_or(SubmissionStatus::Done, |s| s.status);
    let entry_id = settled
        .get(&sid)
        .and_then(|s| extract_answer_entry_id(&s.data));
    Ok(Ok(SubmitOutcome {
        submission_id: sid,
        status: final_status,
        deduplicated: false,
        entry_id,
        run_task_id,
    }))
}

pub(crate) fn admit_write_in_tx(
    w: &mut WriteTx<'_>,
    ctx: &mut AdmitContext<'_>,
    entry_draft: EntryDraft,
    request_id: Option<String>,
    notify: Option<&SubmissionNotify>,
) -> Result<Result<SubmitOutcome, HarnessError>, SessionError> {
    let sid = w.alloc_submission_id()?;
    let inbox_state = if has_queued_reset(ctx.inbox) {
        InboxQueueState::HasQueuedReset
    } else if ctx.inbox.items.is_empty() {
        InboxQueueState::Empty
    } else {
        InboxQueueState::HasItems
    };
    let head_state = if is_stale_head_write(entry_draft.head, *ctx.active_start) {
        WriteHeadState::Stale
    } else {
        WriteHeadState::Current
    };
    let decision = decide_write_admission(
        ctx.activity(),
        WriteKind::classify(&entry_draft),
        inbox_state,
        head_state,
    );
    let sub = SubmissionRecord {
        id: sid,
        conversation_id: ctx.conversation_id,
        request_id: request_id.clone(),
        kind: SubmissionKind::Write.as_str().to_owned(),
        status: SubmissionStatus::Queued,
        data: submission_data(notify),
    };

    match decision {
        WriteAdmissionDecision::DrainInboxWithWrite | WriteAdmissionDecision::QueueBehindReset => {
            flush_idle_queue_with_write(w, ctx, sid, &entry_draft, request_id, notify)
        }
        WriteAdmissionDecision::RejectStale => {
            settle_submission(
                w,
                sub,
                SubmissionStatus::Unanswered,
                None,
                Some(UnansweredReason::Stale.as_str()),
                ctx.now_ms,
            )?;
            Ok(Ok(SubmitOutcome {
                submission_id: sid,
                status: SubmissionStatus::Unanswered,
                deduplicated: false,
                entry_id: None,
                run_task_id: None,
            }))
        }
        WriteAdmissionDecision::DirectDisplayWrite | WriteAdmissionDecision::PlaceImmediately => {
            let eid = w.append_entry(ctx.conversation_id, entry_draft)?;
            settle_submission(w, sub, SubmissionStatus::Done, Some(eid), None, ctx.now_ms)?;
            Ok(Ok(SubmitOutcome {
                submission_id: sid,
                status: SubmissionStatus::Done,
                deduplicated: false,
                entry_id: Some(eid),
                run_task_id: None,
            }))
        }
        WriteAdmissionDecision::EnqueueWhenBusy => {
            w.upsert_submission(sub)?;
            ctx.inbox.items.push(InboxItem::Write {
                id: sid,
                entry: encode_entry_draft(&entry_draft),
            });
            write_doc_diff(w, ctx.conversation_id, &inbox_doc_spec(), ctx.inbox)?;
            Ok(Ok(SubmitOutcome {
                submission_id: sid,
                status: SubmissionStatus::Queued,
                deduplicated: false,
                entry_id: None,
                run_task_id: None,
            }))
        }
    }
}

fn admit_continue_in_tx(
    w: &mut WriteTx<'_>,
    ctx: &mut AdmitContext<'_>,
    request_id: Option<String>,
    notify: Option<&SubmissionNotify>,
) -> Result<Result<SubmitOutcome, HarnessError>, SessionError> {
    if ctx.activity() == ConversationActivity::Busy {
        return Ok(Err(HarnessError::ConversationBusy {
            conversation_id: ctx.conversation_id,
        }));
    }
    let mut run_inputs = Vec::new();
    let mut placed_first = None;
    if !ctx.inbox.items.is_empty() {
        let applied = apply_boundary_in_tx(
            w,
            ctx.inbox,
            ctx.active_start,
            &BoundaryParams {
                conversation_id: ctx.conversation_id,
                boundary: BoundaryKind::Final,
                settings: ctx.settings,
                now_ms: ctx.now_ms,
                by_task_id: None,
            },
        )?;
        run_inputs.extend(applied.placed_user_ids);
        placed_first = applied.first_entry_id;
    }

    let sid = w.alloc_submission_id()?;
    w.upsert_submission(SubmissionRecord {
        id: sid,
        conversation_id: ctx.conversation_id,
        request_id,
        kind: SubmissionKind::Continue.as_str().to_owned(),
        status: SubmissionStatus::Placed,
        data: submission_data(notify),
    })?;
    run_inputs.push(sid);

    let carried_first = ctx
        .live
        .run_failure
        .as_ref()
        .and_then(|f| f.first_entry)
        .or(placed_first);
    let gen_id = spawn_generation_task(w, ctx.conversation_id)?;
    ctx.live.run = Some(RunState::new_active(gen_id, run_inputs, carried_first));
    ctx.live.run_failure = None;
    write_doc_diff(w, ctx.conversation_id, &live_doc_spec(), ctx.live)?;

    Ok(Ok(SubmitOutcome {
        submission_id: sid,
        status: SubmissionStatus::Placed,
        deduplicated: false,
        entry_id: placed_first,
        run_task_id: Some(gen_id),
    }))
}
