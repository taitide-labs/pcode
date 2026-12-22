//! Submission admission, idempotency deduplication (`harness:INV-01`), display-only write fast path
//! (`harness:INV-02`), and atomic in-transaction boundary placement.

use pcode_harness_domain::{
    BoundaryKind, DOC_INBOX, HarnessError, InboxState, LiveState, RunState, decode_entry_draft,
    encode_entry_draft, has_queued_reset, inbox_doc_spec, is_display_only_write,
    is_stale_head_write, live_doc_spec, select_boundary,
};
use pcode_harness_public::{
    HarnessSettings, InboxItem, OnAbortPolicy, SubmissionNotify, SubmitDraft, SubmitOutcome,
    WhenBusy, WhenIdle,
};
use pcode_session::{
    CommitOptions, ConversationId, EntryDraft, EntryHead, EntryId, Session, SessionError,
    SubmissionId, SubmissionRecord, SubmissionStatus, TaskId, WriteTx,
};
use serde_json::json;
use std::collections::BTreeMap;

use crate::doc_ops::{
    active_range_start_from_visible, append_user_input_entry, load_candidate_submissions,
    load_visible_entries, read_candidate_doc_typed, read_candidate_live_and_inbox,
    settle_submission, spawn_generation_task, write_doc_diff,
};

fn draft_kind_tag(draft: &SubmitDraft) -> &'static str {
    match draft {
        SubmitDraft::Input { .. } => "input",
        SubmitDraft::Write { .. } => "write",
        SubmitDraft::Continue { .. } => "continue",
    }
}

fn draft_request_id(draft: &SubmitDraft) -> Option<&str> {
    match draft {
        SubmitDraft::Input { request_id, .. }
        | SubmitDraft::Write { request_id, .. }
        | SubmitDraft::Continue { request_id, .. } => request_id.as_deref(),
    }
}

fn submission_data(notify: Option<&SubmissionNotify>) -> serde_json::Value {
    match notify {
        Some(n) => json!({ "notify": n }),
        None => json!({}),
    }
}

/// Parameters bundled for [`apply_boundary_in_tx`].
pub struct BoundaryParams<'a> {
    /// Target conversation.
    pub conversation_id: ConversationId,
    /// Boundary kind (`PostTools` or `Final`).
    pub boundary: BoundaryKind,
    /// Active Harness queue settings.
    pub settings: &'a HarnessSettings,
    /// Current clock timestamp in epoch ms.
    pub now_ms: u64,
    /// Optional writing task ID.
    pub by_task_id: Option<TaskId>,
}

/// Output of applying a placement boundary inside a single Session commit.
pub struct BoundaryApplied {
    /// Placed user submission IDs (to join an active run or start a successor run).
    pub placed_user_ids: Vec<SubmissionId>,
    /// First placed entry ID, if any.
    pub first_entry_id: Option<EntryId>,
    /// True if a `head: "self"` reset write was placed.
    pub placed_reset: bool,
}

fn place_selected_writes(
    w: &mut WriteTx<'_>,
    writes: Vec<InboxItem>,
    subs: &BTreeMap<SubmissionId, SubmissionRecord>,
    active_range_start: &mut Option<EntryId>,
    params: &BoundaryParams<'_>,
) -> Result<(Option<EntryId>, bool), SessionError> {
    let mut first_entry_id = None;
    let mut placed_reset = false;

    for write_item in writes {
        let InboxItem::Write { id, entry } = write_item else {
            continue;
        };
        let Some(mut draft) = decode_entry_draft(&entry) else {
            continue;
        };
        draft.by_task_id = draft.by_task_id.or(params.by_task_id);
        let sub_rec = subs.get(&id).cloned();

        if is_stale_head_write(draft.head, *active_range_start) {
            if let Some(sub) = sub_rec {
                settle_submission(
                    w,
                    sub,
                    SubmissionStatus::Unanswered,
                    None,
                    Some("stale"),
                    params.now_ms,
                )?;
            }
            continue;
        }

        let head_opt = draft.head;
        let eid = w.append_entry(params.conversation_id, draft)?;
        if first_entry_id.is_none() {
            first_entry_id = Some(eid);
        }
        match head_opt {
            Some(EntryHead::SelfEntry) => {
                *active_range_start = Some(eid);
                placed_reset = true;
            }
            Some(EntryHead::Entry(target)) => {
                *active_range_start = Some(target);
            }
            None => {}
        }
        if let Some(sub) = sub_rec {
            settle_submission(
                w,
                sub,
                SubmissionStatus::Done,
                Some(eid),
                None,
                params.now_ms,
            )?;
        }
    }

    Ok((first_entry_id, placed_reset))
}

fn place_selected_users(
    w: &mut WriteTx<'_>,
    user_items: Vec<InboxItem>,
    subs: &BTreeMap<SubmissionId, SubmissionRecord>,
    params: &BoundaryParams<'_>,
    first_entry_id: &mut Option<EntryId>,
) -> Result<Vec<SubmissionId>, SessionError> {
    let mut placed_user_ids = Vec::new();
    for user_item in user_items {
        let (id, content, entry_kind, entry_data) = match user_item {
            InboxItem::Steer {
                id,
                content,
                entry_kind,
                entry_data,
                ..
            }
            | InboxItem::FollowUp {
                id,
                content,
                entry_kind,
                entry_data,
                ..
            } => (id, content, entry_kind, entry_data),
            InboxItem::Write { .. } => continue,
        };
        let eid = append_user_input_entry(
            w,
            params.conversation_id,
            &content,
            entry_kind,
            entry_data,
            params.by_task_id,
        )?;
        if first_entry_id.is_none() {
            *first_entry_id = Some(eid);
        }
        if let Some(mut sub) = subs.get(&id).cloned() {
            sub.status = SubmissionStatus::Placed;
            w.upsert_submission(sub)?;
        }
        placed_user_ids.push(id);
    }
    Ok(placed_user_ids)
}

/// Applies `boundary` against the latest candidate `pcode.inbox` inside [`WriteTx`] (zero lost updates).
pub fn apply_boundary_in_tx(
    w: &mut WriteTx<'_>,
    inbox: &mut InboxState,
    active_range_start: &mut Option<EntryId>,
    params: &BoundaryParams<'_>,
) -> Result<BoundaryApplied, SessionError> {
    let selection = select_boundary(
        inbox,
        params.boundary,
        params.settings.steering_mode,
        params.settings.follow_up_mode,
    );
    let needed_ids = selection
        .writes
        .iter()
        .chain(selection.user_items.iter())
        .map(InboxItem::submission_id);
    let subs = load_candidate_submissions(w, needed_ids)?;

    inbox.items = selection.remaining;
    write_doc_diff(w, params.conversation_id, &inbox_doc_spec(), inbox)?;

    let (mut first_entry_id, placed_reset) =
        place_selected_writes(w, selection.writes, &subs, active_range_start, params)?;
    let placed_user_ids =
        place_selected_users(w, selection.user_items, &subs, params, &mut first_entry_id)?;

    Ok(BoundaryApplied {
        placed_user_ids,
        first_entry_id,
        placed_reset,
    })
}

fn validate_draft(draft: &SubmitDraft) -> Result<(), HarnessError> {
    match draft {
        SubmitDraft::Input {
            entry_kind: Some(kind),
            ..
        } if kind.is_empty() => Err(HarnessError::InvalidEntryKind {
            detail: "entry kind must be non-empty".to_owned(),
        }),
        SubmitDraft::Write { draft, .. } if draft.kind.is_empty() => {
            Err(HarnessError::InvalidEntryKind {
                detail: "entry kind must be non-empty".to_owned(),
            })
        }
        SubmitDraft::Input { .. } | SubmitDraft::Write { .. } | SubmitDraft::Continue { .. } => {
            Ok(())
        }
    }
}

pub(crate) struct AdmitContext<'a> {
    pub(crate) conversation_id: ConversationId,
    pub(crate) live: &'a mut LiveState,
    pub(crate) inbox: &'a mut InboxState,
    pub(crate) settings: &'a HarnessSettings,
    pub(crate) active_start: &'a mut Option<EntryId>,
    pub(crate) now_ms: u64,
}

/// Admits an Input, Write, or Continue submission with idempotency and atomic in-tx RMW.
/// Result returned by [`abort_submission`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AbortSubmissionResult {
    /// Queued submission was atomically withdrawn and settled as `Unanswered("aborted")`.
    Withdrawn,
    /// Submission was already placed into a running transcript.
    AlreadyPlaced,
    /// Submission had already settled (`Done` or `Unanswered`).
    Settled,
    /// Submission ID does not exist.
    NotFound,
}

/// Atomically withdraws a queued submission from `pcode.inbox`.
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
                    Some("aborted"),
                    now_ms,
                )?;
                Ok(AbortSubmissionResult::Withdrawn)
            })
        })
        .await
        .map_err(HarnessError::from)
}

pub async fn submit(
    session: &Session,
    settings: &HarnessSettings,
    conversation_id: ConversationId,
    draft: SubmitDraft,
) -> Result<SubmitOutcome, HarnessError> {
    validate_draft(&draft)?;
    let visible = load_visible_entries(session, conversation_id, None).await?;
    let mut active_start = active_range_start_from_visible(&visible);
    let now_ms = session.clock().now_ms();
    let settings_owned = settings.clone();
    let expected_kind = draft_kind_tag(&draft);
    let req_id_opt = draft_request_id(&draft).map(str::to_owned);

    session
        .commit(CommitOptions::default(), async move |tx| {
            let Some(_conv) = tx.conversation(conversation_id).await? else {
                return Err(SessionError::ConversationNotFound {
                    id: conversation_id,
                });
            };
            if let Some(ref req_id) = req_id_opt
                && let Some(existing) = tx.submission_by_request_id(conversation_id, req_id).await?
            {
                if existing.kind != expected_kind {
                    return Ok(tx.read_only(Err(HarnessError::RequestIdConflict {
                        request_id: req_id.clone(),
                    })));
                }
                return Ok(tx.read_only(Ok(SubmitOutcome {
                    submission_id: existing.id,
                    status: existing.status,
                    deduplicated: true,
                    entry_id: None,
                    run_task_id: None,
                })));
            }

            tx.write(move |w| {
                let (mut live, mut inbox) = read_candidate_live_and_inbox(w, conversation_id)?;
                let mut ctx = AdmitContext {
                    conversation_id,
                    live: &mut live,
                    inbox: &mut inbox,
                    settings: &settings_owned,
                    active_start: &mut active_start,
                    now_ms,
                };
                admit_in_tx(w, &mut ctx, draft)
            })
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
    }
}

struct InputDraftParams {
    content: String,
    request_id: Option<String>,
    when_busy: WhenBusy,
    when_idle: WhenIdle,
    on_abort: OnAbortPolicy,
    entry_kind: Option<String>,
    entry_data: Option<serde_json::Value>,
    notify: Option<SubmissionNotify>,
}

fn admit_busy_input_in_tx(
    w: &mut WriteTx<'_>,
    ctx: &mut AdmitContext<'_>,
    params: InputDraftParams,
) -> Result<Result<SubmitOutcome, HarnessError>, SessionError> {
    if params.when_busy == WhenBusy::Reject {
        return Ok(Err(HarnessError::ConversationBusy {
            conversation_id: ctx.conversation_id,
        }));
    }
    let sid = w.alloc_submission_id()?;
    w.upsert_submission(SubmissionRecord {
        id: sid,
        conversation_id: ctx.conversation_id,
        request_id: params.request_id,
        kind: "input".to_owned(),
        status: SubmissionStatus::Queued,
        data: submission_data(params.notify.as_ref()),
    })?;
    let item = match params.when_busy {
        WhenBusy::Steer => InboxItem::Steer {
            id: sid,
            content: params.content,
            entry_kind: params.entry_kind,
            entry_data: params.entry_data,
            on_abort: params.on_abort,
        },
        WhenBusy::FollowUp | WhenBusy::Reject => InboxItem::FollowUp {
            id: sid,
            content: params.content,
            entry_kind: params.entry_kind,
            entry_data: params.entry_data,
            on_abort: params.on_abort,
        },
    };
    ctx.inbox.items.push(item);
    write_doc_diff(w, ctx.conversation_id, &inbox_doc_spec(), ctx.inbox)?;
    Ok(Ok(SubmitOutcome {
        submission_id: sid,
        status: SubmissionStatus::Queued,
        deduplicated: false,
        entry_id: None,
        run_task_id: None,
    }))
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
        request_id: params.request_id,
        kind: "input".to_owned(),
        status: SubmissionStatus::Queued,
        data: submission_data(params.notify.as_ref()),
    })?;
    ctx.inbox.items.push(InboxItem::FollowUp {
        id: sid,
        content: params.content,
        entry_kind: params.entry_kind,
        entry_data: params.entry_data,
        on_abort: params.on_abort,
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
        ctx.live.run = Some(RunState {
            task_id: gen_id,
            inputs: applied.placed_user_ids.clone(),
            turns: 0,
            first_entry: applied.first_entry_id,
            yield_answer: None,
            after_run: false,
        });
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
    if ctx.live.run.is_some() {
        return admit_busy_input_in_tx(w, ctx, params);
    }
    if params.when_idle == WhenIdle::Reject {
        return Ok(Err(HarnessError::ConversationIdle {
            conversation_id: ctx.conversation_id,
        }));
    }

    let sid = w.alloc_submission_id()?;
    if !ctx.inbox.items.is_empty() {
        return Ok(Ok(admit_idle_behind_inbox_in_tx(w, ctx, sid, params)?));
    }

    w.upsert_submission(SubmissionRecord {
        id: sid,
        conversation_id: ctx.conversation_id,
        request_id: params.request_id,
        kind: "input".to_owned(),
        status: SubmissionStatus::Placed,
        data: submission_data(params.notify.as_ref()),
    })?;
    let eid = append_user_input_entry(
        w,
        ctx.conversation_id,
        &params.content,
        params.entry_kind,
        params.entry_data,
        None,
    )?;
    let gen_id = spawn_generation_task(w, ctx.conversation_id)?;
    ctx.live.run = Some(RunState {
        task_id: gen_id,
        inputs: vec![sid],
        turns: 0,
        first_entry: Some(eid),
        yield_answer: None,
        after_run: false,
    });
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
        kind: "write".to_owned(),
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
        ctx.live.run = Some(RunState {
            task_id: gen_id,
            inputs: applied.placed_user_ids,
            turns: 0,
            first_entry: applied.first_entry_id,
            yield_answer: None,
            after_run: false,
        });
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
        .and_then(|s| s.data.get("entryId"))
        .and_then(serde_json::Value::as_u64)
        .and_then(EntryId::new);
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
    let busy = ctx.live.run.is_some();
    let display_fast_path = is_display_only_write(&entry_draft) && !has_queued_reset(ctx.inbox);

    if !busy && !ctx.inbox.items.is_empty() && !display_fast_path {
        return flush_idle_queue_with_write(w, ctx, sid, &entry_draft, request_id, notify);
    }

    let can_land_now = !busy || display_fast_path;

    let sub = SubmissionRecord {
        id: sid,
        conversation_id: ctx.conversation_id,
        request_id,
        kind: "write".to_owned(),
        status: SubmissionStatus::Queued,
        data: submission_data(notify),
    };

    if can_land_now {
        if is_stale_head_write(entry_draft.head, *ctx.active_start) {
            settle_submission(
                w,
                sub,
                SubmissionStatus::Unanswered,
                None,
                Some("stale"),
                ctx.now_ms,
            )?;
            return Ok(Ok(SubmitOutcome {
                submission_id: sid,
                status: SubmissionStatus::Unanswered,
                deduplicated: false,
                entry_id: None,
                run_task_id: None,
            }));
        }
        let eid = w.append_entry(ctx.conversation_id, entry_draft)?;
        settle_submission(w, sub, SubmissionStatus::Done, Some(eid), None, ctx.now_ms)?;
        return Ok(Ok(SubmitOutcome {
            submission_id: sid,
            status: SubmissionStatus::Done,
            deduplicated: false,
            entry_id: Some(eid),
            run_task_id: None,
        }));
    }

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

fn admit_continue_in_tx(
    w: &mut WriteTx<'_>,
    ctx: &mut AdmitContext<'_>,
    request_id: Option<String>,
    notify: Option<&SubmissionNotify>,
) -> Result<Result<SubmitOutcome, HarnessError>, SessionError> {
    if ctx.live.run.is_some() {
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
        kind: "continue".to_owned(),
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
    ctx.live.run = Some(RunState {
        task_id: gen_id,
        inputs: run_inputs,
        turns: 0,
        first_entry: carried_first,
        yield_answer: None,
        after_run: false,
    });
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
