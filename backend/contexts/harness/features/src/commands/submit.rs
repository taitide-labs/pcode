//! Submission admission, idempotency deduplication (`harness:INV-01`), display-only write fast path
//! (`harness:INV-02`), and deterministic boundary placement (`spec.md §6`).

use pcode_harness_domain::{
    BoundaryKind, DOC_INBOX, DOC_LIVE, HarnessError, InboxState, LiveState, RunState,
    decode_entry_draft, encode_entry_draft, has_queued_reset, inbox_doc_spec,
    is_display_only_write, is_stale_head_write, live_doc_spec, select_boundary,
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
    active_range_start_from_visible, append_user_input_entry, conv_doc_addr, load_visible_entries,
    read_live_and_inbox, replace_doc_typed, settle_submission, spawn_generation_task,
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
    /// Preloaded submission records for inbox items.
    pub submissions: &'a BTreeMap<SubmissionId, SubmissionRecord>,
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

/// Applies `boundary` against `inbox`, updating `pi.inbox`, appending entries, and settling writes.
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
    inbox.items = selection.remaining;
    replace_doc_typed(w, params.conversation_id, &inbox_doc_spec(), inbox)?;

    let mut first_entry_id = None;
    let mut placed_reset = false;

    for write_item in selection.writes {
        let InboxItem::Write { id, entry } = write_item else {
            continue;
        };
        let Some(mut draft) = decode_entry_draft(&entry) else {
            continue;
        };
        draft.by_task_id = draft.by_task_id.or(params.by_task_id);
        let sub_rec = params.submissions.get(&id).cloned();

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

    let mut placed_user_ids = Vec::new();
    for user_item in selection.user_items {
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
            first_entry_id = Some(eid);
        }
        if let Some(mut sub) = params.submissions.get(&id).cloned() {
            sub.status = SubmissionStatus::Placed;
            w.upsert_submission(sub)?;
        }
        placed_user_ids.push(id);
    }

    Ok(BoundaryApplied {
        placed_user_ids,
        first_entry_id,
        placed_reset,
    })
}

async fn load_inbox_submissions(
    tx: &pcode_session::ReadTx<'_>,
    inbox: &InboxState,
) -> Result<BTreeMap<SubmissionId, SubmissionRecord>, SessionError> {
    let mut map = BTreeMap::new();
    for item in &inbox.items {
        let id = item.submission_id();
        if let Some(sub) = tx.submission(id).await? {
            map.insert(id, sub);
        }
    }
    Ok(map)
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

struct AdmitContext<'a> {
    conversation_id: ConversationId,
    live: &'a mut LiveState,
    inbox: &'a mut InboxState,
    existing_subs: &'a BTreeMap<SubmissionId, SubmissionRecord>,
    settings: &'a HarnessSettings,
    active_start: &'a mut Option<EntryId>,
    now_ms: u64,
}

/// Admits an Input, Write, or Continue submission with idempotency and boundary rules (`spec.md §6`).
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

            let live_doc = tx
                .find_doc(&conv_doc_addr(conversation_id, DOC_LIVE))
                .await?;
            let inbox_doc = tx
                .find_doc(&conv_doc_addr(conversation_id, DOC_INBOX))
                .await?;
            let (mut live, mut inbox) = read_live_and_inbox(live_doc.as_ref(), inbox_doc.as_ref());
            let subs = load_inbox_submissions(&tx, &inbox).await?;

            tx.write(move |w| {
                let mut ctx = AdmitContext {
                    conversation_id,
                    live: &mut live,
                    inbox: &mut inbox,
                    existing_subs: &subs,
                    settings: &settings_owned,
                    active_start: &mut active_start,
                    now_ms,
                };
                match draft {
                    SubmitDraft::Continue { request_id, notify } => {
                        admit_continue(w, &mut ctx, request_id, notify.as_ref())
                    }
                    SubmitDraft::Write {
                        draft,
                        request_id,
                        notify,
                    } => admit_write(w, &mut ctx, draft, request_id, notify.as_ref()),
                    SubmitDraft::Input {
                        content,
                        request_id,
                        when_busy,
                        when_idle,
                        on_abort,
                        entry_kind,
                        entry_data,
                        notify,
                    } => admit_input(
                        w,
                        &mut ctx,
                        InputPayload {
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
                }
            })
        })
        .await?
}

struct InputPayload {
    content: String,
    request_id: Option<String>,
    when_busy: WhenBusy,
    when_idle: WhenIdle,
    on_abort: OnAbortPolicy,
    entry_kind: Option<String>,
    entry_data: Option<serde_json::Value>,
    notify: Option<SubmissionNotify>,
}

fn admit_continue(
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
    let sub_id = w.alloc_submission_id()?;
    w.upsert_submission(SubmissionRecord {
        id: sub_id,
        conversation_id: ctx.conversation_id,
        request_id,
        kind: "continue".to_owned(),
        status: SubmissionStatus::Placed,
        data: submission_data(notify),
    })?;

    let applied = if ctx.inbox.items.is_empty() {
        BoundaryApplied {
            placed_user_ids: Vec::new(),
            first_entry_id: None,
            placed_reset: false,
        }
    } else {
        apply_boundary_in_tx(
            w,
            ctx.inbox,
            ctx.active_start,
            &BoundaryParams {
                conversation_id: ctx.conversation_id,
                boundary: BoundaryKind::Final,
                settings: ctx.settings,
                submissions: ctx.existing_subs,
                now_ms: ctx.now_ms,
                by_task_id: None,
            },
        )?
    };
    let mut run_inputs = applied.placed_user_ids;
    run_inputs.push(sub_id);
    let gen_id = spawn_generation_task(w, ctx.conversation_id)?;
    ctx.live.run = Some(RunState {
        task_id: gen_id,
        inputs: run_inputs,
        turns: 0,
        first_entry: applied.first_entry_id,
        yield_answer: None,
        after_run: false,
    });
    ctx.live.run_failure = None;
    replace_doc_typed(w, ctx.conversation_id, &live_doc_spec(), ctx.live)?;
    Ok(Ok(SubmitOutcome {
        submission_id: sub_id,
        status: SubmissionStatus::Placed,
        deduplicated: false,
        entry_id: applied.first_entry_id,
        run_task_id: Some(gen_id),
    }))
}

fn start_run_in_tx(
    w: &mut WriteTx<'_>,
    ctx: &mut AdmitContext<'_>,
    inputs: Vec<SubmissionId>,
    first_entry: Option<EntryId>,
) -> Result<TaskId, SessionError> {
    let gen_id = spawn_generation_task(w, ctx.conversation_id)?;
    ctx.live.run = Some(RunState {
        task_id: gen_id,
        inputs,
        turns: 0,
        first_entry,
        yield_answer: None,
        after_run: false,
    });
    ctx.live.run_failure = None;
    replace_doc_typed(w, ctx.conversation_id, &live_doc_spec(), ctx.live)?;
    Ok(gen_id)
}

fn drain_idle_inbox(
    w: &mut WriteTx<'_>,
    ctx: &mut AdmitContext<'_>,
    new_sub: SubmissionRecord,
) -> Result<(BoundaryApplied, Option<TaskId>), SessionError> {
    let mut merged = ctx.existing_subs.clone();
    merged.insert(new_sub.id, new_sub);
    let applied = apply_boundary_in_tx(
        w,
        ctx.inbox,
        ctx.active_start,
        &BoundaryParams {
            conversation_id: ctx.conversation_id,
            boundary: BoundaryKind::Final,
            settings: ctx.settings,
            submissions: &merged,
            now_ms: ctx.now_ms,
            by_task_id: None,
        },
    )?;
    let run_id = if applied.placed_user_ids.is_empty() {
        None
    } else {
        Some(start_run_in_tx(
            w,
            ctx,
            applied.placed_user_ids.clone(),
            applied.first_entry_id,
        )?)
    };
    Ok((applied, run_id))
}

fn admit_input(
    w: &mut WriteTx<'_>,
    ctx: &mut AdmitContext<'_>,
    payload: InputPayload,
) -> Result<Result<SubmitOutcome, HarnessError>, SessionError> {
    let busy = ctx.live.run.is_some();
    if busy && matches!(payload.when_busy, WhenBusy::Reject) {
        return Ok(Err(HarnessError::ConversationBusy {
            conversation_id: ctx.conversation_id,
        }));
    }
    if !busy && matches!(payload.when_idle, WhenIdle::Reject) {
        return Ok(Err(HarnessError::ConversationIdle {
            conversation_id: ctx.conversation_id,
        }));
    }
    let sub_id = w.alloc_submission_id()?;
    if !busy && ctx.inbox.items.is_empty() {
        let eid = append_user_input_entry(
            w,
            ctx.conversation_id,
            &payload.content,
            payload.entry_kind,
            payload.entry_data,
            None,
        )?;
        w.upsert_submission(SubmissionRecord {
            id: sub_id,
            conversation_id: ctx.conversation_id,
            request_id: payload.request_id,
            kind: "input".to_owned(),
            status: SubmissionStatus::Placed,
            data: submission_data(payload.notify.as_ref()),
        })?;
        let gen_id = start_run_in_tx(w, ctx, vec![sub_id], Some(eid))?;
        return Ok(Ok(SubmitOutcome {
            submission_id: sub_id,
            status: SubmissionStatus::Placed,
            deduplicated: false,
            entry_id: Some(eid),
            run_task_id: Some(gen_id),
        }));
    }

    let sub = SubmissionRecord {
        id: sub_id,
        conversation_id: ctx.conversation_id,
        request_id: payload.request_id,
        kind: "input".to_owned(),
        status: SubmissionStatus::Queued,
        data: submission_data(payload.notify.as_ref()),
    };
    w.upsert_submission(sub.clone())?;
    let item = match payload.when_busy {
        WhenBusy::Steer => InboxItem::Steer {
            id: sub_id,
            content: payload.content,
            entry_kind: payload.entry_kind,
            entry_data: payload.entry_data,
            on_abort: payload.on_abort,
        },
        WhenBusy::FollowUp | WhenBusy::Reject => InboxItem::FollowUp {
            id: sub_id,
            content: payload.content,
            entry_kind: payload.entry_kind,
            entry_data: payload.entry_data,
            on_abort: payload.on_abort,
        },
    };
    ctx.inbox.items.push(item);

    if !busy {
        let (applied, run_id) = drain_idle_inbox(w, ctx, sub)?;
        let status = if applied.placed_user_ids.contains(&sub_id) {
            SubmissionStatus::Placed
        } else {
            SubmissionStatus::Queued
        };
        return Ok(Ok(SubmitOutcome {
            submission_id: sub_id,
            status,
            deduplicated: false,
            entry_id: applied.first_entry_id,
            run_task_id: run_id,
        }));
    }

    replace_doc_typed(w, ctx.conversation_id, &inbox_doc_spec(), ctx.inbox)?;
    Ok(Ok(SubmitOutcome {
        submission_id: sub_id,
        status: SubmissionStatus::Queued,
        deduplicated: false,
        entry_id: None,
        run_task_id: None,
    }))
}

fn admit_write(
    w: &mut WriteTx<'_>,
    ctx: &mut AdmitContext<'_>,
    draft: EntryDraft,
    request_id: Option<String>,
    notify: Option<&SubmissionNotify>,
) -> Result<Result<SubmitOutcome, HarnessError>, SessionError> {
    let busy = ctx.live.run.is_some();
    let sub_id = w.alloc_submission_id()?;
    let immediate_display = is_display_only_write(&draft) && !has_queued_reset(ctx.inbox);
    let immediate_idle = !busy && ctx.inbox.items.is_empty();
    let sub = SubmissionRecord {
        id: sub_id,
        conversation_id: ctx.conversation_id,
        request_id,
        kind: "write".to_owned(),
        status: SubmissionStatus::Queued,
        data: submission_data(notify),
    };

    if immediate_display || immediate_idle {
        if is_stale_head_write(draft.head, *ctx.active_start) {
            settle_submission(
                w,
                sub,
                SubmissionStatus::Unanswered,
                None,
                Some("stale"),
                ctx.now_ms,
            )?;
            return Ok(Ok(SubmitOutcome {
                submission_id: sub_id,
                status: SubmissionStatus::Unanswered,
                deduplicated: false,
                entry_id: None,
                run_task_id: None,
            }));
        }
        let eid = w.append_entry(ctx.conversation_id, draft)?;
        settle_submission(w, sub, SubmissionStatus::Done, Some(eid), None, ctx.now_ms)?;
        return Ok(Ok(SubmitOutcome {
            submission_id: sub_id,
            status: SubmissionStatus::Done,
            deduplicated: false,
            entry_id: Some(eid),
            run_task_id: None,
        }));
    }

    w.upsert_submission(sub.clone())?;
    ctx.inbox.items.push(InboxItem::Write {
        id: sub_id,
        entry: encode_entry_draft(&draft),
    });

    if !busy {
        let (applied, run_task_id) = drain_idle_inbox(w, ctx, sub)?;
        return Ok(Ok(SubmitOutcome {
            submission_id: sub_id,
            status: SubmissionStatus::Done,
            deduplicated: false,
            entry_id: applied.first_entry_id,
            run_task_id,
        }));
    }

    replace_doc_typed(w, ctx.conversation_id, &inbox_doc_spec(), ctx.inbox)?;
    Ok(Ok(SubmitOutcome {
        submission_id: sub_id,
        status: SubmissionStatus::Queued,
        deduplicated: false,
        entry_id: None,
        run_task_id: None,
    }))
}
