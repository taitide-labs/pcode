use pcode_durable_engine::{
    ConversationId, EntryHead, EntryId, SessionError, SubmissionId, SubmissionRecord,
    SubmissionStatus, TaskId, WriteTx,
};
use pcode_harness_domain::{
    BoundaryKind, InboxState, UnansweredReason, decode_entry_draft, inbox_doc_spec,
    is_stale_head_write, select_boundary,
};
use pcode_harness_public::{HarnessSettings, InboxItem};
use std::collections::BTreeMap;

use crate::shared::doc_ops::{
    append_user_input_entry, load_candidate_submissions, merge_active_head, settle_submission,
    write_doc_diff,
};

#[derive(Debug)]
pub struct BoundaryParams<'a> {
    pub conversation_id: ConversationId,
    pub boundary: BoundaryKind,
    pub settings: &'a HarnessSettings,
    pub now_ms: u64,
    pub by_task_id: Option<TaskId>,
}

#[derive(Debug)]
pub struct BoundaryApplied {
    pub placed_user_ids: Vec<SubmissionId>,
    pub first_entry_id: Option<EntryId>,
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
                    Some(UnansweredReason::Stale.as_str()),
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
            InboxItem::Write { .. } | _ => continue,
        };
        let eid = append_user_input_entry(
            w,
            params.conversation_id,
            content,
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

    *active_range_start = merge_active_head(
        *active_range_start,
        w.latest_active_head(params.conversation_id)?,
    );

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
