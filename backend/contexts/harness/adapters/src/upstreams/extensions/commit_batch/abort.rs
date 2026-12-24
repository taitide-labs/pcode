use pcode_contracts_core::AbortScope;
use pcode_delta::JsonValue;
use pcode_durable_engine::{
    AbortReason, ConversationId, ConversationRecord, EntryId, SessionError, SubmissionId,
    SubmissionNotify, SubmissionRecord, SubmissionStatus, TaskId, TaskRecord, TaskStatus, WriteTx,
    ordinary_conversation_live_tasks,
};
use pcode_harness_domain::{
    DOC_INBOX, InboxState, UnansweredReason, inbox_doc_spec, submission_settled_signal_spec,
    withdraw_on_abort,
};
use pcode_harness_features::doc_ops::{mutate_doc_in_tx, read_candidate_doc_typed};
use pcode_harness_public::InboxItem;
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet, VecDeque};

fn collect_reached_conversations(
    root_conversation: ConversationId,
    scope: AbortScope,
    all_tasks: &[TaskRecord],
    all_convs: &[ConversationRecord],
) -> BTreeSet<ConversationId> {
    let include_background = matches!(scope, AbortScope::IncludeBackground);
    let mut top_tasks_by_conv: BTreeMap<ConversationId, Vec<&TaskRecord>> = BTreeMap::new();
    let mut children_by_task: BTreeMap<TaskId, Vec<&TaskRecord>> = BTreeMap::new();
    let mut convs_by_owner_task: BTreeMap<TaskId, Vec<ConversationId>> = BTreeMap::new();

    for task in all_tasks {
        match task.owner_task_id {
            Some(owner) => children_by_task.entry(owner).or_default().push(task),
            None => top_tasks_by_conv
                .entry(task.conversation_id)
                .or_default()
                .push(task),
        }
    }
    for conv in all_convs {
        if let Some(ref owner) = conv.owner {
            convs_by_owner_task
                .entry(owner.task_id)
                .or_default()
                .push(conv.id);
        }
    }

    let mut reached_convs = BTreeSet::new();
    let mut conv_queue = VecDeque::new();
    let mut visited_tasks = BTreeSet::new();
    let mut task_queue = VecDeque::new();

    reached_convs.insert(root_conversation);
    conv_queue.push_back(root_conversation);

    while let Some(cid) = conv_queue.pop_front() {
        enqueue_top_tasks(
            top_tasks_by_conv.get(&cid),
            include_background,
            &mut visited_tasks,
            &mut task_queue,
        );
        drain_task_frontier(
            &children_by_task,
            &convs_by_owner_task,
            &mut visited_tasks,
            &mut task_queue,
            &mut reached_convs,
            &mut conv_queue,
        );
    }

    reached_convs
}

fn enqueue_top_tasks(
    top_tasks: Option<&Vec<&TaskRecord>>,
    include_background: bool,
    visited_tasks: &mut BTreeSet<TaskId>,
    task_queue: &mut VecDeque<TaskId>,
) {
    let Some(tasks) = top_tasks else {
        return;
    };
    for task in tasks {
        if !include_background && task.background {
            continue;
        }
        if task.status() != TaskStatus::Terminal && visited_tasks.insert(task.id) {
            task_queue.push_back(task.id);
        }
    }
}

fn drain_task_frontier(
    children_by_task: &BTreeMap<TaskId, Vec<&TaskRecord>>,
    convs_by_owner_task: &BTreeMap<TaskId, Vec<ConversationId>>,
    visited_tasks: &mut BTreeSet<TaskId>,
    task_queue: &mut VecDeque<TaskId>,
    reached_convs: &mut BTreeSet<ConversationId>,
    conv_queue: &mut VecDeque<ConversationId>,
) {
    while let Some(tid) = task_queue.pop_front() {
        if let Some(children) = children_by_task.get(&tid) {
            for child in children {
                if !child.background
                    && child.status() != TaskStatus::Terminal
                    && visited_tasks.insert(child.id)
                {
                    task_queue.push_back(child.id);
                }
            }
        }
        if let Some(owned_convs) = convs_by_owner_task.get(&tid) {
            for &owned_cid in owned_convs {
                if reached_convs.insert(owned_cid) {
                    conv_queue.push_back(owned_cid);
                }
            }
        }
    }
}

fn load_candidate_submissions(
    w: &WriteTx<'_>,
    ids: impl IntoIterator<Item = SubmissionId>,
) -> Result<BTreeMap<SubmissionId, SubmissionRecord>, SessionError> {
    let mut map = BTreeMap::new();
    for id in ids {
        if !map.contains_key(&id)
            && let Some(sub) = w.read_candidate_submission(id)?
        {
            map.insert(id, sub);
        }
    }
    Ok(map)
}

fn settle_aborted_submission(
    w: &mut WriteTx<'_>,
    mut record: SubmissionRecord,
    now_ms: u64,
) -> Result<(), SessionError> {
    let reason = UnansweredReason::Aborted.as_str();
    record.status = SubmissionStatus::Unanswered;
    if let Some(obj) = record.data.as_object_mut() {
        obj.insert("reason".to_owned(), json!(reason));
    }
    let notify: Option<SubmissionNotify> = record
        .data
        .get("notify")
        .and_then(|v| serde_json::from_value(v.clone()).ok());
    let answer_entry_id = record
        .data
        .get("answerEntryId")
        .and_then(JsonValue::as_u64)
        .and_then(EntryId::new);
    let settled_payload = json!({
        "submissionId": record.id.get(),
        "conversationId": record.conversation_id.get(),
        "status": record.status,
        "answerEntryId": answer_entry_id.map(EntryId::get),
        "reason": reason,
    });
    w.upsert_submission(record)?;

    if let Some(target) = notify {
        let spec = submission_settled_signal_spec();
        let _ignored =
            w.deliver_signal(target.task_id, &spec, &target.key, settled_payload, now_ms)?;
    }
    Ok(())
}

fn withdraw_conversation_inbox_in_tx(
    w: &mut WriteTx<'_>,
    cid: ConversationId,
    now_ms: u64,
) -> Result<(), SessionError> {
    let inbox: InboxState = read_candidate_doc_typed(w, cid, DOC_INBOX)?;
    let (to_withdraw, retained) = withdraw_on_abort(&inbox);
    if to_withdraw.is_empty() {
        return Ok(());
    }
    let subs = load_candidate_submissions(w, to_withdraw.iter().map(InboxItem::submission_id))?;
    mutate_doc_in_tx::<InboxState, _, _>(w, cid, &inbox_doc_spec(), move |state| {
        state.items = retained;
        Ok(())
    })?;
    for item in to_withdraw {
        if let Some(sub) = subs.get(&item.submission_id()).cloned() {
            settle_aborted_submission(w, sub, now_ms)?;
        }
    }
    Ok(())
}

pub(super) fn abort_conversation_in_tx(
    w: &mut WriteTx<'_>,
    conversation_id: ConversationId,
    scope: AbortScope,
    now_ms: u64,
) -> Result<(), SessionError> {
    let all_tasks = w.collect_candidate_tasks()?;
    let all_convs = w.collect_candidate_conversations()?;
    if !all_convs.iter().any(|c| c.id == conversation_id) {
        return Err(SessionError::ConversationNotFound {
            id: conversation_id,
        });
    }
    let include_background = matches!(scope, AbortScope::IncludeBackground);
    let target_ids = ordinary_conversation_live_tasks(
        conversation_id,
        include_background,
        &all_tasks,
        &all_convs,
    );
    let reached_convs =
        collect_reached_conversations(conversation_id, scope, &all_tasks, &all_convs);

    for cid in reached_convs {
        withdraw_conversation_inbox_in_tx(w, cid, now_ms)?;
    }

    for tid in target_ids {
        let Some(mut rec) = w.candidate_task(tid)? else {
            continue;
        };
        if rec.status() == TaskStatus::Terminal {
            continue;
        }
        let upgrading = rec.abort_requested && rec.abort_reason == Some(AbortReason::Restart);
        if !rec.abort_requested || upgrading {
            rec.abort_requested = true;
            rec.restarts = 0;
            rec.abort_reason = None;
            w.upsert_task(rec)?;
        }
    }
    Ok(())
}
