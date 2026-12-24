use pcode_contracts_core::AbortScope;
use pcode_durable_engine::{
    AbortReason, CommitOptions, ConversationId, ConversationRecord, SessionError, StorageWrite,
    SubmissionStatus, TaskId, TaskRecord, TaskScheduler, TaskStatus, WatchEnd, WriteTx,
    ordinary_conversation_live_tasks,
};
use pcode_harness_domain::{
    DOC_INBOX, HarnessError, InboxState, UnansweredReason, inbox_doc_spec, withdraw_on_abort,
};
use pcode_harness_public::{ConversationAbortResult, InboxItem, WithdrawnInput};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

use crate::shared::doc_ops::{
    load_candidate_submissions, read_candidate_doc_typed, settle_submission, write_doc_diff,
};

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
        if let Some(top_tasks) = top_tasks_by_conv.get(&cid) {
            for task in top_tasks {
                if !include_background && task.background {
                    continue;
                }
                if task.status() != TaskStatus::Terminal && visited_tasks.insert(task.id) {
                    task_queue.push_back(task.id);
                }
            }
        }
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

    reached_convs
}

fn withdraw_conversation_inbox_in_tx(
    w: &mut WriteTx<'_>,
    cid: ConversationId,
    now_ms: u64,
    out: &mut Vec<WithdrawnInput>,
) -> Result<(), SessionError> {
    let inbox: InboxState = read_candidate_doc_typed(w, cid, DOC_INBOX)?;
    let (to_withdraw, retained) = withdraw_on_abort(&inbox);
    if to_withdraw.is_empty() {
        return Ok(());
    }
    let subs = load_candidate_submissions(w, to_withdraw.iter().map(InboxItem::submission_id))?;
    write_doc_diff(w, cid, &inbox_doc_spec(), &InboxState { items: retained })?;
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
        out.push(WithdrawnInput {
            conversation_id: cid,
            item,
        });
    }
    Ok(())
}

pub async fn abort_conversation(
    scheduler: &TaskScheduler,
    conversation_id: ConversationId,
    scope: AbortScope,
) -> Result<ConversationAbortResult, HarnessError> {
    let session = scheduler.session();
    let now_ms = session.clock().now_ms();
    let include_background = matches!(scope, AbortScope::IncludeBackground);

    let (mut withdrawn, aborted_tasks) = session
        .commit(CommitOptions::default(), move |tx| {
            let Some(_conv) = tx.conversation(conversation_id)? else {
                return Err(SessionError::ConversationNotFound {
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
                let reached_convs =
                    collect_reached_conversations(conversation_id, scope, &all_tasks, &all_convs);

                let mut withdrawn = Vec::new();
                for cid in reached_convs {
                    withdraw_conversation_inbox_in_tx(w, cid, now_ms, &mut withdrawn)?;
                }

                let mut marked = Vec::new();
                for tid in target_ids {
                    let Some(mut rec) = w.candidate_task(tid)? else {
                        continue;
                    };
                    if rec.status() == TaskStatus::Terminal {
                        continue;
                    }
                    let upgrading =
                        rec.abort_requested && rec.abort_reason == Some(AbortReason::Restart);
                    if !rec.abort_requested || upgrading {
                        rec.abort_requested = true;
                        rec.restarts = 0;
                        rec.abort_reason = None;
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

fn conversation_is_idle(
    conversation_id: ConversationId,
    scope: AbortScope,
    tasks_by_id: &BTreeMap<TaskId, TaskRecord>,
    convs_by_id: &BTreeMap<ConversationId, ConversationRecord>,
) -> bool {
    let include_background = matches!(scope, AbortScope::IncludeBackground);
    let tasks: Vec<TaskRecord> = tasks_by_id.values().cloned().collect();
    let convs: Vec<ConversationRecord> = convs_by_id.values().cloned().collect();
    ordinary_conversation_live_tasks(conversation_id, include_background, &tasks, &convs).is_empty()
}

fn session_is_idle(scope: AbortScope, tasks_by_id: &BTreeMap<TaskId, TaskRecord>) -> bool {
    let include_background = matches!(scope, AbortScope::IncludeBackground);
    tasks_by_id.values().all(|task| {
        task.status() == TaskStatus::Terminal || (!include_background && task.background)
    })
}

fn apply_graph_writes(
    writes: &[StorageWrite],
    tasks_by_id: &mut BTreeMap<TaskId, TaskRecord>,
    convs_by_id: &mut BTreeMap<ConversationId, ConversationRecord>,
) -> bool {
    let mut relevant = false;
    for write in writes {
        match write {
            StorageWrite::Task { value } => {
                tasks_by_id.insert(value.id, value.clone());
                relevant = true;
            }
            StorageWrite::Conversation { value } => {
                convs_by_id.insert(value.id, value.clone());
                relevant = true;
            }
            StorageWrite::Entry { .. }
            | StorageWrite::Submission { .. }
            | StorageWrite::DocumentCreate { .. }
            | StorageWrite::DocumentCopy { .. }
            | StorageWrite::DocumentChange { .. }
            | StorageWrite::DocumentRetire { .. } => {}
        }
    }
    relevant
}

pub async fn wait_for_conversation_idle(
    scheduler: &TaskScheduler,
    conversation_id: ConversationId,
    scope: AbortScope,
) -> Result<(), HarnessError> {
    let session = scheduler.session();
    let mut commits = session.observe_commits()?;
    let mut tasks_by_id: BTreeMap<TaskId, TaskRecord> = session
        .scan_active_tasks()
        .await?
        .into_iter()
        .map(|t| (t.id, t))
        .collect();
    let mut convs_by_id: BTreeMap<ConversationId, ConversationRecord> = session
        .scan_all_conversations()
        .await?
        .into_iter()
        .map(|c| (c.id, c))
        .collect();

    if conversation_is_idle(conversation_id, scope, &tasks_by_id, &convs_by_id) {
        return Ok(());
    }
    if !session.is_read_only() && !scheduler.is_running() {
        scheduler.resume()?;
    }

    loop {
        match commits.next_commit().await {
            Ok(publication) => {
                if apply_graph_writes(&publication.writes, &mut tasks_by_id, &mut convs_by_id)
                    && conversation_is_idle(conversation_id, scope, &tasks_by_id, &convs_by_id)
                {
                    return Ok(());
                }
            }
            Err(WatchEnd::Lagged) => {
                commits = session.observe_commits()?;
                tasks_by_id = session
                    .scan_active_tasks()
                    .await?
                    .into_iter()
                    .map(|t| (t.id, t))
                    .collect();
                convs_by_id = session
                    .scan_all_conversations()
                    .await?
                    .into_iter()
                    .map(|c| (c.id, c))
                    .collect();
                if conversation_is_idle(conversation_id, scope, &tasks_by_id, &convs_by_id) {
                    return Ok(());
                }
            }
            Err(WatchEnd::Ended | WatchEnd::Stopped) => {
                return Err(HarnessError::Session(SessionError::SessionClosed));
            }
            Err(WatchEnd::Failed { .. }) => {
                return Err(HarnessError::Session(SessionError::SessionFailed));
            }
        }
    }
}

pub async fn wait_for_session_idle(
    scheduler: &TaskScheduler,
    scope: AbortScope,
) -> Result<(), HarnessError> {
    let session = scheduler.session();
    let mut commits = session.observe_commits()?;
    let mut tasks_by_id: BTreeMap<TaskId, TaskRecord> = session
        .scan_active_tasks()
        .await?
        .into_iter()
        .map(|t| (t.id, t))
        .collect();
    let mut convs_by_id: BTreeMap<ConversationId, ConversationRecord> = BTreeMap::new();

    if session_is_idle(scope, &tasks_by_id) {
        return Ok(());
    }
    if !session.is_read_only() && !scheduler.is_running() {
        scheduler.resume()?;
    }

    loop {
        match commits.next_commit().await {
            Ok(publication) => {
                if apply_graph_writes(&publication.writes, &mut tasks_by_id, &mut convs_by_id)
                    && session_is_idle(scope, &tasks_by_id)
                {
                    return Ok(());
                }
            }
            Err(WatchEnd::Lagged) => {
                commits = session.observe_commits()?;
                tasks_by_id = session
                    .scan_active_tasks()
                    .await?
                    .into_iter()
                    .map(|t| (t.id, t))
                    .collect();
                if session_is_idle(scope, &tasks_by_id) {
                    return Ok(());
                }
            }
            Err(WatchEnd::Ended | WatchEnd::Stopped) => {
                return Err(HarnessError::Session(SessionError::SessionClosed));
            }
            Err(WatchEnd::Failed { .. }) => {
                return Err(HarnessError::Session(SessionError::SessionFailed));
            }
        }
    }
}
