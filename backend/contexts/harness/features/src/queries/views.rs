use pcode_delta::JsonValue;
use pcode_harness_domain::{DOC_USAGE, HarnessError, UsageState};
use pcode_harness_domain::{DerivedContext, derive_context};
use pcode_harness_public::{
    ConversationView, ConversationWindow, TaskGraph, TaskGraphNode, TaskGraphState,
};
use pcode_harness_session::{
    ConversationId, EntryId, Session, SessionError, TaskBlockedReason, TaskEnvelopeData,
    TaskEnvelopeState, TaskOutcome, TaskStatus,
};

use crate::TaskRegistry;
use std::collections::BTreeMap;

use crate::doc_ops::{load_visible_entries, read_builtin_docs_map, read_doc_typed};

fn outcome_status_str(outcome: &TaskOutcome) -> &'static str {
    match outcome {
        TaskOutcome::Completed { .. } => "completed",
        TaskOutcome::Failed { .. } => "failed",
        TaskOutcome::Aborted { .. } => "aborted",
        TaskOutcome::Orphaned { .. } => "orphaned",
        TaskOutcome::Faulted { .. } => "faulted",
    }
}

fn checkpoint_phase(cp: &JsonValue) -> String {
    cp.get("phase")
        .and_then(JsonValue::as_str)
        .unwrap_or("unknown")
        .to_owned()
}

fn derive_blocked_reason(
    registry: &TaskRegistry,
    task: &pcode_harness_session::TaskRecord,
) -> Option<TaskBlockedReason> {
    if matches!(task.status, TaskStatus::Completing | TaskStatus::Terminal) {
        return None;
    }
    let Some((_gen, handler)) = registry.resolve(&task.kind) else {
        return Some(TaskBlockedReason::MissingTask);
    };
    if handler.version() < task.version {
        return Some(TaskBlockedReason::TaskTooOld);
    }
    if handler.version() > task.version {
        let Ok(env) = TaskEnvelopeData::from_record(task) else {
            return Some(TaskBlockedReason::MigrationFailed);
        };
        let Some(cp) = env.state.checkpoint().cloned() else {
            return Some(TaskBlockedReason::MigrationFailed);
        };
        if handler
            .migrate(task.input.clone(), cp, task.version)
            .is_err()
        {
            return Some(TaskBlockedReason::MigrationFailed);
        }
    }
    None
}

pub async fn conversation_view(
    session: &Session,
    conversation_id: ConversationId,
    window: ConversationWindow,
) -> Result<ConversationView, HarnessError> {
    if window.min == 0 || window.max < window.min {
        return Err(HarnessError::InvalidWindow {
            min: window.min,
            max: window.max,
        });
    }
    let Some(conversation) = session.get_conversation(conversation_id).await? else {
        return Err(HarnessError::Session(SessionError::ConversationNotFound {
            id: conversation_id,
        }));
    };
    let visible = load_visible_entries(session, conversation_id, None).await?;
    let docs = read_builtin_docs_map(session, conversation_id).await?;

    let start_idx = if let Some(from_id) = window.from {
        let pos = visible.partition_point(|e| e.id < from_id);
        let tail_len = visible.len().saturating_sub(pos);
        if tail_len <= window.max {
            pos
        } else {
            visible.len().saturating_sub(window.min)
        }
    } else {
        visible.len().saturating_sub(window.min)
    };

    let before = if start_idx > 0 {
        visible.get(start_idx.saturating_sub(1)).map(|e| e.id)
    } else {
        None
    };
    let entries = visible.get(start_idx..).unwrap_or_default().to_vec();

    Ok(ConversationView {
        conversation,
        entries,
        before,
        docs,
    })
}

pub async fn task_graph(
    session: &Session,
    registry: &TaskRegistry,
) -> Result<TaskGraph, HarnessError> {
    let tasks = session.scan_all_tasks().await?;
    let convs = session.scan_all_conversations().await?;

    let mut owned_convs: BTreeMap<pcode_harness_session::TaskId, Vec<ConversationId>> =
        BTreeMap::new();
    for conv in &convs {
        if let Some(ref owner) = conv.owner {
            owned_convs.entry(owner.task_id).or_default().push(conv.id);
        }
    }

    let mut nodes = BTreeMap::new();
    for task in &tasks {
        if task.status == TaskStatus::Terminal {
            continue;
        }
        let Ok(env) = TaskEnvelopeData::from_record(task) else {
            continue;
        };
        let state = match env.state {
            TaskEnvelopeState::Pending { checkpoint, .. } => TaskGraphState::Pending {
                phase: checkpoint_phase(&checkpoint),
            },
            TaskEnvelopeState::Running { checkpoint, .. } => TaskGraphState::Running {
                phase: checkpoint_phase(&checkpoint),
            },
            TaskEnvelopeState::Waiting {
                checkpoint,
                on,
                policy,
            } => TaskGraphState::Waiting {
                phase: checkpoint_phase(&checkpoint),
                on,
                policy,
            },
            TaskEnvelopeState::Sleeping {
                checkpoint,
                until,
                signals,
            } => TaskGraphState::Sleeping {
                phase: checkpoint_phase(&checkpoint),
                until,
                signals,
            },
            TaskEnvelopeState::Completing { outcome } => TaskGraphState::Completing {
                outcome_status: outcome_status_str(&outcome).to_owned(),
            },
            TaskEnvelopeState::Terminal { .. } => continue,
        };
        let mut conversations = owned_convs.remove(&task.id).unwrap_or_default();
        conversations.sort();
        nodes.insert(
            task.id.get().to_string(),
            TaskGraphNode {
                id: task.id,
                kind: task.kind.clone(),
                conversation_id: task.conversation_id,
                owner: task.owner_task_id,
                background: task.background,
                abort_requested: task.abort_requested,
                state,
                conversations,
                blocked: derive_blocked_reason(registry, task),
            },
        );
    }

    Ok(TaskGraph { tasks: nodes })
}

pub async fn derived_context(
    session: &Session,
    conversation_id: ConversationId,
    at: Option<EntryId>,
) -> Result<DerivedContext, HarnessError> {
    let visible = load_visible_entries(session, conversation_id, at).await?;
    Ok(derive_context(&visible))
}

pub async fn conversation_usage(
    session: &Session,
    conversation_id: ConversationId,
) -> Result<UsageState, HarnessError> {
    Ok(read_doc_typed(session, conversation_id, DOC_USAGE).await?)
}
