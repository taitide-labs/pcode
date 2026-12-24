use pcode_delta::JsonValue;
use pcode_durable_engine::{
    ConversationId, Session, TaskBlockedReason, TaskEnvelopeData, TaskEnvelopeState, TaskId,
    TaskOutcome, TaskRecord, TaskRegistry, TaskStatus,
};
use pcode_harness_domain::HarnessError;
use pcode_harness_public::{TaskGraph, TaskGraphNode, TaskGraphState};
use std::collections::BTreeMap;

const fn outcome_status_str(outcome: &TaskOutcome) -> &'static str {
    match outcome {
        TaskOutcome::Completed { .. } => "completed",
        TaskOutcome::Failed { .. } => "failed",
        TaskOutcome::Aborted { .. } => "aborted",
        TaskOutcome::Orphaned { .. } => "orphaned",
        TaskOutcome::Faulted { .. } => "faulted",
        _ => "unknown",
    }
}

fn checkpoint_phase(cp: &JsonValue) -> String {
    cp.get("phase")
        .and_then(JsonValue::as_str)
        .unwrap_or("unknown")
        .to_owned()
}

fn derive_blocked_reason(registry: &TaskRegistry, task: &TaskRecord) -> Option<TaskBlockedReason> {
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

pub async fn task_graph(
    session: &Session,
    registry: &TaskRegistry,
) -> Result<TaskGraph, HarnessError> {
    let tasks = session.scan_active_tasks().await?;
    let convs = session.scan_all_conversations().await?;

    let mut owned_convs: BTreeMap<TaskId, Vec<ConversationId>> = BTreeMap::new();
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
