//! Cross-context domain events published by the Harness bounded context.

use pcode_session::{ConversationId, EntryId, SubmissionId, SubmissionStatus, TaskId};
use serde::{Deserialize, Serialize};

/// Published domain events emitted by Harness workflows.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum HarnessEvent {
    /// A submission was durably admitted.
    SubmissionAdmitted {
        conversation_id: ConversationId,
        submission_id: SubmissionId,
        status: SubmissionStatus,
    },
    /// A submission reached a terminal status (`Done`, `Unanswered`, or `Withdrawn`).
    SubmissionSettled {
        conversation_id: ConversationId,
        submission_id: SubmissionId,
        status: SubmissionStatus,
        answer_entry_id: Option<EntryId>,
    },
    /// An agent run started with a root generation task.
    RunStarted {
        conversation_id: ConversationId,
        generation_task_id: TaskId,
    },
    /// An agent run ended.
    RunEnded {
        conversation_id: ConversationId,
        reason: String,
    },
}
