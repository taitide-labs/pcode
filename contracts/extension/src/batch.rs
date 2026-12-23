use crate::AgentPatch;
use pcode_contracts_core::{
    ConversationId, DocumentAddress, EntryDraft, EntryId, OnAbortPolicy, SignalKey, SubmissionId,
    SubmissionNotify, TaskId, WhenBusy, WhenIdle,
};
use pcode_delta::{JsonObject, JsonValue};
use pcode_model::UserContentBlock;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct LocalConvRef(pub usize);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(tag = "target", content = "id", rename_all = "camelCase")]
#[expect(
    clippy::exhaustive_enums,
    reason = "closed two-way batch conversation target: existing id or batch-local ref"
)]
pub enum BatchConversationTarget {
    Existing(ConversationId),
    Created(LocalConvRef),
}

impl From<ConversationId> for BatchConversationTarget {
    fn from(id: ConversationId) -> Self {
        Self::Existing(id)
    }
}

impl From<LocalConvRef> for BatchConversationTarget {
    fn from(local_ref: LocalConvRef) -> Self {
        Self::Created(local_ref)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
#[non_exhaustive]
pub enum ExtensionSubmitDraft {
    Input {
        content: Vec<UserContentBlock>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        request_id: Option<String>,
        #[serde(default)]
        when_busy: WhenBusy,
        #[serde(default)]
        when_idle: WhenIdle,
        #[serde(default)]
        on_abort: OnAbortPolicy,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        entry_kind: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        entry_data: Option<JsonValue>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        notify: Option<SubmissionNotify>,
    },
    Write {
        draft: EntryDraft,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        request_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        notify: Option<SubmissionNotify>,
    },
    Continue {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        request_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        notify: Option<SubmissionNotify>,
    },
}

impl ExtensionSubmitDraft {
    #[must_use]
    pub fn input_text(text: impl Into<String>) -> Self {
        Self::Input {
            content: vec![UserContentBlock::text(text)],
            request_id: None,
            when_busy: WhenBusy::default(),
            when_idle: WhenIdle::default(),
            on_abort: OnAbortPolicy::default(),
            entry_kind: None,
            entry_data: None,
            notify: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "camelCase")]
#[non_exhaustive]
pub enum ExtensionWriteOp {
    UpsertCustomDoc {
        address: DocumentAddress,
        value: JsonObject,
    },
    DeleteCustomDoc {
        address: DocumentAddress,
    },
    AppendCustomEntry {
        conversation: BatchConversationTarget,
        draft: EntryDraft,
    },
    CreateTask {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        key: Option<String>,
        conversation: BatchConversationTarget,
        kind: String,
        input: JsonValue,
        #[serde(default)]
        background: bool,
        #[serde(default)]
        abandon_on_restart: bool,
    },
    DeliverSignal {
        task_id: TaskId,
        signal: SignalKey,
        version: u32,
        value: JsonValue,
    },
    AdmitSubmission {
        conversation: BatchConversationTarget,
        draft: ExtensionSubmitDraft,
    },
    CreateOwnedConversation {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        agent_patch: Option<Box<AgentPatch>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        initial_submit: Option<ExtensionSubmitDraft>,
    },
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExtensionCommitBatch {
    pub ops: Vec<ExtensionWriteOp>,
}

impl ExtensionCommitBatch {
    #[must_use]
    pub const fn new() -> Self {
        Self { ops: Vec::new() }
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.ops.is_empty()
    }

    pub fn push(&mut self, op: ExtensionWriteOp) -> &mut Self {
        self.ops.push(op);
        self
    }

    pub fn upsert_custom_doc(&mut self, address: DocumentAddress, value: JsonObject) -> &mut Self {
        self.push(ExtensionWriteOp::UpsertCustomDoc { address, value })
    }

    pub fn delete_custom_doc(&mut self, address: DocumentAddress) -> &mut Self {
        self.push(ExtensionWriteOp::DeleteCustomDoc { address })
    }

    pub fn append_custom_entry(
        &mut self,
        conversation: impl Into<BatchConversationTarget>,
        draft: EntryDraft,
    ) -> &mut Self {
        self.push(ExtensionWriteOp::AppendCustomEntry {
            conversation: conversation.into(),
            draft,
        })
    }

    pub fn deliver_signal(
        &mut self,
        task_id: TaskId,
        signal: SignalKey,
        version: u32,
        value: JsonValue,
    ) -> &mut Self {
        self.push(ExtensionWriteOp::DeliverSignal {
            task_id,
            signal,
            version,
            value,
        })
    }

    pub fn admit_submission(
        &mut self,
        conversation: impl Into<BatchConversationTarget>,
        draft: ExtensionSubmitDraft,
    ) -> &mut Self {
        self.push(ExtensionWriteOp::AdmitSubmission {
            conversation: conversation.into(),
            draft,
        })
    }

    pub fn create_owned_conversation(
        &mut self,
        agent_patch: Option<AgentPatch>,
        initial_submit: Option<ExtensionSubmitDraft>,
    ) -> LocalConvRef {
        let index = self
            .ops
            .iter()
            .filter(|op| matches!(op, ExtensionWriteOp::CreateOwnedConversation { .. }))
            .count();
        self.ops.push(ExtensionWriteOp::CreateOwnedConversation {
            agent_patch: agent_patch.map(Box::new),
            initial_submit,
        });
        LocalConvRef(index)
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExtensionCommitReceipt {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub created_conversations: Vec<ConversationId>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub created_entries: Vec<EntryId>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub created_tasks: Vec<TaskId>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub admitted_submissions: Vec<SubmissionId>,
}
