use crate::AgentPatch;
use pcode_contracts_core::{
    AbortScope, ConversationId, DocumentAddress, EntryDraft, EntryId, ModelUsage, OnAbortPolicy,
    SignalKey, SubmissionId, SubmissionNotify, TaskId, WhenBusy, WhenIdle,
};
use pcode_delta::{JsonObject, JsonValue};
use pcode_model::UserContentBlock;
use serde::{Deserialize, Serialize};

/// Batch-local reference to a conversation created or forked earlier in the same
/// [`ExtensionCommitBatch`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct LocalConvRef(pub(crate) usize);

impl LocalConvRef {
    /// Returns the zero-based index within the owning batch's created/forked conversation table.
    #[must_use]
    pub const fn index(self) -> usize {
        self.0
    }
}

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

/// Persistence and fork retention policy for custom extension documents.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub enum DocumentPolicy {
    /// Store only the latest document value and copy current value on fork.
    #[default]
    Latest,
    /// Preserve versioned history for point-in-time `AsOf` fork snapshots.
    Rewindable,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "camelCase")]
#[non_exhaustive]
pub enum ExtensionWriteOp {
    UpsertCustomDoc {
        address: DocumentAddress,
        value: JsonObject,
        #[serde(default)]
        policy: DocumentPolicy,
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
        key: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        agent_patch: Option<Box<AgentPatch>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        initial_submit: Option<ExtensionSubmitDraft>,
    },
    ForkConversation {
        from: BatchConversationTarget,
        at: EntryId,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        agent_patch: Option<Box<AgentPatch>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        initial_submit: Option<ExtensionSubmitDraft>,
    },
    PatchAgent {
        conversation: BatchConversationTarget,
        patch: Box<AgentPatch>,
    },
    RecordUsage {
        conversation: BatchConversationTarget,
        usage: ModelUsage,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        source: Option<String>,
    },
    RequestAbort {
        conversation: BatchConversationTarget,
        scope: AbortScope,
    },
    RequestCompaction {
        conversation: BatchConversationTarget,
    },
}

const fn remap_target(target: &mut BatchConversationTarget, offset: usize) {
    match target {
        BatchConversationTarget::Existing(_) => {}
        BatchConversationTarget::Created(local_ref) => {
            local_ref.0 = local_ref.0.saturating_add(offset);
        }
    }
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

    /// Returns the number of batch-local conversations allocated by
    /// [`ExtensionWriteOp::CreateOwnedConversation`] and [`ExtensionWriteOp::ForkConversation`]
    /// operations in this batch.
    #[must_use]
    pub fn created_conversation_count(&self) -> usize {
        self.ops
            .iter()
            .filter(|op| {
                matches!(
                    op,
                    ExtensionWriteOp::CreateOwnedConversation { .. }
                        | ExtensionWriteOp::ForkConversation { .. }
                )
            })
            .count()
    }

    /// Shifts every [`BatchConversationTarget::Created`] reference in this batch by `offset`,
    /// enabling safe composition of multiple batches into a single atomic commit.
    pub fn remap_local_conv_refs(&mut self, offset: usize) {
        if offset == 0 {
            return;
        }
        for op in &mut self.ops {
            match op {
                ExtensionWriteOp::AppendCustomEntry { conversation, .. }
                | ExtensionWriteOp::CreateTask { conversation, .. }
                | ExtensionWriteOp::AdmitSubmission { conversation, .. }
                | ExtensionWriteOp::PatchAgent { conversation, .. }
                | ExtensionWriteOp::RecordUsage { conversation, .. }
                | ExtensionWriteOp::RequestAbort { conversation, .. }
                | ExtensionWriteOp::RequestCompaction { conversation } => {
                    remap_target(conversation, offset);
                }
                ExtensionWriteOp::ForkConversation { from, .. } => {
                    remap_target(from, offset);
                }
                ExtensionWriteOp::UpsertCustomDoc { .. }
                | ExtensionWriteOp::DeleteCustomDoc { .. }
                | ExtensionWriteOp::DeliverSignal { .. }
                | ExtensionWriteOp::CreateOwnedConversation { .. } => {}
            }
        }
    }

    pub fn push(&mut self, op: ExtensionWriteOp) -> &mut Self {
        self.ops.push(op);
        self
    }

    pub fn upsert_custom_doc(&mut self, address: DocumentAddress, value: JsonObject) -> &mut Self {
        self.upsert_custom_doc_with_policy(address, value, DocumentPolicy::default())
    }

    pub fn upsert_custom_doc_with_policy(
        &mut self,
        address: DocumentAddress,
        value: JsonObject,
        policy: DocumentPolicy,
    ) -> &mut Self {
        self.push(ExtensionWriteOp::UpsertCustomDoc {
            address,
            value,
            policy,
        })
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
        self.create_owned_conversation_keyed(None, agent_patch, initial_submit)
    }

    pub fn create_owned_conversation_keyed(
        &mut self,
        key: Option<String>,
        agent_patch: Option<AgentPatch>,
        initial_submit: Option<ExtensionSubmitDraft>,
    ) -> LocalConvRef {
        let index = self.created_conversation_count();
        self.ops.push(ExtensionWriteOp::CreateOwnedConversation {
            key,
            agent_patch: agent_patch.map(Box::new),
            initial_submit,
        });
        LocalConvRef(index)
    }

    pub fn fork_conversation(
        &mut self,
        from: impl Into<BatchConversationTarget>,
        at: EntryId,
        agent_patch: Option<AgentPatch>,
        initial_submit: Option<ExtensionSubmitDraft>,
    ) -> LocalConvRef {
        let index = self.created_conversation_count();
        self.ops.push(ExtensionWriteOp::ForkConversation {
            from: from.into(),
            at,
            agent_patch: agent_patch.map(Box::new),
            initial_submit,
        });
        LocalConvRef(index)
    }

    pub fn patch_agent(
        &mut self,
        conversation: impl Into<BatchConversationTarget>,
        patch: AgentPatch,
    ) -> &mut Self {
        self.push(ExtensionWriteOp::PatchAgent {
            conversation: conversation.into(),
            patch: Box::new(patch),
        })
    }

    pub fn record_usage(
        &mut self,
        conversation: impl Into<BatchConversationTarget>,
        usage: ModelUsage,
        source: Option<String>,
    ) -> &mut Self {
        self.push(ExtensionWriteOp::RecordUsage {
            conversation: conversation.into(),
            usage,
            source,
        })
    }

    pub fn request_abort(
        &mut self,
        conversation: impl Into<BatchConversationTarget>,
        scope: AbortScope,
    ) -> &mut Self {
        self.push(ExtensionWriteOp::RequestAbort {
            conversation: conversation.into(),
            scope,
        })
    }

    pub fn request_compaction(
        &mut self,
        conversation: impl Into<BatchConversationTarget>,
    ) -> &mut Self {
        self.push(ExtensionWriteOp::RequestCompaction {
            conversation: conversation.into(),
        })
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
