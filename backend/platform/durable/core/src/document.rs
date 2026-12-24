use pcode_delta::{JsonObject, Op};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

use crate::{CompactString, ContractError, ConversationId, DocumentId, Seq, TaskId};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum LatestForkPolicy {
    Current,
    Initial,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum RewindableForkPolicy {
    Current,
    Initial,
    AsOf,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(tag = "history", rename_all = "camelCase")]
pub enum ConversationDocPolicy {
    Latest { fork: LatestForkPolicy },
    Rewindable { fork: RewindableForkPolicy },
}

impl ConversationDocPolicy {
    #[must_use]
    pub const fn allows_deferred(self) -> bool {
        matches!(
            self,
            Self::Latest {
                fork: LatestForkPolicy::Initial
            }
        )
    }

    #[must_use]
    pub const fn is_rewindable(self) -> bool {
        matches!(self, Self::Rewindable { .. })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum DocumentScope {
    Session,
    Conversation {
        conversation_id: ConversationId,
        policy: ConversationDocPolicy,
    },
    Task {
        task_id: TaskId,
    },
}

impl DocumentScope {
    #[must_use]
    pub const fn key(&self) -> DocumentScopeKey {
        match self {
            Self::Session => DocumentScopeKey::Session,
            Self::Conversation {
                conversation_id, ..
            } => DocumentScopeKey::Conversation(*conversation_id),
            Self::Task { task_id } => DocumentScopeKey::Task(*task_id),
        }
    }

    #[must_use]
    pub const fn allows_deferred(&self) -> bool {
        match self {
            Self::Conversation { policy, .. } => policy.allows_deferred(),
            Self::Session | Self::Task { .. } => false,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum DocumentScopeKind {
    Session,
    Conversation(ConversationDocPolicy),
    Task,
}

pub use pcode_contracts_core::{DocumentAddress, DocumentScopeKey};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DocumentCreate {
    pub id: DocumentId,
    pub kind: String,
    pub key: Option<String>,
    pub scope: DocumentScope,
}

impl DocumentCreate {
    pub fn address(&self) -> Result<DocumentAddress, ContractError> {
        DocumentAddress::try_new(
            self.kind.as_str(),
            self.scope.key(),
            self.key.as_deref().map(CompactString::from),
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DocumentRecord {
    pub id: DocumentId,
    pub kind: String,
    pub key: Option<String>,
    pub scope: DocumentScope,
    pub created_at: Seq,
    pub retired_at: Option<Seq>,
}

impl DocumentRecord {
    pub fn address(&self) -> Result<DocumentAddress, ContractError> {
        DocumentAddress::try_new(
            self.kind.as_str(),
            self.scope.key(),
            self.key.as_deref().map(CompactString::from),
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum DocumentContent {
    Base { version: u32, value: JsonObject },
    Delta { version: u32, ops: Vec<Op> },
}

impl DocumentContent {
    #[must_use]
    pub const fn version(&self) -> u32 {
        match self {
            Self::Base { version, .. } | Self::Delta { version, .. } => *version,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredDocument {
    pub record: DocumentRecord,
    pub version: u32,
    pub value: JsonObject,
    pub deltas_since_base: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DocumentPoint {
    Current,
    At(Seq),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CheckpointInfo {
    pub deltas_since_base: usize,
}

pub type CheckpointFn = Arc<dyn Fn(&JsonObject, &[Op], CheckpointInfo) -> bool + Send + Sync>;

#[derive(Clone)]
pub struct DocumentSpec {
    pub kind: String,
    pub version: u32,
    pub scope_kind: DocumentScopeKind,
    pub initial: JsonObject,
    pub checkpoint_when: CheckpointFn,
}

impl std::fmt::Debug for DocumentSpec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DocumentSpec")
            .field("kind", &self.kind)
            .field("version", &self.version)
            .field("scope_kind", &self.scope_kind)
            .finish_non_exhaustive()
    }
}
