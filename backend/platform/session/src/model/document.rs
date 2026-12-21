//! Typed document definitions, compile-time valid fork policies, and storage representations.

use pcode_delta::{JsonObject, Op};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

use crate::{ConversationId, DocumentId, Seq, TaskId};

/// Fork policy permitted for `latest`-history conversation documents (`asOf` is unrepresentable).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum LatestForkPolicy {
    /// Copy the parent's current value at fork creation time.
    Current,
    /// Initialize the child conversation with a fresh initial value.
    Initial,
}

/// Fork policy permitted for `rewindable`-history conversation documents.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum RewindableForkPolicy {
    /// Copy the parent's current value at fork creation time.
    Current,
    /// Initialize the child conversation with a fresh initial value.
    Initial,
    /// Copy the parent's historical value as of the fork point sequence number.
    AsOf,
}

/// Conversation document history and fork semantics (`asOf` requires `Rewindable` at compile time).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(tag = "history", rename_all = "camelCase")]
pub enum ConversationDocPolicy {
    /// Keeps only the current value; supports deferred commits when `fork == Initial`.
    Latest { fork: LatestForkPolicy },
    /// Retains historical revisions so `At(Seq)` snapshots and `AsOf` forks can be materialized.
    Rewindable { fork: RewindableForkPolicy },
}

impl ConversationDocPolicy {
    /// Returns true if this policy satisfies the deferred commit eligibility rules (`session:INV-03`).
    #[must_use]
    pub const fn allows_deferred(self) -> bool {
        matches!(
            self,
            Self::Latest {
                fork: LatestForkPolicy::Initial
            }
        )
    }

    /// Returns true if historical `At(Seq)` lookups are retained.
    #[must_use]
    pub const fn is_rewindable(self) -> bool {
        matches!(self, Self::Rewindable { .. })
    }
}

/// Full persisted scope metadata attached to a document incarnation.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum DocumentScope {
    /// Session-global current-only document surviving reopens.
    Session,
    /// Conversation-scoped document with explicit history and fork semantics.
    Conversation {
        conversation_id: ConversationId,
        policy: ConversationDocPolicy,
    },
    /// Task-scoped current-only document retired automatically on task termination.
    Task { task_id: TaskId },
}

impl DocumentScope {
    /// Extracts the normalized lookup key for address indexing.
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

    /// Returns true if this document incarnation may be held by a deferred commit (`session:INV-03`).
    #[must_use]
    pub const fn allows_deferred(&self) -> bool {
        match self {
            Self::Conversation { policy, .. } => policy.allows_deferred(),
            Self::Session | Self::Task { .. } => false,
        }
    }
}

/// Scope kind without an entity ID, used on document definitions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum DocumentScopeKind {
    /// Session-scoped definition.
    Session,
    /// Conversation-scoped definition with explicit history/fork policy.
    Conversation(ConversationDocPolicy),
    /// Task-scoped definition.
    Task,
}

/// Normalized scope identity for addressing a live document incarnation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", content = "id", rename_all = "camelCase")]
pub enum DocumentScopeKey {
    /// Session scope.
    Session,
    /// Specific conversation scope.
    Conversation(ConversationId),
    /// Specific task scope.
    Task(TaskId),
}

/// Unique live address of a document (`kind + scope + optional family key`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct DocumentAddress {
    /// Stable document definition kind name (e.g., `pi.live`, `pi.inbox`).
    pub kind: String,
    /// Owning scope key.
    pub scope: DocumentScopeKey,
    /// Optional family member key.
    pub key: Option<String>,
}

/// Payload used when creating or copying a new document incarnation in storage.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DocumentCreate {
    /// Globally unique document incarnation ID.
    pub id: DocumentId,
    /// Stable document kind name.
    pub kind: String,
    /// Optional family key.
    pub key: Option<String>,
    /// Full lifetime and fork semantics.
    pub scope: DocumentScope,
}

impl DocumentCreate {
    /// Derives the unique live address for this incarnation.
    #[must_use]
    pub fn address(&self) -> DocumentAddress {
        DocumentAddress {
            kind: self.kind.clone(),
            scope: self.scope.key(),
            key: self.key.clone(),
        }
    }
}

/// Persisted metadata of a document incarnation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DocumentRecord {
    /// Globally unique incarnation identifier.
    pub id: DocumentId,
    /// Stable document kind name.
    pub kind: String,
    /// Optional family member key.
    pub key: Option<String>,
    /// Lifetime and fork semantics.
    pub scope: DocumentScope,
    /// Commit sequence at which this incarnation was created.
    pub created_at: Seq,
    /// Optional commit sequence at which this incarnation was retired.
    pub retired_at: Option<Seq>,
}

impl DocumentRecord {
    /// Derives the address of this document incarnation.
    #[must_use]
    pub fn address(&self) -> DocumentAddress {
        DocumentAddress {
            kind: self.kind.clone(),
            scope: self.scope.key(),
            key: self.key.clone(),
        }
    }
}

/// Storage content payload written for a document creation or change.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum DocumentContent {
    /// Complete JSON object base checkpoint.
    Base { version: u32, value: JsonObject },
    /// Delta operation batch applied on top of the previous revision.
    Delta { version: u32, ops: Vec<Op> },
}

impl DocumentContent {
    /// Returns the definition schema version carried by this content.
    #[must_use]
    pub const fn version(&self) -> u32 {
        match self {
            Self::Base { version, .. } | Self::Delta { version, .. } => *version,
        }
    }
}

/// Materialized document returned by storage reads.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredDocument {
    /// Persisted document metadata.
    pub record: DocumentRecord,
    /// Schema version of `value`.
    pub version: u32,
    /// Materialized strict JSON object state.
    pub value: JsonObject,
    /// Number of delta batches replayed since the newest stored base checkpoint.
    pub deltas_since_base: usize,
}

/// Point in commit history for document queries and `asOf` copies.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DocumentPoint {
    /// Newest committed revision.
    Current,
    /// Historical revision as of commit `Seq` (inclusive).
    At(Seq),
}

/// Replay metadata supplied to a document definition's `checkpoint_when` predicate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CheckpointInfo {
    /// Number of delta changes already persisted after the newest base, excluding this change.
    pub deltas_since_base: usize,
}

/// Predicate selecting whether a document change is stored as a full base checkpoint.
pub type CheckpointFn = Arc<dyn Fn(&JsonObject, &[Op], CheckpointInfo) -> bool + Send + Sync>;

/// Typed definition metadata for acquiring, creating, and checkpointing a document.
#[derive(Clone)]
pub struct DocumentSpec {
    /// Stable persisted document kind name.
    pub kind: String,
    /// Positive schema version number.
    pub version: u32,
    /// Required scope and history/fork semantics.
    pub scope_kind: DocumentScopeKind,
    /// Initial JSON object seed when explicitly created.
    pub initial: JsonObject,
    /// Required base checkpoint heuristic (no hidden default).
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
