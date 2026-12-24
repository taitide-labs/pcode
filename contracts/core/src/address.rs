use compact_str::CompactString;
use serde::{Deserialize, Deserializer, Serialize};

use crate::{ContractError, ConversationId, TaskId};

/// Scope owner of a durable document in the session / conversation / task hierarchy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", content = "id", rename_all = "camelCase")]
#[expect(
    clippy::exhaustive_enums,
    reason = "closed three-scope durable document hierarchy"
)]
pub enum DocumentScopeKey {
    Session,
    Conversation(ConversationId),
    Task(TaskId),
}

/// Validated address identifying a durable document by kind, scope, and optional key.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
pub struct DocumentAddress {
    kind: CompactString,
    scope: DocumentScopeKey,
    key: Option<CompactString>,
}

impl DocumentAddress {
    /// Constructs a validated [`DocumentAddress`], rejecting empty strings and NUL bytes in
    /// `kind` or `key`.
    pub fn try_new(
        kind: impl Into<CompactString>,
        scope: DocumentScopeKey,
        key: Option<CompactString>,
    ) -> Result<Self, ContractError> {
        let kind = kind.into();
        if kind.is_empty() || kind.contains('\0') {
            return Err(ContractError::InvalidDocumentAddress {
                detail: "document kind must be non-empty and contain no NUL bytes".to_owned(),
            });
        }
        if let Some(ref key_value) = key
            && (key_value.is_empty() || key_value.contains('\0'))
        {
            return Err(ContractError::InvalidDocumentAddress {
                detail: "document key must be non-empty and contain no NUL bytes".to_owned(),
            });
        }
        Ok(Self { kind, scope, key })
    }

    /// Returns the document kind segment.
    #[must_use]
    pub fn kind(&self) -> &str {
        self.kind.as_str()
    }

    /// Returns the document scope key.
    #[must_use]
    pub const fn scope(&self) -> DocumentScopeKey {
        self.scope
    }

    /// Returns the optional sub-key within the `(kind, scope)` namespace.
    #[must_use]
    pub fn key(&self) -> Option<&str> {
        self.key.as_deref()
    }
}

impl<'de> Deserialize<'de> for DocumentAddress {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct RawDocumentAddress {
            kind: CompactString,
            scope: DocumentScopeKey,
            #[serde(default)]
            key: Option<CompactString>,
        }
        let raw = RawDocumentAddress::deserialize(deserializer)?;
        Self::try_new(raw.kind, raw.scope, raw.key).map_err(serde::de::Error::custom)
    }
}
