//! Built-in document specs, task kind names, entry kinds, and built-in signal definitions.

use pcode_delta::{JsonObject, JsonValue};
use pcode_session::{
    ConversationDocPolicy, DocumentScopeKind, DocumentSpec, LatestForkPolicy, RewindableForkPolicy,
    SignalSpec,
};
use serde_json::json;
use std::sync::Arc;

/// Built-in agent configuration document (`rewindable`, `asOf` fork).
pub const DOC_AGENT: &str = "pi.agent";
/// Built-in live run control & progress document (`latest`, `initial` fork; deferred-eligible).
pub const DOC_LIVE: &str = "pi.live";
/// Built-in conversation submission inbox document (`latest`, `initial` fork).
pub const DOC_INBOX: &str = "pi.inbox";
/// Built-in provider identity document (`latest`, `initial` fork).
pub const DOC_PROVIDER: &str = "pi.provider";
/// Built-in token/spend ledger document (`latest`, `initial` fork).
pub const DOC_USAGE: &str = "pi.usage";

/// Built-in generation task kind (`spec.md §8.3`).
pub const TASK_GENERATION: &str = "pi.generation";
/// Built-in tool execution task kind (`spec.md §8.4`).
pub const TASK_TOOL: &str = "pi.tool";
/// Built-in compaction task kind (`spec.md §8.7`).
pub const TASK_COMPACTION: &str = "pi.compaction";

/// Built-in entry kind constants (`spec.md §8.1`).
pub const ENTRY_USER: &str = "pi.user";
pub const ENTRY_ASSISTANT: &str = "pi.assistant";
pub const ENTRY_TOOL_RESULT: &str = "pi.tool-result";
pub const ENTRY_SYSTEM: &str = "pi.system";
pub const ENTRY_COMPACTION: &str = "pi.compaction";
pub const ENTRY_RESET: &str = "pi.reset";

/// Built-in signal delivered when a submission with `notify` settles (`spec.md §5.7`).
pub const SIGNAL_SUBMISSION_SETTLED: &str = "pi.submission-settled";

fn json_obj(val: &JsonValue) -> JsonObject {
    val.as_object().cloned().unwrap_or_default()
}

/// Returns the canonical [`DocumentSpec`] for `pi.agent` (v1, rewindable, `AsOf`).
#[must_use]
pub fn agent_doc_spec() -> DocumentSpec {
    DocumentSpec {
        kind: DOC_AGENT.to_owned(),
        version: 1,
        scope_kind: DocumentScopeKind::Conversation(ConversationDocPolicy::Rewindable {
            fork: RewindableForkPolicy::AsOf,
        }),
        initial: JsonObject::new(),
        checkpoint_when: Arc::new(|_, _, _| true),
    }
}

/// Returns the canonical [`DocumentSpec`] for `pi.live` (v1, latest, `Initial`).
#[must_use]
pub fn live_doc_spec() -> DocumentSpec {
    DocumentSpec {
        kind: DOC_LIVE.to_owned(),
        version: 1,
        scope_kind: DocumentScopeKind::Conversation(ConversationDocPolicy::Latest {
            fork: LatestForkPolicy::Initial,
        }),
        initial: JsonObject::new(),
        checkpoint_when: Arc::new(|_, _, info| info.deltas_since_base >= 16),
    }
}

/// Returns the canonical [`DocumentSpec`] for `pi.inbox` (v1, latest, `Initial`).
#[must_use]
pub fn inbox_doc_spec() -> DocumentSpec {
    DocumentSpec {
        kind: DOC_INBOX.to_owned(),
        version: 1,
        scope_kind: DocumentScopeKind::Conversation(ConversationDocPolicy::Latest {
            fork: LatestForkPolicy::Initial,
        }),
        initial: json_obj(&json!({ "items": [] })),
        checkpoint_when: Arc::new(|val, _, _| {
            val.get("items")
                .and_then(JsonValue::as_array)
                .is_some_and(Vec::is_empty)
        }),
    }
}

/// Returns the canonical [`DocumentSpec`] for `pi.provider` (v1, latest, `Initial`).
#[must_use]
pub fn provider_doc_spec() -> DocumentSpec {
    DocumentSpec {
        kind: DOC_PROVIDER.to_owned(),
        version: 1,
        scope_kind: DocumentScopeKind::Conversation(ConversationDocPolicy::Latest {
            fork: LatestForkPolicy::Initial,
        }),
        initial: JsonObject::new(),
        checkpoint_when: Arc::new(|_, _, _| true),
    }
}

/// Returns the canonical [`DocumentSpec`] for `pi.usage` (v1, latest, `Initial`).
#[must_use]
pub fn usage_doc_spec() -> DocumentSpec {
    DocumentSpec {
        kind: DOC_USAGE.to_owned(),
        version: 1,
        scope_kind: DocumentScopeKind::Conversation(ConversationDocPolicy::Latest {
            fork: LatestForkPolicy::Initial,
        }),
        initial: json_obj(&json!({ "models": {}, "tools": {} })),
        checkpoint_when: Arc::new(|_, _, _| true),
    }
}

/// Returns the canonical [`SignalSpec`] for `pi.submission-settled` (v1).
#[must_use]
pub fn submission_settled_signal_spec() -> SignalSpec {
    SignalSpec::new(
        SIGNAL_SUBMISSION_SETTLED,
        1,
        Arc::new(|val| val.is_object() && val.get("submissionId").is_some()),
        None,
    )
    .unwrap_or_else(|_| unreachable!())
}
