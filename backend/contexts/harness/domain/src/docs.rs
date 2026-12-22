//! Built-in Harness document kinds, entry kinds, task kinds, and `pcode.submission-settled` signal spec.

use pcode_delta::{JsonObject, JsonValue};
use pcode_session::{
    ConversationDocPolicy, DocumentScopeKind, DocumentSpec, LatestForkPolicy, RewindableForkPolicy,
    SignalSpec,
};
use serde_json::json;
use std::sync::Arc;

/// Built-in conversation document kind for agent configuration (`Rewindable` / `AsOf`).
pub const DOC_AGENT: &str = "pcode.agent";
/// Built-in conversation document kind for transient run/tool/compaction live state (`Latest` / `Initial`).
pub const DOC_LIVE: &str = "pcode.live";
/// Built-in conversation document kind for ordered submission queue (`Latest` / `Initial`).
pub const DOC_INBOX: &str = "pcode.inbox";
/// Built-in conversation document kind for provider session correlation (`Latest` / `Initial`).
pub const DOC_PROVIDER: &str = "pcode.provider";
/// Built-in conversation document kind for durable model spend ledger (`Latest` / `Initial`).
pub const DOC_USAGE: &str = "pcode.usage";

/// Built-in task kind for agent generation turns (`version = 3`).
pub const TASK_GENERATION: &str = "pcode.generation";
/// Built-in task kind for tool execution (`version = 5`).
pub const TASK_TOOL: &str = "pcode.tool";
/// Built-in task kind for conversation compaction (`version = 1`).
pub const TASK_COMPACTION: &str = "pcode.compaction";

/// Built-in transcript entry kind for user messages.
pub const ENTRY_USER: &str = "pcode.user";
/// Built-in transcript entry kind for assistant turns.
pub const ENTRY_ASSISTANT: &str = "pcode.assistant";
/// Built-in transcript entry kind for tool results.
pub const ENTRY_TOOL_RESULT: &str = "pcode.tool-result";
/// Built-in transcript entry kind for system prompt diffs.
pub const ENTRY_SYSTEM: &str = "pcode.system";
/// Built-in transcript entry kind for compaction summaries (`head: Entry(first_kept)`).
pub const ENTRY_COMPACTION: &str = "pcode.compaction";
/// Built-in transcript entry kind for context resets (`head: SelfEntry`).
pub const ENTRY_RESET: &str = "pcode.reset";

/// Built-in signal name delivered when a submission with `notify` settles.
pub const SIGNAL_SUBMISSION_SETTLED: &str = "pcode.submission-settled";

fn json_obj(val: JsonValue) -> JsonObject {
    match val {
        JsonValue::Object(map) => map,
        JsonValue::Null
        | JsonValue::Bool(_)
        | JsonValue::Number(_)
        | JsonValue::String(_)
        | JsonValue::Array(_) => JsonObject::new(),
    }
}

fn checkpoint_every(max_deltas: usize) -> pcode_session::CheckpointFn {
    Arc::new(move |_val, _ops, info| info.deltas_since_base >= max_deltas)
}

/// Returns the [`DocumentSpec`] for `pcode.agent` (`Rewindable` / `AsOf`, version 1).
#[must_use]
pub fn agent_doc_spec() -> DocumentSpec {
    DocumentSpec {
        kind: DOC_AGENT.to_owned(),
        version: 1,
        scope_kind: DocumentScopeKind::Conversation(ConversationDocPolicy::Rewindable {
            fork: RewindableForkPolicy::AsOf,
        }),
        initial: JsonObject::new(),
        checkpoint_when: checkpoint_every(16),
    }
}

/// Returns the [`DocumentSpec`] for `pcode.live` (`Latest` / `Initial`, deferred-eligible, version 1).
#[must_use]
pub fn live_doc_spec() -> DocumentSpec {
    DocumentSpec {
        kind: DOC_LIVE.to_owned(),
        version: 1,
        scope_kind: DocumentScopeKind::Conversation(ConversationDocPolicy::Latest {
            fork: LatestForkPolicy::Initial,
        }),
        initial: json_obj(json!({
            "tools": [],
            "compactions": []
        })),
        checkpoint_when: checkpoint_every(32),
    }
}

/// Returns the [`DocumentSpec`] for `pcode.inbox` (`Latest` / `Initial`, version 1).
#[must_use]
pub fn inbox_doc_spec() -> DocumentSpec {
    DocumentSpec {
        kind: DOC_INBOX.to_owned(),
        version: 1,
        scope_kind: DocumentScopeKind::Conversation(ConversationDocPolicy::Latest {
            fork: LatestForkPolicy::Initial,
        }),
        initial: json_obj(json!({ "items": [] })),
        checkpoint_when: checkpoint_every(24),
    }
}

/// Returns the [`DocumentSpec`] for `pcode.provider` (`Latest` / `Initial`, version 1).
#[must_use]
pub fn provider_doc_spec() -> DocumentSpec {
    DocumentSpec {
        kind: DOC_PROVIDER.to_owned(),
        version: 1,
        scope_kind: DocumentScopeKind::Conversation(ConversationDocPolicy::Latest {
            fork: LatestForkPolicy::Initial,
        }),
        initial: JsonObject::new(),
        checkpoint_when: checkpoint_every(16),
    }
}

/// Returns the [`DocumentSpec`] for `pcode.usage` (`Latest` / `Initial`, version 1).
#[must_use]
pub fn usage_doc_spec() -> DocumentSpec {
    DocumentSpec {
        kind: DOC_USAGE.to_owned(),
        version: 1,
        scope_kind: DocumentScopeKind::Conversation(ConversationDocPolicy::Latest {
            fork: LatestForkPolicy::Initial,
        }),
        initial: json_obj(json!({ "models": {} })),
        checkpoint_when: checkpoint_every(24),
    }
}

/// Returns the built-in [`SignalSpec`] for `pcode.submission-settled` (version 1).
#[must_use]
pub fn submission_settled_signal_spec() -> SignalSpec {
    SignalSpec::new(
        SIGNAL_SUBMISSION_SETTLED,
        1,
        Arc::new(|v| v.is_object() && v.get("submissionId").is_some()),
        None,
    )
    .unwrap_or_else(|_| unreachable!("static built-in signal spec name and version are valid"))
}
