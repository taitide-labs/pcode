use pcode_delta::{JsonObject, JsonValue};
use pcode_harness_session::{
    ConversationDocPolicy, DocumentScopeKind, DocumentSpec, LatestForkPolicy, RewindableForkPolicy,
    SignalSpec,
};
use serde_json::json;
use std::sync::Arc;

pub const DOC_AGENT: &str = "pcode.agent";
pub const DOC_LIVE: &str = "pcode.live";
pub const DOC_INBOX: &str = "pcode.inbox";
pub const DOC_PROVIDER: &str = "pcode.provider";
pub const DOC_USAGE: &str = "pcode.usage";

pub const TASK_GENERATION: &str = "pcode.generation";
pub const TASK_TOOL: &str = "pcode.tool";
pub const TASK_COMPACTION: &str = "pcode.compaction";

pub const ENTRY_USER: &str = "pcode.user";
pub const ENTRY_ASSISTANT: &str = "pcode.assistant";
pub const ENTRY_TOOL_RESULT: &str = "pcode.tool-result";
pub const ENTRY_SYSTEM: &str = "pcode.system";
pub const ENTRY_COMPACTION: &str = "pcode.compaction";
pub const ENTRY_RESET: &str = "pcode.reset";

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

fn checkpoint_every(max_deltas: usize) -> pcode_harness_session::CheckpointFn {
    Arc::new(move |_val, _ops, info| info.deltas_since_base >= max_deltas)
}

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
