#![expect(
    clippy::expect_used,
    reason = "domain spec matrix tests fail loudly on invalid fixture setup"
)]

#[path = "spec_matrix/context_and_compaction.rs"]
mod context_and_compaction;
#[path = "spec_matrix/prompt_and_primitives.rs"]
mod prompt_and_primitives;
#[path = "spec_matrix/typed_delta_and_live.rs"]
mod typed_delta_and_live;

use pcode_durable_core::{ConversationId, EntryId, EntryRecord, SubmissionId};
use pcode_harness_domain::ModelMessage;

fn bind_matrix_case(id: &str) {
    assert_ne!(id, "", "matrix case ID must be non-empty");
}

fn eid(raw: u64) -> EntryId {
    EntryId::new(raw).expect("non-zero entry id")
}

fn sid(raw: u64) -> SubmissionId {
    SubmissionId::new(raw).expect("non-zero submission id")
}

fn cid() -> ConversationId {
    ConversationId::new(1).expect("non-zero conversation id")
}

fn mk_model_entry(
    id: EntryId,
    kind: &str,
    msg: &ModelMessage,
    head: Option<EntryId>,
) -> EntryRecord {
    EntryRecord {
        id,
        conversation_id: cid(),
        kind: kind.to_owned(),
        model: Some(vec![msg.to_json().expect("encode msg")]),
        data: None,
        head,
        edits: Vec::new(),
        by_task_id: None,
    }
}
