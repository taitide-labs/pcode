#![expect(
    clippy::expect_used,
    reason = "benchmark setup fails loudly on invalid fixture"
)]

use pcode_durable_core::{
    ConversationId, ConversationRecord, EntryId, EntryRecord, TaskEnvelopeData, TaskEnvelopeState,
    TaskId, TaskRecord, TaskStatus, compute_wake,
};
use pcode_harness_domain::{
    AssistantContentBlock, AssistantMessage, AssistantStopReason, ModelMessage, derive_context,
    select_compaction_range,
};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};

#[global_allocator]
static ALLOC: divan::AllocProfiler = divan::AllocProfiler::system();

fn main() {
    divan::main();
}

fn build_entries(count: usize) -> Vec<EntryRecord> {
    let cid = ConversationId::new(1).expect("cid");
    (0..count)
        .map(|i| {
            let id = EntryId::new(u64::try_from(i + 1).expect("u64")).expect("eid");
            let msg = if i % 2 == 0 {
                ModelMessage::user_text(format!(
                    "user prompt turn {i} with representative payload text"
                ))
            } else {
                ModelMessage::assistant(AssistantMessage {
                    api: "bench".to_owned(),
                    provider: "bench".to_owned(),
                    model: "bench-model".to_owned(),
                    content: vec![AssistantContentBlock::text(format!(
                        "assistant reply turn {i} with detailed technical answer"
                    ))],
                    stop_reason: AssistantStopReason::Stop,
                    ..AssistantMessage::default()
                })
            };
            EntryRecord {
                id,
                conversation_id: cid,
                kind: if i % 2 == 0 {
                    "sys.user".to_owned()
                } else {
                    "sys.assistant".to_owned()
                },
                model: Some(vec![msg.to_json().expect("encode bench model message")]),
                data: None,
                head: None,
                edits: Vec::new(),
                by_task_id: None,
            }
        })
        .collect()
}

fn build_tasks(count: usize) -> (Vec<TaskRecord>, Vec<ConversationRecord>) {
    let cid = ConversationId::new(1).expect("cid");
    let convs = vec![ConversationRecord {
        id: cid,
        parent: None,
        owner: None,
    }];
    let tasks = (0..count)
        .map(|i| {
            let tid = TaskId::new(u64::try_from(i + 1).expect("u64")).expect("tid");
            let owner = if i == 0 {
                None
            } else {
                Some(TaskId::new(u64::try_from(i).expect("u64")).expect("owner"))
            };
            let env = TaskEnvelopeData {
                state: TaskEnvelopeState::Sleeping {
                    checkpoint: json!({}),
                    until: Some(50_000 + u64::try_from(i).expect("u64")),
                    signals: Vec::new(),
                },
                memos: BTreeMap::new(),
                abort_reason: None,
                abandon_on_restart: false,
            };
            let mut rec = TaskRecord {
                id: tid,
                conversation_id: cid,
                kind: "sys.tool".to_owned(),
                version: 1,
                input: json!({}),
                status: if i % 5 == 0 {
                    TaskStatus::Completing
                } else {
                    TaskStatus::Sleeping
                },
                state_data: json!({}),
                owner_task_id: owner,
                background: false,
                abort_requested: false,
                restarts: 0,
                started_at: None,
                ended_at: None,
            };
            env.write_into(&mut rec).expect("encode task");
            rec
        })
        .collect();
    (tasks, convs)
}

#[divan::bench(args = [100, 1_000, 5_000])]
fn derive_context_and_compaction_cut(bencher: divan::Bencher<'_, '_>, entry_count: usize) {
    let entries = build_entries(entry_count);
    bencher.bench(|| {
        let derived = derive_context(&entries);
        let cut = select_compaction_range(&derived, 512);
        (derived.messages.len(), cut.is_some())
    });
}

#[divan::bench(args = [100, 1_000])]
fn compute_wake_task_graph(bencher: divan::Bencher<'_, '_>, task_count: usize) {
    let (tasks, convs) = build_tasks(task_count);
    let blocked = BTreeSet::new();
    bencher.bench(|| compute_wake(&tasks, &convs, &blocked, 10_000, false));
}
