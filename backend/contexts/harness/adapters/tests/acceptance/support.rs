#![expect(
    clippy::expect_used,
    reason = "black-box acceptance test helpers fail loudly on unexpected setup errors"
)]

use pcode_backend_core::SimClock;
use pcode_delta::JsonValue;
use pcode_durable_engine::{
    ConversationId, DocumentAddress, DocumentScopeKey, EntryQuery, EntryRecord, ScanOrder, Storage,
    SubmissionStatus, TaskRecord, TaskStatus, detect_wait_cycle,
};
use pcode_harness_adapters::{FakeModelProvider, Harness};
use pcode_harness_domain::{
    AssistantContentBlock, AssistantMessage, AssistantStopReason, DOC_INBOX, DOC_LIVE,
    DOC_PROVIDER, InboxState, LiveState, ModelMessage, ModelUsage, ParsedMessage, ProviderState,
    ToolCallBlock, UserContentBlock,
};
use pcode_harness_features::ModelResponse;
use pcode_harness_public::{
    ConversationView, ConversationWindow, HarnessSettings, OnAbortPolicy, SubmitDraft, WhenBusy,
    WhenIdle,
};
use std::collections::BTreeSet;
use std::sync::Arc;

pub(crate) use pcode_durable_sqlite::{FaultInjectingStorage, SqliteStorage};

pub(crate) struct TestEnv {
    pub harness: Harness,
    pub provider: Arc<FakeModelProvider>,
    pub clock: Arc<SimClock>,
}

impl TestEnv {
    pub(crate) async fn run_scenario<Fut>(settings: HarnessSettings, body: impl FnOnce(Self) -> Fut)
    where
        Fut: Future<Output = (Self, ConversationId)>,
    {
        let env = open_sqlite_env(settings);
        let (env, cid) = body(env).await;
        assert_harness_invariants(&env.harness, cid).await;
        env.harness.close().await.expect("close scenario harness");
    }

    pub(crate) async fn run_multi_scenario<Fut>(
        settings: HarnessSettings,
        body: impl FnOnce(Self) -> Fut,
    ) where
        Fut: Future<Output = (Self, Vec<ConversationId>)>,
    {
        let env = open_sqlite_env(settings);
        let (env, cids) = body(env).await;
        for cid in cids {
            assert_harness_invariants(&env.harness, cid).await;
        }
        env.harness
            .close()
            .await
            .expect("close multi-scenario harness");
    }
}

pub(crate) fn open_in_memory_sqlite() -> Arc<SqliteStorage> {
    Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"))
}

fn open_sqlite_env(settings: HarnessSettings) -> TestEnv {
    let storage: Arc<dyn Storage> = open_in_memory_sqlite();
    let clock = Arc::new(SimClock::new(10_000));
    let provider = Arc::new(FakeModelProvider::new());
    let harness = Harness::open(
        storage,
        Arc::<SimClock>::clone(&clock),
        Arc::<FakeModelProvider>::clone(&provider),
        settings,
    )
    .expect("open sqlite harness");
    TestEnv {
        harness,
        provider,
        clock,
    }
}

pub(crate) fn text_response(content: &str) -> ModelResponse {
    ModelResponse {
        message: AssistantMessage {
            api: String::new(),
            provider: String::new(),
            model: String::new(),
            content: vec![AssistantContentBlock::text(content)],
            usage: ModelUsage {
                input_tokens: 12,
                output_tokens: 6,
                total_tokens: 18,
                ..ModelUsage::default()
            },
            stop_reason: AssistantStopReason::Stop,
            thinking_level: None,
            deferred: None,
            error_message: None,
            duration_ms: None,
        },
    }
}

pub(crate) fn tool_response(calls: Vec<ToolCallBlock>) -> ModelResponse {
    ModelResponse {
        message: AssistantMessage {
            api: String::new(),
            provider: String::new(),
            model: String::new(),
            content: calls
                .into_iter()
                .map(AssistantContentBlock::ToolCall)
                .collect(),
            usage: ModelUsage {
                input_tokens: 15,
                output_tokens: 8,
                total_tokens: 23,
                ..ModelUsage::default()
            },
            stop_reason: AssistantStopReason::ToolUse,
            thinking_level: None,
            deferred: None,
            error_message: None,
            duration_ms: None,
        },
    }
}

pub(crate) fn input_draft(
    content: &str,
    request_id: Option<&str>,
    when_busy: WhenBusy,
    on_abort: OnAbortPolicy,
) -> SubmitDraft {
    SubmitDraft::Input {
        content: vec![UserContentBlock::text(content)],
        request_id: request_id.map(str::to_owned),
        when_busy,
        when_idle: WhenIdle::Start,
        on_abort,
        entry_kind: None,
        entry_data: None,
        notify: None,
    }
}

pub(crate) fn message_text(raw: &JsonValue) -> String {
    match ModelMessage::from_json(raw) {
        Ok(ModelMessage::User(u)) => u.text_content(),
        Ok(ModelMessage::Assistant(a)) => a.text_content(),
        Ok(ModelMessage::ToolResult(t)) => t.text_content(),
        Ok(ModelMessage::System(s)) => {
            if s.content.is_empty() {
                s.sections
                    .into_iter()
                    .filter_map(|(_, val)| val)
                    .collect::<Vec<_>>()
                    .join("\n\n")
            } else {
                s.content
            }
        }
        Ok(_) | Err(_) => raw
            .get("content")
            .and_then(JsonValue::as_str)
            .unwrap_or("")
            .to_owned(),
    }
}

pub(crate) async fn read_live_state(harness: &Harness, cid: ConversationId) -> LiveState {
    let view = harness
        .conversation_view(cid, ConversationWindow::default())
        .await
        .expect("query conversation view");
    let obj = view
        .docs
        .get(DOC_LIVE)
        .expect("sys.live document present in view");
    serde_json::from_value(JsonValue::Object(obj.clone())).expect("decode sys.live")
}

async fn assert_global_ids_and_acyclic_graph(harness: &Harness, view: &ConversationView) {
    let mut prev_eid: Option<u64> = None;
    for entry in &view.entries {
        if let Some(prev) = prev_eid {
            assert!(
                entry.id.get() > prev,
                "entry IDs must be strictly increasing: {prev} -> {}",
                entry.id.get()
            );
        }
        prev_eid = Some(entry.id.get());
    }

    let all_tasks = harness
        .session()
        .scan_all_tasks()
        .await
        .expect("oracle: scan all tasks");
    let all_convs = harness
        .session()
        .scan_all_conversations()
        .await
        .expect("oracle: scan all conversations");

    let mut global_ids = BTreeSet::new();
    for conv in &all_convs {
        assert!(
            global_ids.insert(conv.id.get()),
            "global record ID collision on conversation {}",
            conv.id.get()
        );
    }
    for task in &all_tasks {
        assert!(
            global_ids.insert(task.id.get()),
            "global record ID collision on task {}",
            task.id.get()
        );
        if task.status != TaskStatus::Terminal {
            let cycle = detect_wait_cycle(task.id, &[], &all_tasks, &all_convs);
            assert!(
                cycle.is_none(),
                "ownership/wait cycle detected involving task {}: {cycle:?}",
                task.id.get()
            );
        }
    }
    for entry in &view.entries {
        assert!(
            global_ids.insert(entry.id.get()),
            "global record ID collision on entry {}",
            entry.id.get()
        );
    }
}

async fn assert_live_and_inbox_consistency(harness: &Harness, view: &ConversationView) {
    if let Some(live_obj) = view.docs.get(DOC_LIVE) {
        let live: LiveState = serde_json::from_value(JsonValue::Object(live_obj.clone()))
            .expect("oracle: decode sys.live");
        if let Some(run) = &live.run {
            let task = harness
                .session()
                .get_task_published(run.task_id)
                .await
                .expect("oracle: get generation task");
            assert!(
                task.is_some_and(|t| t.status != TaskStatus::Terminal),
                "sys.live.run references a missing or terminal generation task"
            );
        }
        for comp in &live.compactions {
            let task = harness
                .session()
                .get_task_published(comp.task_id)
                .await
                .expect("oracle: get compaction task");
            assert!(
                task.is_some_and(|t| t.status != TaskStatus::Terminal),
                "sys.live.compactions references a missing or terminal task"
            );
        }
    }

    if let Some(inbox_obj) = view.docs.get(DOC_INBOX) {
        let inbox: InboxState = serde_json::from_value(JsonValue::Object(inbox_obj.clone()))
            .expect("oracle: decode sys.inbox");
        for item in &inbox.items {
            let sub = harness
                .session()
                .get_submission(item.submission_id())
                .await
                .expect("oracle: get inbox submission")
                .expect("oracle: inbox item references missing submission");
            assert_eq!(
                sub.status,
                SubmissionStatus::Queued,
                "every item in sys.inbox must correspond to a Queued submission"
            );
        }
    }
}

async fn assert_derived_context_integrity(harness: &Harness, cid: ConversationId) {
    let ctx = harness
        .context(cid, None)
        .await
        .expect("oracle: derive context");
    let mut seen_call_ids = BTreeSet::new();
    for msg in &ctx.messages {
        match ParsedMessage::parse(msg) {
            ParsedMessage::Assistant {
                has_model,
                stop_reason,
                tool_calls,
            } => {
                assert!(
                    has_model,
                    "assistant message without model identity leaked into derived context"
                );
                if let Some(reason) = stop_reason {
                    assert!(
                        !reason.is_excluded_from_context(),
                        "excluded assistant stopReason {reason:?} leaked into derived context"
                    );
                }
                for call in tool_calls {
                    let _ = seen_call_ids.insert(call.id);
                }
            }
            ParsedMessage::ToolResult { call_id } => {
                if let Some(id) = call_id {
                    assert!(
                        seen_call_ids.contains(&id),
                        "orphan toolResult found in derived context without preceding assistant toolCall: {id}"
                    );
                }
            }
            ParsedMessage::System | ParsedMessage::User | ParsedMessage::Other => {}
        }
    }
}

pub(crate) async fn assert_harness_invariants(harness: &Harness, cid: ConversationId) {
    let view = harness
        .conversation_view(cid, ConversationWindow::default())
        .await
        .expect("oracle: query conversation view");

    assert_global_ids_and_acyclic_graph(harness, &view).await;
    assert_live_and_inbox_consistency(harness, &view).await;
    assert_derived_context_integrity(harness, cid).await;
}

pub(crate) fn single_tool_turn(call_id: &str, name: &str, args: &JsonValue) -> ModelResponse {
    tool_response(vec![ToolCallBlock::new(
        call_id,
        name,
        args.as_object().cloned().unwrap_or_default(),
    )])
}

pub(crate) async fn all_tasks(harness: &Harness) -> Vec<TaskRecord> {
    harness
        .session()
        .scan_all_tasks()
        .await
        .expect("scan tasks")
}

pub(crate) async fn all_entries(harness: &Harness, cid: ConversationId) -> Vec<EntryRecord> {
    harness
        .session()
        .scan_entries(
            &EntryQuery {
                conversation_id: cid,
                min_entry_id: None,
                max_entry_id: None,
                order: ScanOrder::Ascending,
            },
            500,
            None,
        )
        .await
        .expect("scan entries")
        .items
}

pub(crate) async fn read_provider_state(harness: &Harness, cid: ConversationId) -> ProviderState {
    let doc = harness
        .session()
        .snapshot_doc(&DocumentAddress {
            kind: DOC_PROVIDER.to_owned(),
            scope: DocumentScopeKey::Conversation(cid),
            key: None,
        })
        .await
        .expect("read provider doc")
        .expect("provider doc exists");
    serde_json::from_value(JsonValue::Object((*doc).clone())).expect("decode provider state")
}
