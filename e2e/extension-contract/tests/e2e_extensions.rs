#![expect(
    clippy::expect_used,
    reason = "integration TCK helpers fail loudly on unexpected harness setup errors"
)]

use pcode_backend_core::{Clock, SimClock};
use pcode_delta::JsonValue;
use pcode_durable_core::{
    AbortScope, CompactString, ConversationId, ConversationOwnership, DocumentAddress,
    DocumentScopeKey, EntryQuery, ScanOrder, SignalSpec, Storage, SubmissionStatus, TaskRecord,
    TaskStatus,
};
use pcode_durable_sqlite::{FaultInjectingStorage, SqliteStorage};
use pcode_extension_contract_e2e::{
    ApprovalGateExtension, AtomicDocExtension, CodingToolsExtension, CompositeMcpExtension,
    ParallelBarrierExtension, ProviderPayloadHookExtension, StreamingBashExtension,
    SubagentExtension,
};
use pcode_harness_adapters::{FakeModelProvider, Harness, ModelRouter};
use pcode_harness_public::{
    AgentPatch, FieldPatch, HarnessSettings, OnAbortPolicy, SubmitDraft, WhenBusy, WhenIdle,
};
use pcode_model::{
    AssistantContentBlock, AssistantMessage, AssistantStopReason, ModelInfo, ModelInputModality,
    ModelMessage, ModelRef, ModelResponse, ModelUsage, ToolCallBlock, UserContentBlock,
};
use serde_json::json;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

fn prompt_draft(text: &str) -> SubmitDraft {
    SubmitDraft::Input {
        content: vec![UserContentBlock::text(text)],
        request_id: None,
        when_idle: WhenIdle::Start,
        when_busy: WhenBusy::FollowUp,
        on_abort: OnAbortPolicy::Withdraw,
        entry_kind: None,
        entry_data: None,
        notify: None,
    }
}

fn text_turn(text: &str) -> ModelResponse {
    ModelResponse {
        message: AssistantMessage {
            api: String::new(),
            provider: String::new(),
            model: String::new(),
            content: vec![AssistantContentBlock::text(text)],
            usage: ModelUsage {
                input_tokens: 10,
                output_tokens: 5,
                total_tokens: 15,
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

fn multi_tool_turn(calls: Vec<ToolCallBlock>) -> ModelResponse {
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
                input_tokens: 12,
                output_tokens: 6,
                total_tokens: 18,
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

fn tool_turn(call_id: &str, name: &str, args: &JsonValue) -> ModelResponse {
    multi_tool_turn(vec![ToolCallBlock::new(
        call_id,
        name,
        args.as_object().cloned().unwrap_or_default(),
    )])
}

async fn wait_for_task_matching(
    harness: &Harness,
    predicate: impl Fn(&TaskRecord) -> bool,
) -> TaskRecord {
    let mut commits = harness
        .session()
        .observe_commits()
        .expect("observe commits");
    loop {
        let tasks = harness
            .session()
            .scan_all_tasks()
            .await
            .expect("scan all tasks");
        if let Some(found) = tasks.into_iter().find(&predicate) {
            return found;
        }
        let _pub = tokio::time::timeout(Duration::from_secs(5), commits.next_commit())
            .await
            .expect("timed out waiting for matching task")
            .expect("commit watch ended before matching task appeared");
    }
}

async fn scan_all_entries(
    harness: &Harness,
    cid: ConversationId,
) -> Vec<pcode_durable_core::EntryRecord> {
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

fn find_tool_result_message(
    entries: &[pcode_durable_core::EntryRecord],
    call_id: &str,
) -> (pcode_model::ToolResultMessage, Option<JsonValue>) {
    entries
        .iter()
        .filter(|entry| entry.kind == "sys.tool-result")
        .find_map(|entry| {
            entry.model.as_ref()?.iter().find_map(|msg| {
                if let ModelMessage::ToolResult(res) = msg
                    && res.tool_call_id == call_id
                {
                    Some((res.clone(), entry.data.clone()))
                } else {
                    None
                }
            })
        })
        .expect("missing sys.tool-result for call_id")
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "end-to-end approval gate TCK verifies direct and nested tool interception in one run"
)]
async fn approval_gate_blocks_direct_and_nested_calls_and_resumes_on_signal() {
    let storage: Arc<dyn Storage> =
        Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    let clock: Arc<dyn Clock> = Arc::new(SimClock::new(1_000));
    let provider = Arc::new(FakeModelProvider::new());
    let harness = Harness::open(
        storage,
        clock,
        Arc::<FakeModelProvider>::clone(&provider),
        HarnessSettings::default(),
    )
    .expect("open harness");

    let mut initial = BTreeMap::new();
    initial.insert("README.md".to_owned(), "hello pcode".to_owned());
    let coding = Arc::new(CodingToolsExtension::new(initial));
    let mcp = Arc::new(CompositeMcpExtension::new());
    let gate = Arc::new(ApprovalGateExtension::for_tools(vec![
        "write_file".to_owned(),
        "mcp__fetch_issue".to_owned(),
    ]));
    harness
        .register_extension(Arc::<CodingToolsExtension>::clone(&coding))
        .expect("register coding extension");
    harness
        .register_extension(Arc::<CompositeMcpExtension>::clone(&mcp))
        .expect("register mcp extension");
    harness
        .register_extension(Arc::<ApprovalGateExtension>::clone(&gate))
        .expect("register approval gate extension");

    let cid = harness.root().await.expect("root");
    provider.push_response(Ok(tool_turn(
        "c-read",
        "read_file",
        &json!({ "path": "README.md" }),
    )));
    provider.push_response(Ok(tool_turn(
        "c-write",
        "write_file",
        &json!({ "path": "README.md", "content": "updated" }),
    )));
    provider.push_response(Ok(tool_turn("c-batch", "batch_issues", &json!({}))));
    provider.push_response(Ok(text_turn("all gated calls done")));

    harness.resume().expect("resume scheduler");
    let sub = harness
        .submit(cid, prompt_draft("update README and fetch issues"))
        .await
        .expect("submit");

    let write_task = wait_for_task_matching(&harness, |t| {
        t.kind == "sys.tool"
            && t.status() == TaskStatus::Sleeping
            && t.input.get("callId").and_then(JsonValue::as_str) == Some("c-write")
    })
    .await;
    assert_eq!(
        coding.read_workspace("README.md").as_deref(),
        Some("hello pcode"),
        "write_file must remain blocked before direct approval signal"
    );

    let approve_spec = SignalSpec::new(
        ApprovalGateExtension::SIGNAL_APPROVE,
        1,
        Arc::new(|_| true),
        None,
    )
    .expect("approve spec");
    let _direct_sig = harness
        .deliver_signal(
            write_task.id,
            &approve_spec,
            ApprovalGateExtension::DIRECT_SIGNAL_KEY,
            json!({ "by": "operator" }),
        )
        .await
        .expect("deliver direct approve");

    let nested_sync_task = wait_for_task_matching(&harness, |t| {
        t.kind == "sys.tool"
            && t.status() == TaskStatus::Sleeping
            && t.input.get("callId").and_then(JsonValue::as_str) == Some("c-batch/issue-101")
    })
    .await;
    let _nested1 = harness
        .deliver_signal(
            nested_sync_task.id,
            &approve_spec,
            ApprovalGateExtension::NESTED_SIGNAL_KEY,
            json!({ "by": "operator", "nested": 1 }),
        )
        .await
        .expect("deliver nested sync approve");

    let nested_async_task = wait_for_task_matching(&harness, |t| {
        t.kind == "sys.tool"
            && t.status() == TaskStatus::Sleeping
            && t.input.get("callId").and_then(JsonValue::as_str) == Some("c-batch/issue-202")
    })
    .await;
    let _nested2 = harness
        .deliver_signal(
            nested_async_task.id,
            &approve_spec,
            ApprovalGateExtension::NESTED_SIGNAL_KEY,
            json!({ "by": "operator", "nested": 2 }),
        )
        .await
        .expect("deliver nested async approve");

    let done = tokio::time::timeout(
        Duration::from_secs(5),
        harness.wait_submission(sub.submission_id),
    )
    .await
    .expect("submission finishes after approvals")
    .expect("wait submission");
    assert_eq!(
        done.status,
        SubmissionStatus::Done,
        "submission must settle Done after direct and nested approvals"
    );
    assert_eq!(
        coding.read_workspace("README.md").as_deref(),
        Some("updated"),
        "write_file must apply after approval"
    );

    let observed = gate.observed_calls();
    assert!(
        observed
            .iter()
            .any(|call| call.name == "write_file" && call.parent.is_none()),
        "approval gate must observe direct write_file with parent == None"
    );
    assert!(
        observed.iter().any(|call| {
            call.name == "mcp__fetch_issue"
                && call
                    .parent
                    .as_ref()
                    .is_some_and(|parent| parent.call_id == "c-batch")
        }),
        "approval gate must observe nested mcp__fetch_issue with parent.is_some() referencing c-batch"
    );

    let entries = scan_all_entries(&harness, cid).await;
    let (batch_res, _) = find_tool_result_message(&entries, "c-batch");
    let batch_text = batch_res.text_content();
    assert!(
        batch_text.contains("issue-#101:Fix durability"),
        "batch result must include sync nested issue-101: {batch_text}"
    );
    assert!(
        batch_text.contains("issue-#202:Fix durability"),
        "batch result must include async nested issue-202: {batch_text}"
    );
    assert!(
        batch_text.contains("issueId"),
        "batch result must include nested tool subject: {batch_text}"
    );
    assert!(
        mcp.wrapped_invocations() >= 3,
        "wrap_tool must wrap both top-level and nested tools"
    );

    harness.close().await.expect("close harness");
}

#[tokio::test]
async fn subagent_reads_real_child_reply_and_runs_multi_turn_follow_up() {
    let storage: Arc<dyn Storage> =
        Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    let clock: Arc<dyn Clock> = Arc::new(SimClock::new(2_000));
    let provider = Arc::new(FakeModelProvider::new());
    let harness = Harness::open(
        storage,
        clock,
        Arc::<FakeModelProvider>::clone(&provider),
        HarnessSettings::default(),
    )
    .expect("open harness");
    harness
        .register_extension(Arc::new(SubagentExtension))
        .expect("register subagent extension");

    let inherited_model = ModelRef::try_new("default", "inherited-model").expect("valid ref");
    let cid = harness
        .create_conversation(
            ConversationOwnership::Ownerless,
            Some(AgentPatch {
                model: FieldPatch::Set(inherited_model.clone()),
                ..AgentPatch::default()
            }),
        )
        .await
        .expect("create conversation");

    provider.push_response(Ok(tool_turn(
        "c-sub",
        "subagent",
        &json!({
            "prompt": "research kernel",
            "followUpPrompt": "condense findings"
        }),
    )));
    provider.push_response(Ok(text_turn("raw child findings")));
    provider.push_response(Ok(text_turn("final synthesized kernel summary")));
    provider.push_response(Ok(text_turn("parent synthesized answer")));

    let sub = harness
        .submit(cid, prompt_draft("delegate multi-turn research"))
        .await
        .expect("submit");
    let done = tokio::time::timeout(
        Duration::from_secs(5),
        harness.wait_submission(sub.submission_id),
    )
    .await
    .expect("wait submission timeout")
    .expect("wait submission");
    assert_eq!(
        done.status,
        SubmissionStatus::Done,
        "multi-turn subagent run must complete"
    );

    let reqs = provider.recorded_requests();
    assert_eq!(
        reqs.len(),
        4,
        "expected parent turn1 + child turn1 + child turn2 + parent final turn"
    );
    assert_eq!(
        reqs.get(1).expect("child turn 1 request").model,
        inherited_model,
        "child conversation must inherit parent sys.agent.model"
    );
    assert_eq!(
        reqs.get(2).expect("child turn 2 request").model,
        inherited_model,
        "child second turn must preserve inherited model"
    );

    let entries = scan_all_entries(&harness, cid).await;
    let (sub_res, _) = find_tool_result_message(&entries, "c-sub");
    assert_eq!(
        sub_res.text_content(),
        "final synthesized kernel summary",
        "SubagentTool must read child conversation's actual final assistant reply entry"
    );
    assert_eq!(
        sub_res
            .details
            .as_ref()
            .and_then(|d| d.get("turns"))
            .and_then(JsonValue::as_u64),
        Some(2),
        "SubagentTool details must report 2 completed child turns"
    );

    harness.close().await.expect("close harness");
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "verifies both in-flight steer and in-flight abort controls on subagent child conversations"
)]
async fn subagent_supports_in_flight_steer_and_abort_control() {
    let storage: Arc<dyn Storage> =
        Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    let clock: Arc<dyn Clock> = Arc::new(SimClock::new(2_500));
    let provider = Arc::new(FakeModelProvider::new());
    let harness = Harness::open(
        storage,
        clock,
        Arc::<FakeModelProvider>::clone(&provider),
        HarnessSettings::default(),
    )
    .expect("open harness");

    let coding = Arc::new(CodingToolsExtension::new(BTreeMap::new()));
    harness
        .register_extension(Arc::<CodingToolsExtension>::clone(&coding))
        .expect("register coding");
    harness
        .register_extension(Arc::new(ApprovalGateExtension::new("write_file")))
        .expect("register gate");
    harness
        .register_extension(Arc::new(SubagentExtension))
        .expect("register subagent");

    let cid = harness.root().await.expect("root");
    harness.resume().expect("resume scheduler");

    provider.push_response(Ok(tool_turn(
        "c-sub-steer",
        "subagent",
        &json!({ "prompt": "edit draft" }),
    )));
    provider.push_response(Ok(tool_turn(
        "c-child-write-1",
        "write_file",
        &json!({ "path": "draft.txt", "content": "v1" }),
    )));
    provider.push_response(Ok(text_turn("steered durability explanation")));
    provider.push_response(Ok(text_turn("parent got steered result")));

    let steer_sub = harness
        .submit(cid, prompt_draft("run steerable subagent"))
        .await
        .expect("submit steer run");

    let child_write = wait_for_task_matching(&harness, |t| {
        t.kind == "sys.tool"
            && t.status() == TaskStatus::Sleeping
            && t.input.get("callId").and_then(JsonValue::as_str) == Some("c-child-write-1")
    })
    .await;
    let subagent_task = wait_for_task_matching(&harness, |t| {
        t.kind == "sys.tool"
            && t.status() == TaskStatus::Sleeping
            && t.input.get("callId").and_then(JsonValue::as_str) == Some("c-sub-steer")
    })
    .await;

    let steer_spec = SignalSpec::new(SubagentExtension::SIGNAL_STEER, 1, Arc::new(|_| true), None)
        .expect("steer spec");
    let _steer_delivered = harness
        .deliver_signal(
            subagent_task.id,
            &steer_spec,
            SubagentExtension::SIGNAL_CTRL_KEY,
            json!({ "text": "switch focus to durability" }),
        )
        .await
        .expect("deliver steer signal");

    let _subagent_reparked = wait_for_task_matching(&harness, |t| {
        t.id == subagent_task.id
            && t.status() == TaskStatus::Sleeping
            && t.envelope
                .checkpoint()
                .is_some_and(|cp| cp.to_string().contains("turn-steer"))
    })
    .await;

    let approve_spec = SignalSpec::new(
        ApprovalGateExtension::SIGNAL_APPROVE,
        1,
        Arc::new(|_| true),
        None,
    )
    .expect("approve spec");
    let _approved = harness
        .deliver_signal(
            child_write.id,
            &approve_spec,
            ApprovalGateExtension::DIRECT_SIGNAL_KEY,
            json!({ "ok": true }),
        )
        .await
        .expect("approve child write");

    let steer_done = tokio::time::timeout(
        Duration::from_secs(5),
        harness.wait_submission(steer_sub.submission_id),
    )
    .await
    .expect("steer run timeout")
    .expect("steer run wait");
    assert_eq!(
        steer_done.status,
        SubmissionStatus::Done,
        "steered subagent run must settle Done"
    );

    let entries = scan_all_entries(&harness, cid).await;
    let (steer_res, _) = find_tool_result_message(&entries, "c-sub-steer");
    assert_eq!(
        steer_res.text_content(),
        "steered durability explanation",
        "steered subagent must return child assistant reply after steer"
    );
    assert_eq!(
        steer_res
            .details
            .as_ref()
            .and_then(|d| d.get("steered"))
            .and_then(JsonValue::as_bool),
        Some(true),
        "steered subagent details must mark steered=true"
    );
    let steer_delivered_to_model = provider.recorded_requests().iter().any(|req| {
        req.messages.iter().any(|msg| {
            matches!(msg, ModelMessage::User(u) if u.text_content().contains("switch focus to durability"))
        })
    });
    assert!(
        steer_delivered_to_model,
        "child conversation must receive steered prompt in subsequent model request"
    );

    provider.push_response(Ok(tool_turn(
        "c-sub-abort",
        "subagent",
        &json!({ "prompt": "long task to abort" }),
    )));
    provider.push_response(Ok(tool_turn(
        "c-child-write-2",
        "write_file",
        &json!({ "path": "never.txt", "content": "x" }),
    )));
    provider.push_response(Ok(text_turn("parent observed child abort")));

    let abort_sub = harness
        .submit(cid, prompt_draft("run abortable subagent"))
        .await
        .expect("submit abort run");

    let child_write_2 = wait_for_task_matching(&harness, |t| {
        t.kind == "sys.tool"
            && t.status() == TaskStatus::Sleeping
            && t.input.get("callId").and_then(JsonValue::as_str) == Some("c-child-write-2")
    })
    .await;
    let subagent_abort_task = wait_for_task_matching(&harness, |t| {
        t.kind == "sys.tool"
            && t.status() == TaskStatus::Sleeping
            && t.input.get("callId").and_then(JsonValue::as_str) == Some("c-sub-abort")
    })
    .await;

    let abort_spec = SignalSpec::new(SubagentExtension::SIGNAL_ABORT, 1, Arc::new(|_| true), None)
        .expect("abort spec");
    let _abort_delivered = harness
        .deliver_signal(
            subagent_abort_task.id,
            &abort_spec,
            SubagentExtension::SIGNAL_CTRL_KEY,
            json!({ "reason": "operator cancelled child" }),
        )
        .await
        .expect("deliver abort signal");

    let abort_done = tokio::time::timeout(
        Duration::from_secs(5),
        harness.wait_submission(abort_sub.submission_id),
    )
    .await
    .expect("abort run timeout")
    .expect("abort run wait");
    assert_eq!(
        abort_done.status,
        SubmissionStatus::Done,
        "parent run must finish cleanly after subagent aborts child"
    );

    let entries_after = scan_all_entries(&harness, cid).await;
    let (abort_res, _) = find_tool_result_message(&entries_after, "c-sub-abort");
    assert_eq!(
        abort_res.text_content(),
        "subagent aborted",
        "aborted subagent must report aborted result"
    );
    assert_eq!(
        abort_res
            .details
            .as_ref()
            .and_then(|d| d.get("status"))
            .and_then(JsonValue::as_str),
        Some("aborted"),
        "aborted subagent details must mark status=aborted"
    );
    assert_eq!(
        coding.read_workspace("never.txt"),
        None,
        "aborted child write_file must never execute"
    );
    let aborted_child_task = harness
        .session()
        .get_task_published(child_write_2.id)
        .await
        .expect("get aborted child task")
        .expect("aborted child task exists");
    assert_eq!(
        aborted_child_task.status(),
        TaskStatus::Terminal,
        "child tool task must settle Terminal after subagent abort_conversation + wait_for_idle"
    );

    harness.close().await.expect("close harness");
}

#[tokio::test]
async fn tool_search_dynamically_discovers_and_unlocks_deferred_tools() {
    let storage: Arc<dyn Storage> =
        Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    let clock: Arc<dyn Clock> = Arc::new(SimClock::new(3_000));
    let provider = Arc::new(FakeModelProvider::new());
    let harness = Harness::open(
        storage,
        clock,
        Arc::<FakeModelProvider>::clone(&provider),
        HarnessSettings::default(),
    )
    .expect("open harness");
    let mcp = Arc::new(CompositeMcpExtension::new());
    harness
        .register_extension(Arc::<CompositeMcpExtension>::clone(&mcp))
        .expect("register mcp extension");

    let cid = harness.root().await.expect("root");
    provider.push_response(Ok(tool_turn(
        "c-search-deploy",
        "tool_search",
        &json!({ "query": "deploy" }),
    )));
    provider.push_response(Ok(tool_turn("c-deploy", "deploy_prod", &json!({}))));
    provider.push_response(Ok(tool_turn(
        "c-search-audit",
        "tool_search",
        &json!({ "query": "compliance" }),
    )));
    provider.push_response(Ok(tool_turn("c-audit", "audit_logs", &json!({}))));
    provider.push_response(Ok(text_turn("deployed and audited")));

    let sub = harness
        .submit(cid, prompt_draft("discover and invoke deferred tools"))
        .await
        .expect("submit");
    let done = tokio::time::timeout(
        Duration::from_secs(5),
        harness.wait_submission(sub.submission_id),
    )
    .await
    .expect("tool_search run timeout")
    .expect("wait submission");
    assert_eq!(
        done.status,
        SubmissionStatus::Done,
        "dynamic tool_search flow must settle Done"
    );

    let reqs = provider.recorded_requests();
    assert_eq!(reqs.len(), 5, "expected 5 turns in dynamic discovery flow");

    let turn1_names: Vec<&str> = reqs
        .first()
        .expect("turn 1")
        .tools
        .iter()
        .map(|t| t.name.as_str())
        .collect();
    assert!(
        !turn1_names.contains(&"mcp__fetch_issue"),
        "tools-only MCP tool must stay hidden from model"
    );
    assert!(
        !turn1_names.contains(&"deploy_prod"),
        "deferred deploy_prod must not be offered before search"
    );
    assert!(
        !turn1_names.contains(&"audit_logs"),
        "deferred audit_logs must not be offered before search"
    );

    let turn2_names: Vec<&str> = reqs
        .get(1)
        .expect("turn 2")
        .tools
        .iter()
        .map(|t| t.name.as_str())
        .collect();
    assert!(
        turn2_names.contains(&"deploy_prod"),
        "query `deploy` must dynamically unlock deploy_prod"
    );
    assert!(
        !turn2_names.contains(&"audit_logs"),
        "query `deploy` must NOT unlock unrelated audit_logs"
    );

    let turn4_names: Vec<&str> = reqs
        .get(3)
        .expect("turn 4")
        .tools
        .iter()
        .map(|t| t.name.as_str())
        .collect();
    assert!(
        turn4_names.contains(&"audit_logs"),
        "query `compliance` must dynamically match audit_logs by description"
    );

    harness.close().await.expect("close harness");
}

#[tokio::test]
async fn streaming_bash_honors_tail_output_window_and_details() {
    let storage: Arc<dyn Storage> =
        Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    let clock: Arc<dyn Clock> = Arc::new(SimClock::new(4_000));
    let provider = Arc::new(FakeModelProvider::new());
    let harness = Harness::open(
        storage,
        clock,
        Arc::<FakeModelProvider>::clone(&provider),
        HarnessSettings::default(),
    )
    .expect("open harness");

    let bash_tail = Arc::new(StreamingBashExtension::new(32, 2));
    harness
        .register_extension(Arc::<StreamingBashExtension>::clone(&bash_tail))
        .expect("register streaming bash");

    let cid = harness.root().await.expect("root");
    provider.push_response(Ok(tool_turn(
        "c-bash-tail",
        "streaming_bash",
        &json!({
            "command": "seq 1 5",
            "lines": ["line-1", "line-2", "line-3", "line-4", "line-5"],
            "skipBytes": 10,
            "skipLines": 1
        }),
    )));
    provider.push_response(Ok(text_turn("tail inspected")));

    let sub = harness
        .submit(cid, prompt_draft("run tail bash"))
        .await
        .expect("submit tail bash");
    let done = tokio::time::timeout(
        Duration::from_secs(5),
        harness.wait_submission(sub.submission_id),
    )
    .await
    .expect("tail bash timeout")
    .expect("tail bash wait");
    assert_eq!(
        done.status,
        SubmissionStatus::Done,
        "streaming tail bash run must settle Done"
    );

    let window = bash_tail
        .observed_window()
        .expect("tail streaming_bash must receive OutputWindow");
    assert_eq!(
        window.max_bytes, 32,
        "OutputWindow.max_bytes must match descriptor output_limits"
    );
    assert_eq!(
        window.max_lines, 2,
        "OutputWindow.max_lines must match descriptor output_limits"
    );

    let entries = scan_all_entries(&harness, cid).await;
    let (tail_res, tail_data) = find_tool_result_message(&entries, "c-bash-tail");
    let tail_text = tail_res.text_content();
    assert!(
        tail_text.contains("line-5") && !tail_text.contains("line-1"),
        "tail retention must keep latest lines and drop head lines: {tail_text:?}"
    );
    assert_eq!(
        tail_res
            .details
            .as_ref()
            .and_then(|d| d.get("command"))
            .and_then(JsonValue::as_str),
        Some("seq 1 5"),
        "report_details must flow into tool result details when explicit details is None"
    );
    let has_trunc_diag = tail_data
        .as_ref()
        .and_then(|d| d.get("diagnostics"))
        .and_then(JsonValue::as_array)
        .is_some_and(|arr| {
            arr.iter()
                .any(|d| d.get("code").and_then(JsonValue::as_str) == Some("output_truncated"))
        });
    assert!(
        has_trunc_diag,
        "truncated streaming output must record output_truncated diagnostic"
    );
    harness.close().await.expect("close tail harness");
}

#[tokio::test]
async fn streaming_bash_cancels_immediately_on_abort_under_resume() {
    let storage: Arc<dyn Storage> =
        Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    let clock: Arc<dyn Clock> = Arc::new(SimClock::new(4_500));
    let provider = Arc::new(FakeModelProvider::new());
    let harness = Harness::open(
        storage,
        clock,
        Arc::<FakeModelProvider>::clone(&provider),
        HarnessSettings::default(),
    )
    .expect("open harness");
    let bash_cancel = Arc::new(StreamingBashExtension::new(1_024, 20));
    harness
        .register_extension(Arc::<StreamingBashExtension>::clone(&bash_cancel))
        .expect("register cancel bash");

    let cid = harness.root().await.expect("root");
    provider.push_response(Ok(tool_turn(
        "c-bash-cancel",
        "streaming_bash",
        &json!({
            "command": "tail -f /var/log/app",
            "lines": ["booting"],
            "waitForCancel": true
        }),
    )));
    harness.resume().expect("resume harness");
    let _sub = harness
        .submit(cid, prompt_draft("stream forever until aborted"))
        .await
        .expect("submit cancel bash");

    tokio::time::timeout(Duration::from_secs(5), bash_cancel.wait_started())
        .await
        .expect("streaming_bash must start streaming promptly");
    assert!(
        !bash_cancel.was_cancelled(),
        "CancelToken must not be cancelled before abort_conversation"
    );

    let abort_res = harness
        .abort_conversation(cid, AbortScope::ForegroundOnly)
        .await
        .expect("abort conversation");
    assert!(
        !abort_res.aborted_tasks.is_empty(),
        "abort_conversation must target running streaming_bash task"
    );
    tokio::time::timeout(Duration::from_secs(5), harness.wait_for_idle(cid))
        .await
        .expect("conversation must go idle immediately on CancelToken cancellation")
        .expect("wait for idle");
    assert!(
        bash_cancel.was_cancelled(),
        "streaming_bash must wake immediately from CancelToken::cancelled() on abort"
    );
    let entries = scan_all_entries(&harness, cid).await;
    let (aborted_res, _) = find_tool_result_message(&entries, "c-bash-cancel");
    assert!(
        aborted_res.is_error,
        "aborted streaming_bash tool result must be marked is_error"
    );
    assert!(
        aborted_res.text_content().contains("aborted"),
        "aborted streaming_bash tool result must explain abort: {}",
        aborted_res.text_content()
    );

    harness.close().await.expect("close cancel harness");
}

#[tokio::test]
async fn parallel_barrier_tools_execute_concurrently_under_harness_resume() {
    let storage: Arc<dyn Storage> =
        Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    let clock: Arc<dyn Clock> = Arc::new(SimClock::new(5_000));
    let provider = Arc::new(FakeModelProvider::new());
    let harness = Harness::open(
        storage,
        clock,
        Arc::<FakeModelProvider>::clone(&provider),
        HarnessSettings::default(),
    )
    .expect("open harness");

    let barrier_ext = Arc::new(ParallelBarrierExtension::new(2));
    harness
        .register_extension(Arc::<ParallelBarrierExtension>::clone(&barrier_ext))
        .expect("register parallel barrier extension");

    let cid = harness.root().await.expect("root");
    provider.push_response(Ok(multi_tool_turn(vec![
        ToolCallBlock::new(
            "c-par-a",
            "parallel_barrier",
            json!({ "label": "alpha" })
                .as_object()
                .cloned()
                .unwrap_or_default(),
        ),
        ToolCallBlock::new(
            "c-par-b",
            "parallel_barrier",
            json!({ "label": "beta" })
                .as_object()
                .cloned()
                .unwrap_or_default(),
        ),
    ])));
    provider.push_response(Ok(text_turn("both parallel tools synchronized")));

    harness.resume().expect("resume concurrent scheduler");
    let sub = harness
        .submit(cid, prompt_draft("run two barrier tools in parallel"))
        .await
        .expect("submit");
    let done = tokio::time::timeout(
        Duration::from_secs(5),
        harness.wait_submission(sub.submission_id),
    )
    .await
    .expect("parallel barrier tools must not deadlock")
    .expect("wait submission");
    assert_eq!(
        done.status,
        SubmissionStatus::Done,
        "parallel barrier submission must settle Done"
    );
    assert_eq!(
        barrier_ext.peak_concurrent(),
        2,
        "two Parallel tools must overlap concurrently under Harness::resume()"
    );

    let entries = scan_all_entries(&harness, cid).await;
    let (res_a, _) = find_tool_result_message(&entries, "c-par-a");
    let (res_b, _) = find_tool_result_message(&entries, "c-par-b");
    assert_eq!(
        res_a.text_content(),
        "barrier-passed:alpha:parties=2",
        "first parallel tool must pass barrier with 2 parties"
    );
    assert_eq!(
        res_b.text_content(),
        "barrier-passed:beta:parties=2",
        "second parallel tool must pass barrier with 2 parties"
    );

    harness.close().await.expect("close harness");
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "end-to-end atomic ExtensionTaskHandler TCK verifies graceful restart and crash-fault replay"
)]
async fn atomic_doc_extension_task_commits_batch_atomically_and_survives_restart() {
    let mem = Arc::new(SqliteStorage::open_in_memory().expect("open sqlite"));
    let clock: Arc<dyn Clock> = Arc::new(SimClock::new(6_000));

    let provider1 = Arc::new(FakeModelProvider::new());
    let h1 = Harness::open(
        Arc::<SqliteStorage>::clone(&mem),
        Arc::clone(&clock),
        Arc::<FakeModelProvider>::clone(&provider1),
        HarnessSettings::default(),
    )
    .expect("open h1");
    let ext1 = Arc::new(AtomicDocExtension::new());
    h1.register_extension(Arc::<AtomicDocExtension>::clone(&ext1))
        .expect("register atomic doc ext1");

    let cid = h1.root().await.expect("root");
    provider1.push_response(Ok(tool_turn(
        "c-atomic",
        "spawn_atomic_doc",
        &json!({ "docKey": "release-1", "value": "alpha" }),
    )));
    let sub = h1
        .submit(cid, prompt_draft("run atomic doc workflow"))
        .await
        .expect("submit");
    h1.run_until_idle().await.expect("run phase 1 until sleep");

    let doc_addr = DocumentAddress::try_new(
        AtomicDocExtension::DOC_KIND,
        DocumentScopeKey::Conversation(cid),
        Some(CompactString::const_new("release-1")),
    )
    .expect("valid atomic doc address");
    let prepared_doc = h1
        .session()
        .snapshot_doc(&doc_addr)
        .await
        .expect("snapshot prepared doc")
        .expect("prepared custom doc must exist");
    assert_eq!(
        prepared_doc.get("stage").and_then(JsonValue::as_str),
        Some("prepared"),
        "phase 1 must atomically persist prepared doc"
    );
    let atomic_task = h1
        .session()
        .scan_all_tasks()
        .await
        .expect("scan tasks h1")
        .into_iter()
        .find(|t| t.kind == AtomicDocExtension::TASK_KIND)
        .expect("atomic doc task created");
    assert_eq!(
        atomic_task.status(),
        TaskStatus::Sleeping,
        "atomic doc task must sleep awaiting finalize signal"
    );
    h1.close().await.expect("close h1");

    let faulty = Arc::new(FaultInjectingStorage::new(Arc::<SqliteStorage>::clone(
        &mem,
    )));
    let provider2 = Arc::new(FakeModelProvider::new());
    let h2 = Harness::open(
        Arc::<FaultInjectingStorage>::clone(&faulty),
        Arc::clone(&clock),
        Arc::<FakeModelProvider>::clone(&provider2),
        HarnessSettings::default(),
    )
    .expect("open h2");
    let ext2 = Arc::new(AtomicDocExtension::new());
    h2.register_extension(Arc::<AtomicDocExtension>::clone(&ext2))
        .expect("register atomic doc ext2");
    h2.reconcile_on_open().await.expect("reconcile h2");

    let survived_doc = h2
        .session()
        .snapshot_doc(&doc_addr)
        .await
        .expect("snapshot doc after restart")
        .expect("prepared doc must survive restart");
    assert_eq!(
        survived_doc.get("stage").and_then(JsonValue::as_str),
        Some("prepared"),
        "prepared doc must remain intact after graceful restart"
    );

    let finalize_spec = SignalSpec::new(
        AtomicDocExtension::SIGNAL_FINALIZE,
        1,
        Arc::new(|_| true),
        None,
    )
    .expect("finalize spec");
    let _sig = h2
        .deliver_signal(
            atomic_task.id,
            &finalize_spec,
            AtomicDocExtension::SIGNAL_FINALIZE_KEY,
            json!({ "suffix": "-committed" }),
        )
        .await
        .expect("deliver finalize signal");

    let base_commits = faulty.total_commits();
    faulty.crash_after(base_commits.saturating_add(1));
    let crash_res = h2.run_until_idle().await;
    assert!(
        crash_res.is_err(),
        "fault injection must fail phase 2 atomic commit"
    );
    assert_eq!(
        ext2.phase_invocations(),
        1,
        "phase 2 must have attempted commit once before crash"
    );

    let provider3 = Arc::new(FakeModelProvider::new());
    provider3.push_response(Ok(text_turn("atomic doc finalized")));
    let h3 = Harness::open(
        mem,
        clock,
        Arc::<FakeModelProvider>::clone(&provider3),
        HarnessSettings::default(),
    )
    .expect("open h3");
    let ext3 = Arc::new(AtomicDocExtension::new());
    h3.register_extension(Arc::<AtomicDocExtension>::clone(&ext3))
        .expect("register atomic doc ext3");
    h3.reconcile_on_open().await.expect("reconcile h3");

    let pre_replay_doc = h3
        .session()
        .snapshot_doc(&doc_addr)
        .await
        .expect("read doc before replay")
        .expect("doc exists before replay");
    assert_eq!(
        pre_replay_doc.get("stage").and_then(JsonValue::as_str),
        Some("prepared"),
        "failed atomic batch commit must not partially mutate custom doc"
    );
    let pre_replay_audits = scan_all_entries(&h3, cid)
        .await
        .into_iter()
        .filter(|e| e.kind == AtomicDocExtension::AUDIT_ENTRY_KIND)
        .count();
    assert_eq!(
        pre_replay_audits, 0,
        "failed atomic batch commit must not append audit entry"
    );

    h3.run_until_idle().await.expect("replay and converge h3");

    let final_task = h3
        .session()
        .get_task_published(atomic_task.id)
        .await
        .expect("get final task")
        .expect("final task exists");
    assert_eq!(
        final_task.status(),
        TaskStatus::Terminal,
        "atomic doc task must settle Terminal after replay"
    );
    let final_doc = h3
        .session()
        .snapshot_doc(&doc_addr)
        .await
        .expect("snapshot final doc")
        .expect("final doc exists");
    assert_eq!(
        final_doc.get("stage").and_then(JsonValue::as_str),
        Some("finalized"),
        "replayed atomic batch must update custom doc to finalized"
    );
    assert_eq!(
        final_doc.get("value").and_then(JsonValue::as_str),
        Some("alpha-committed"),
        "replayed atomic batch must persist finalized value"
    );

    let post_replay_audits = scan_all_entries(&h3, cid)
        .await
        .into_iter()
        .filter(|e| e.kind == AtomicDocExtension::AUDIT_ENTRY_KIND)
        .count();
    assert_eq!(
        post_replay_audits, 1,
        "atomic audit entry must be appended exactly once across crash replay"
    );

    let done_sub = h3
        .session()
        .get_submission(sub.submission_id)
        .await
        .expect("get submission")
        .expect("submission exists");
    assert_eq!(
        done_sub.status,
        SubmissionStatus::Done,
        "parent submission must complete Done once atomic task settles"
    );

    h3.close().await.expect("close h3");
}

fn make_scripted_provider(
    provider: &str,
    model_id: &str,
    context_window: usize,
    reply: &str,
) -> Arc<FakeModelProvider> {
    let fake = Arc::new(FakeModelProvider::new());
    fake.set_model_info(ModelInfo {
        api: format!("{provider}-api"),
        provider: provider.to_owned(),
        model_id: model_id.to_owned(),
        context_window,
        max_output_tokens: 4_096,
        supports_reasoning: true,
        input_modalities: vec![ModelInputModality::Text],
    });
    fake.push_response(Ok(text_turn(reply)));
    fake
}

fn assert_wire_payload_mutated(
    payload: &JsonValue,
    expected_tag: &str,
    expected_provider: &str,
    expected_model_id: &str,
    expected_window: u64,
) {
    assert_eq!(
        payload.get("extensionTag").and_then(JsonValue::as_str),
        Some(expected_tag),
        "before_provider_request must mutate wire payload with extensionTag"
    );
    assert_eq!(
        payload.get("hookedProvider").and_then(JsonValue::as_str),
        Some(expected_provider),
        "wire payload must carry ModelInfo.provider"
    );
    assert_eq!(
        payload.get("hookedModelId").and_then(JsonValue::as_str),
        Some(expected_model_id),
        "wire payload must carry ModelInfo.model_id"
    );
    assert_eq!(
        payload
            .get("hookedContextWindow")
            .and_then(JsonValue::as_u64),
        Some(expected_window),
        "wire payload must carry ModelInfo.context_window"
    );
}

#[tokio::test]
async fn dynamic_second_provider_in_model_router_receives_mutated_wire_payload() {
    let storage: Arc<dyn Storage> =
        Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    let clock: Arc<dyn Clock> = Arc::new(SimClock::new(7_000));

    let primary = make_scripted_provider("primary", "primary-v1", 64_000, "reply from primary");
    let router = ModelRouter::new();
    let _prev = router
        .register("primary", Arc::<FakeModelProvider>::clone(&primary))
        .expect("register primary provider");

    let settings = HarnessSettings {
        default_model: ModelRef::try_new("primary", "primary-v1").expect("valid ref"),
        ..HarnessSettings::default()
    };
    let harness = Harness::open(storage, clock, router, settings).expect("open harness");
    let payload_hook = Arc::new(ProviderPayloadHookExtension::new("tck-wire-tag"));
    harness
        .register_extension(Arc::<ProviderPayloadHookExtension>::clone(&payload_hook))
        .expect("register payload hook extension");

    let cid = harness.root().await.expect("root");
    let sub1 = harness
        .submit(cid, prompt_draft("hello primary"))
        .await
        .expect("submit turn 1");
    let done1 = tokio::time::timeout(
        Duration::from_secs(5),
        harness.wait_submission(sub1.submission_id),
    )
    .await
    .expect("turn 1 timeout")
    .expect("turn 1 wait");
    assert_eq!(
        done1.status,
        SubmissionStatus::Done,
        "primary provider turn must settle Done"
    );

    let secondary =
        make_scripted_provider("secondary", "secondary-v2", 200_000, "reply from secondary");
    let _prev_sec = harness
        .models()
        .register("secondary", Arc::<FakeModelProvider>::clone(&secondary))
        .expect("hot-register secondary provider without reopening Harness");
    harness
        .configure_agent(
            cid,
            AgentPatch {
                model: FieldPatch::Set(
                    ModelRef::try_new("secondary", "secondary-v2").expect("valid ref"),
                ),
                ..AgentPatch::default()
            },
        )
        .await
        .expect("switch conversation to secondary provider");

    let sub2 = harness
        .submit(cid, prompt_draft("hello secondary"))
        .await
        .expect("submit turn 2");
    let done2 = tokio::time::timeout(
        Duration::from_secs(5),
        harness.wait_submission(sub2.submission_id),
    )
    .await
    .expect("turn 2 timeout")
    .expect("turn 2 wait");
    assert_eq!(
        done2.status,
        SubmissionStatus::Done,
        "dynamically registered secondary provider turn must settle Done"
    );

    assert_eq!(
        primary.recorded_requests().len(),
        1,
        "primary provider must only handle turn 1"
    );
    assert_eq!(
        secondary.recorded_requests().len(),
        1,
        "secondary provider must handle turn 2 after hot registration"
    );

    let primary_payloads = primary.recorded_payloads();
    assert_wire_payload_mutated(
        primary_payloads.first().expect("primary wire payload"),
        "tck-wire-tag",
        "primary",
        "primary-v1",
        64_000,
    );
    let secondary_payloads = secondary.recorded_payloads();
    assert_wire_payload_mutated(
        secondary_payloads.first().expect("secondary wire payload"),
        "tck-wire-tag",
        "secondary",
        "secondary-v2",
        200_000,
    );
    assert_eq!(
        payload_hook.observed_models().len(),
        2,
        "ProviderPayloadHookExtension must observe both primary and secondary ModelInfo"
    );

    harness.close().await.expect("close harness");
}

fn bind_matrix_case(id: &str) {
    assert_ne!(id, "", "matrix case ID must be non-empty");
}

struct TypedAgentPatchTool;

impl pcode_extension::ToolHandler for TypedAgentPatchTool {
    fn descriptor(&self) -> pcode_extension::ToolDescriptor {
        pcode_extension::ToolDescriptor {
            name: "spawn_patched_child".to_owned(),
            description: "creates owned child conversation with typed AgentPatch".to_owned(),
            replay_policy: pcode_extension::ReplayPolicy::Safe,
            ..pcode_extension::ToolDescriptor::default()
        }
    }

    fn execute<'a>(
        &'a self,
        _arguments: &'a pcode_delta::JsonObject,
        ctx: &'a pcode_extension::ToolExecutionContext<'a>,
    ) -> pcode_extension::BoxFuture<
        'a,
        Result<pcode_extension::ToolExecutionOutput, pcode_extension::ExtensionError>,
    > {
        use pcode_extension::ToolWrapContext as _;
        Box::pin(async move {
            let mut batch = pcode_extension::ExtensionCommitBatch::new();
            let create_patch = AgentPatch {
                cwd: FieldPatch::Set("/child/init".to_owned()),
                thinking_level: FieldPatch::Set("high".to_owned()),
                model_tools: FieldPatch::Set(pcode_harness_public::SelectionFilter::Patch {
                    add: vec!["extra_tool".to_owned()],
                    remove: Vec::new(),
                }),
                ..AgentPatch::default()
            };
            let local_child = batch.create_owned_conversation(Some(create_patch), None);
            batch.append_custom_entry(
                local_child,
                pcode_durable_core::EntryDraft {
                    kind: "ext.note".to_owned(),
                    model: None,
                    data: Some(json!({ "created": true })),
                    head: None,
                    edits: Vec::new(),
                    by_task_id: None,
                },
            );
            let receipt = ctx.commit_batch(batch).await?;
            let child_cid = *receipt
                .created_conversations
                .first()
                .ok_or_else(|| pcode_extension::ExtensionError::execution("missing child cid"))?;
            ctx.configure_agent(
                child_cid,
                AgentPatch {
                    instructions: FieldPatch::Clear,
                    cwd: FieldPatch::Set("/child/updated".to_owned()),
                    ..AgentPatch::default()
                },
            )
            .await?;
            Ok(pcode_extension::ToolExecutionOutput::text(format!(
                "{}",
                child_cid.get()
            )))
        })
    }
}

struct TypedAgentPatchExt;

impl pcode_extension::ExtensionBundle for TypedAgentPatchExt {
    fn metadata(&self) -> pcode_extension::ExtensionMetadata {
        pcode_extension::ExtensionMetadata {
            name: "ext.typed-agent-patch".to_owned(),
            version: 1,
        }
    }

    fn tools(&self) -> Vec<Arc<dyn pcode_extension::ToolHandler>> {
        vec![Arc::new(TypedAgentPatchTool)]
    }
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "end-to-end typed AgentPatch contract verification across serialization, batch creation, and configure_agent"
)]
async fn typed_agent_patch_rejects_standalone_unchanged_and_merges_across_batch_and_configure() {
    bind_matrix_case("HARNESS-L2-AGENT-PATCH-TYPED-CONTRACT");
    assert!(
        serde_json::to_string(&FieldPatch::<String>::Unchanged).is_err(),
        "FieldPatch::Unchanged must fail standalone serialization"
    );

    let patch = AgentPatch {
        cwd: FieldPatch::Set("/ws".to_owned()),
        instructions: FieldPatch::Clear,
        ..AgentPatch::default()
    };
    let wire = serde_json::to_value(&patch).expect("serialize AgentPatch");
    assert_eq!(wire.get("cwd"), Some(&json!("/ws")));
    assert_eq!(wire.get("instructions"), Some(&JsonValue::Null));
    assert!(
        wire.get("model").is_none(),
        "AgentPatch must omit Unchanged fields"
    );
    let roundtrip: AgentPatch = serde_json::from_value(wire).expect("deserialize AgentPatch");
    assert_eq!(roundtrip, patch);

    let storage: Arc<dyn Storage> =
        Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    let clock: Arc<dyn Clock> = Arc::new(SimClock::new(9_000));
    let provider = Arc::new(FakeModelProvider::new());
    let harness = Harness::open(
        storage,
        clock,
        Arc::<FakeModelProvider>::clone(&provider),
        HarnessSettings::default(),
    )
    .expect("open harness");
    harness
        .register_extension(Arc::new(TypedAgentPatchExt))
        .expect("register typed agent patch ext");

    let parent_model = ModelRef::try_new("default", "parent-typed").expect("valid ref");
    let parent_cid = harness
        .create_conversation(
            ConversationOwnership::Ownerless,
            Some(AgentPatch {
                model: FieldPatch::Set(parent_model.clone()),
                instructions: FieldPatch::Set("inherited instructions".to_owned()),
                max_turns: FieldPatch::Set(std::num::NonZeroU32::new(9).expect("non-zero")),
                ..AgentPatch::default()
            }),
        )
        .await
        .expect("create parent");

    provider.push_response(Ok(tool_turn("c-patch", "spawn_patched_child", &json!({}))));
    provider.push_response(Ok(text_turn("child configured")));

    let sub = harness
        .submit(parent_cid, prompt_draft("spawn child"))
        .await
        .expect("submit");
    let done = tokio::time::timeout(
        Duration::from_secs(5),
        harness.wait_submission(sub.submission_id),
    )
    .await
    .expect("wait timeout")
    .expect("wait submission");
    assert_eq!(done.status, SubmissionStatus::Done);

    let entries = scan_all_entries(&harness, parent_cid).await;
    let (tool_res, _) = find_tool_result_message(&entries, "c-patch");
    let child_raw: u64 = tool_res
        .text_content()
        .parse()
        .expect("tool returns child conversation id");
    let child_cid = ConversationId::new(child_raw).expect("valid child cid");

    let doc = harness
        .session()
        .snapshot_doc(
            &DocumentAddress::try_new("sys.agent", DocumentScopeKey::Conversation(child_cid), None)
                .expect("valid sys.agent address"),
        )
        .await
        .expect("snapshot child sys.agent")
        .expect("child sys.agent exists");
    let child_agent: pcode_harness_public::AgentState =
        serde_json::from_value(JsonValue::Object((*doc).clone())).expect("decode child AgentState");
    assert_eq!(
        child_agent.model,
        Some(parent_model),
        "untouched model must be inherited from parent"
    );
    assert_eq!(
        child_agent.max_turns,
        std::num::NonZeroU32::new(9),
        "untouched max_turns must be inherited from parent"
    );
    assert_eq!(
        child_agent.instructions, None,
        "FieldPatch::Clear must clear inherited instructions"
    );
    assert_eq!(
        child_agent.cwd.as_deref(),
        Some("/child/updated"),
        "configure_agent must override batch cwd"
    );
    assert_eq!(
        child_agent.thinking_level.as_deref(),
        Some("high"),
        "batch create_owned_conversation patch thinking_level must persist"
    );
    assert_eq!(
        child_agent.model_tools,
        Some(pcode_harness_public::SelectionFilter::Patch {
            add: vec!["extra_tool".to_owned()],
            remove: Vec::new(),
        }),
        "batch model_tools SelectionFilter::Patch must persist"
    );

    harness.close().await.expect("close harness");
}
