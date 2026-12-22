use pcode_backend_core::{Clock, SimClock};
use pcode_delta::JsonValue;
use pcode_durable_core::{
    ConversationOwnership, SignalSpec, Storage, SubmissionStatus, TaskStatus,
};
use pcode_extension_contract_e2e::{
    ApprovalGateExtension, CodingToolsExtension, CompositeMcpExtension, SubagentExtension,
};
use pcode_harness_adapters::{FakeModelProvider, Harness, SqliteStorage};
use pcode_harness_features::{ModelResponse, ModelUsage};
use pcode_harness_public::{HarnessSettings, OnAbortPolicy, SubmitDraft, WhenBusy, WhenIdle};
use serde_json::json;
use std::collections::BTreeMap;
use std::sync::Arc;

fn prompt_draft(text: &str) -> SubmitDraft {
    SubmitDraft::Input {
        content: text.to_owned(),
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
        content: text.to_owned(),
        stop_reason: pcode_harness_domain::AssistantStopReason::Stop,
        tool_calls: Vec::new(),
        usage: ModelUsage {
            input_tokens: 10,
            output_tokens: 5,
        },
        deferred_handle: None,
    }
}

fn tool_turn(call_id: &str, name: &str, args: &JsonValue) -> ModelResponse {
    ModelResponse {
        content: String::new(),
        stop_reason: pcode_harness_domain::AssistantStopReason::ToolUse,
        tool_calls: vec![pcode_harness_domain::ModelToolCall {
            id: call_id.to_owned(),
            name: name.to_owned(),
            arguments: args.as_object().cloned().unwrap_or_default(),
        }],
        usage: ModelUsage {
            input_tokens: 10,
            output_tokens: 5,
        },
        deferred_handle: None,
    }
}

#[tokio::test]
async fn coding_tools_and_approval_gate_work_end_to_end() {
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
    .expect("open");

    let mut initial = BTreeMap::new();
    initial.insert("README.md".to_owned(), "hello pcode".to_owned());
    let coding = Arc::new(CodingToolsExtension::new(initial));
    harness
        .register_extension(Arc::<CodingToolsExtension>::clone(&coding))
        .expect("register coding extension");
    harness
        .register_extension(Arc::new(ApprovalGateExtension::new("write_file")))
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
    provider.push_response(Ok(text_turn("file updated")));

    let sub = harness
        .submit(cid, prompt_draft("update README"))
        .await
        .expect("submit");
    harness
        .run_until_idle()
        .await
        .expect("park at approval gate");

    assert_eq!(
        coding.read_workspace("README.md").as_deref(),
        Some("hello pcode")
    );
    let tasks = harness.session().scan_all_tasks().await.expect("tasks");
    let write_task = tasks
        .iter()
        .find(|t| {
            t.kind == "sys.tool"
                && t.status == TaskStatus::Sleeping
                && t.input.get("callId").and_then(JsonValue::as_str) == Some("c-write")
        })
        .expect("write_file parked at approval gate");

    let approve_spec =
        SignalSpec::new("approve", 1, Arc::new(|_| true), None).expect("approve spec");
    let _ = harness
        .deliver_signal(
            write_task.id,
            &approve_spec,
            "main",
            json!({ "by": "operator" }),
        )
        .await
        .expect("deliver approve");
    let done = harness
        .wait_submission(sub.submission_id)
        .await
        .expect("wait submission");
    assert_eq!(done.status, SubmissionStatus::Done);
    assert_eq!(
        coding.read_workspace("README.md").as_deref(),
        Some("updated")
    );
}

#[tokio::test]
async fn zero_process_subagent_inherits_agent_and_completes_durably() {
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
    .expect("open");
    harness
        .register_extension(Arc::new(SubagentExtension))
        .expect("register subagent extension");

    let cid = harness
        .create_conversation(
            ConversationOwnership::Ownerless,
            Some(pcode_harness_public::AgentState {
                model: Some("inherited-model".to_owned()),
                ..pcode_harness_public::AgentState::default()
            }),
        )
        .await
        .expect("create");

    provider.push_response(Ok(tool_turn(
        "c-sub",
        "subagent",
        &json!({ "prompt": "research kernel" }),
    )));
    provider.push_response(Ok(text_turn("child research result")));
    provider.push_response(Ok(text_turn("parent synthesized answer")));

    let sub = harness
        .submit(cid, prompt_draft("delegate"))
        .await
        .expect("submit");
    let done = harness
        .wait_submission(sub.submission_id)
        .await
        .expect("wait");
    assert_eq!(done.status, SubmissionStatus::Done);

    let reqs = provider.recorded_requests();
    assert_eq!(reqs.len(), 3);
    assert_eq!(
        reqs.get(1).expect("child request").model,
        "inherited-model",
        "task-owned child conversation must inherit parent pcode.agent.model"
    );
}

#[tokio::test]
async fn composite_mcp_hidden_nested_tools_wrap_tool_and_deferred_tool_search_work() {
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
    .expect("open");
    let mcp = Arc::new(CompositeMcpExtension::new());
    harness
        .register_extension(Arc::<CompositeMcpExtension>::clone(&mcp))
        .expect("register mcp extension");

    let cid = harness.root().await.expect("root");

    provider.push_response(Ok(tool_turn("c-batch", "batch_issues", &json!({}))));
    provider.push_response(Ok(tool_turn("c-search", "tool_search", &json!({}))));
    provider.push_response(Ok(tool_turn("c-deploy", "deploy_prod", &json!({}))));
    provider.push_response(Ok(text_turn("shipped")));

    let sub = harness
        .submit(cid, prompt_draft("orchestrate and deploy"))
        .await
        .expect("submit");
    let done = harness
        .wait_submission(sub.submission_id)
        .await
        .expect("wait");
    assert_eq!(done.status, SubmissionStatus::Done);

    let reqs = provider.recorded_requests();
    assert_eq!(reqs.len(), 4);
    let turn1_names: Vec<&str> = reqs
        .first()
        .expect("turn 1 request")
        .tools
        .iter()
        .map(|t| t.name.as_str())
        .collect();
    assert!(!turn1_names.contains(&"mcp__fetch_issue"));
    assert!(!turn1_names.contains(&"deploy_prod"));
    assert!(turn1_names.contains(&"batch_issues"));
    assert!(turn1_names.contains(&"tool_search"));

    let turn3_names: Vec<&str> = reqs
        .get(2)
        .expect("turn 3 request")
        .tools
        .iter()
        .map(|t| t.name.as_str())
        .collect();
    assert!(turn3_names.contains(&"deploy_prod"));

    assert!(
        mcp.wrapped_invocations() >= 5,
        "wrap_tool must wrap both top-level and nested tools"
    );

    let entries = harness
        .session()
        .scan_entries(
            &pcode_durable_core::EntryQuery {
                conversation_id: cid,
                min_entry_id: None,
                max_entry_id: None,
                order: pcode_durable_core::ScanOrder::Ascending,
            },
            200,
            None,
        )
        .await
        .expect("entries")
        .items;
    let batch_entry = entries
        .iter()
        .find(|e| {
            e.kind == "sys.tool-result"
                && e.model
                    .as_ref()
                    .and_then(|m| m.first())
                    .and_then(|v| v.get("toolCallId"))
                    .and_then(JsonValue::as_str)
                    == Some("c-batch")
        })
        .expect("batch_issues tool result");
    let batch_text = batch_entry
        .model
        .as_ref()
        .and_then(|m| m.first())
        .and_then(|v| v.get("content"))
        .and_then(JsonValue::as_str)
        .unwrap_or("");
    assert!(batch_text.contains("issue-#101:Fix durability"));
    assert!(batch_text.contains("issueId"));
    assert!(batch_text.contains("Completed"));
}
