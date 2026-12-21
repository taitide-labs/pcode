//! End-to-end Harness acceptance tests covering `harness:INV-01..07`, all three built-in tasks
//! (`pi.generation`, `pi.tool`, `pi.compaction`), and zero-replay CQRS views.

use crate::{FakeModelProvider, Harness};
use pcode_backend_core::{Clock, SimClock};
use pcode_backend_infra::SqliteStorage;
use pcode_delta::{JsonObject, JsonValue};
use pcode_extension::{
    BeforeToolDecision, ExtensionBundle, ExtensionHooks, ExtensionMetadata, HookContext,
    PromptInput, PromptSectionHandler, ReplayPolicy, ToolControl, ToolDescriptor,
    ToolExecutionContext, ToolExecutionOutput, ToolHandler,
};
use pcode_harness_domain::{DOC_AGENT, DOC_INBOX, DOC_LIVE, DOC_USAGE, ENTRY_SYSTEM, HarnessError};
use pcode_harness_features::{
    ModelProvider, ModelResponse, ModelStopReason, ModelToolCall, ModelUsage,
};
use pcode_harness_public::{
    AgentState, CompactionReason, ConversationWindow, HarnessSettings, OnAbortPolicy, SubmitDraft,
    WhenBusy, WhenIdle,
};
use pcode_session::{
    BoxFuture, CommitOptions, ConversationId, ConversationOwnership, EntryDraft, MemoryStorage,
    SignalSpec, SignalState, Storage, SubmissionStatus, TaskCreateOptions, TaskOwnership,
};
use serde_json::json;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

struct StaticSection;

impl PromptSectionHandler for StaticSection {
    fn key(&self) -> &str {
        "env"
    }

    fn render<'a>(&'a self, _input: &'a PromptInput) -> BoxFuture<'a, Option<String>> {
        Box::pin(async { Some("workspace=/pcode".to_owned()) })
    }
}

struct CounterTool {
    name: String,
    policy: ReplayPolicy,
    executions: Arc<AtomicUsize>,
}

impl ToolHandler for CounterTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: self.name.clone(),
            description: "counter tool".to_owned(),
            parameters_schema: json!({"type": "object"}),
            replay_policy: self.policy,
        }
    }

    fn execute<'a>(
        &'a self,
        args: &'a JsonObject,
        _ctx: &'a dyn ToolExecutionContext,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, String>> {
        let count = self
            .executions
            .fetch_add(1, Ordering::SeqCst)
            .saturating_add(1);
        let arg_val = args
            .get("v")
            .and_then(JsonValue::as_str)
            .unwrap_or("none")
            .to_owned();
        Box::pin(async move {
            Ok(ToolExecutionOutput::Result {
                content: format!("ran#{count}:{arg_val}"),
                details: None,
                is_error: false,
                control: ToolControl::default(),
            })
        })
    }
}

struct ApprovalGateHooks {
    signal_spec: SignalSpec,
    gate_checks: Arc<AtomicUsize>,
}

impl ExtensionHooks for ApprovalGateHooks {
    fn before_tool<'a>(
        &'a self,
        tool_name: &'a str,
        _args: &'a JsonObject,
        ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<BeforeToolDecision, String>> {
        let spec = self.signal_spec.clone();
        let checks = Arc::clone(&self.gate_checks);
        let needs_gate = tool_name == "guarded";
        Box::pin(async move {
            if !needs_gate {
                return Ok(BeforeToolDecision::Allow { arguments: None });
            }
            checks.fetch_add(1, Ordering::SeqCst);
            match ctx.read_signal(&spec, "approve-1").await {
                Ok(Some(SignalState::Value { value })) => {
                    if value.get("approved").and_then(JsonValue::as_bool) == Some(true) {
                        Ok(BeforeToolDecision::Allow { arguments: None })
                    } else {
                        Ok(BeforeToolDecision::Block {
                            reason: "denied by approver".to_owned(),
                        })
                    }
                }
                Ok(Some(SignalState::Expired)) => Ok(BeforeToolDecision::Block {
                    reason: "approval expired".to_owned(),
                }),
                Ok(None) => {
                    let sig_key = spec.key("approve-1").map_err(|e| e.to_string())?;
                    Ok(BeforeToolDecision::Sleep {
                        until: Some(ctx.now_ms().saturating_add(60_000)),
                        signals: vec![sig_key],
                    })
                }
                Err(err) => Err(err.to_string()),
            }
        })
    }
}

struct TestExtension {
    tools: Vec<Arc<dyn ToolHandler>>,
    hooks: Option<Arc<dyn ExtensionHooks>>,
}

impl ExtensionBundle for TestExtension {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: "ext.test".to_owned(),
            version: 1,
        }
    }

    fn tools(&self) -> Vec<Arc<dyn ToolHandler>> {
        self.tools.clone()
    }

    fn sections(&self) -> Vec<Arc<dyn PromptSectionHandler>> {
        vec![Arc::new(StaticSection)]
    }

    fn hooks(&self) -> Option<Arc<dyn ExtensionHooks>> {
        self.hooks.clone()
    }
}

fn approval_signal_spec() -> SignalSpec {
    SignalSpec::new(
        "ext.approval",
        1,
        Arc::new(|v| v.get("approved").and_then(JsonValue::as_bool).is_some()),
        None,
    )
    .unwrap_or_else(|_| unreachable!())
}

fn input_draft(content: &str, request_id: Option<&str>) -> SubmitDraft {
    SubmitDraft::Input {
        content: content.to_owned(),
        request_id: request_id.map(str::to_owned),
        when_busy: WhenBusy::Steer,
        when_idle: WhenIdle::Start,
        on_abort: OnAbortPolicy::Withdraw,
        entry_kind: None,
        entry_data: None,
        notify: None,
    }
}

fn stop_resp(
    content: &str,
    input_tokens: u64,
    output_tokens: u64,
) -> Result<ModelResponse, HarnessError> {
    Ok(ModelResponse {
        content: content.to_owned(),
        tool_calls: Vec::new(),
        stop_reason: ModelStopReason::Stop,
        usage: ModelUsage {
            input_tokens,
            output_tokens,
        },
    })
}

async fn assert_prompt_and_usage_after_two_turns(harness: &Harness, cid: ConversationId) {
    assert_eq!(harness.run_until_idle().await, Ok(()));
    assert!(
        harness
            .submit(cid, input_draft("again", None))
            .await
            .is_ok()
    );
    assert_eq!(harness.run_until_idle().await, Ok(()));

    let view = harness
        .conversation_view(cid, ConversationWindow::default())
        .await;
    assert!(view.is_ok());
    if let Ok(v) = view {
        let sys_count = v.entries.iter().filter(|e| e.kind == ENTRY_SYSTEM).count();
        assert_eq!(sys_count, 1);
        assert!(v.docs.contains_key(DOC_AGENT));
        assert!(v.docs.contains_key(DOC_LIVE));
        assert!(v.docs.contains_key(DOC_INBOX));
        assert!(v.docs.contains_key(DOC_USAGE));
    }

    let usage = harness.usage(cid).await;
    assert!(matches!(
        usage,
        Ok(ref u)
            if u.models
                .get("mock/m1")
                .is_some_and(|c| c.input_tokens == 32 && c.output_tokens == 18 && c.calls == 2)
    ));
}

#[tokio::test]
async fn submission_idempotency_display_only_write_and_stable_prompt_cache() {
    let storage: Arc<dyn Storage> = Arc::new(MemoryStorage::new());
    let clock: Arc<dyn Clock> = Arc::new(SimClock::new(10_000));
    let provider = Arc::new(FakeModelProvider::new());
    provider.push_response(stop_resp("hello back", 12, 8));
    provider.push_response(stop_resp("second reply", 20, 10));

    let opened = Harness::open(
        storage,
        clock,
        Arc::clone(&provider) as Arc<dyn ModelProvider>,
        HarnessSettings::default(),
    );
    assert!(opened.is_ok());
    let Ok(harness) = opened else { return };
    harness.register_extension(Arc::new(TestExtension {
        tools: Vec::new(),
        hooks: None,
    }));

    let cid_res = harness
        .create_conversation(
            ConversationOwnership::Ownerless,
            Some(AgentState {
                model: Some("mock/m1".to_owned()),
                instructions: Some("be concise".to_owned()),
                ..AgentState::default()
            }),
        )
        .await;
    assert!(cid_res.is_ok());
    let Ok(cid) = cid_res else { return };

    let s1 = harness.submit(cid, input_draft("hi", Some("req-1"))).await;
    assert!(s1.is_ok());
    let Ok(first) = s1 else { return };
    assert!(!first.deduplicated);

    let s1_dup = harness.submit(cid, input_draft("hi", Some("req-1"))).await;
    assert!(matches!(
        s1_dup,
        Ok(ref o) if o.deduplicated && o.submission_id == first.submission_id
    ));

    let conflict = harness
        .submit(
            cid,
            SubmitDraft::Continue {
                request_id: Some("req-1".to_owned()),
                notify: None,
            },
        )
        .await;
    assert!(matches!(
        conflict,
        Err(HarnessError::RequestIdConflict { .. })
    ));

    let display_write = harness
        .submit(
            cid,
            SubmitDraft::Write {
                draft: EntryDraft {
                    kind: "app.badge".to_owned(),
                    model: None,
                    data: Some(json!({"ok": true})),
                    head: None,
                    edits: Vec::new(),
                    by_task_id: None,
                },
                request_id: None,
                notify: None,
            },
        )
        .await;
    assert!(matches!(
        display_write,
        Ok(ref o) if o.status == SubmissionStatus::Done && o.entry_id.is_some()
    ));

    assert_prompt_and_usage_after_two_turns(&harness, cid).await;
}

async fn assert_unsafe_tool_crash_reports_interrupted(
    harness: &Harness,
    cid: ConversationId,
    unsafe_runs: &AtomicUsize,
) {
    let crashed_tool_id = harness
        .session()
        .commit(CommitOptions::default(), async move |tx| {
            tx.write(|w| {
                let asst = w.append_entry(
                    cid,
                    EntryDraft {
                        kind: "pi.assistant".to_owned(),
                        model: Some(vec![json!({
                            "role": "assistant",
                            "stopReason": "toolUse",
                            "toolCalls": [{"id": "c-crash", "name": "danger", "arguments": {"v": "x"}}]
                        })]),
                        data: None,
                        head: None,
                        edits: Vec::new(),
                        by_task_id: None,
                    },
                )?;
                w.create_task(
                    "pi.tool",
                    5,
                    json!({"assistant": asst.get(), "callId": "c-crash"}),
                    json!({"phase": "execute", "tool": "danger", "arguments": {"v": "x"}, "replay": "unsafe"}),
                    &TaskCreateOptions {
                        ownership: TaskOwnership::Conversation,
                        conversation_id: cid,
                        background: false,
                        abandon_on_restart: false,
                    },
                )
            })
        })
        .await;
    assert!(crashed_tool_id.is_ok());
    if let Ok(tid) = crashed_tool_id {
        let out = harness.wait_for_task(tid).await;
        assert!(matches!(out, Ok(pcode_session::TaskOutcome::Failed { .. })));
        assert_eq!(unsafe_runs.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn tool_gate_reenters_on_signal_wake_and_unsafe_crash_reports_interrupted() {
    let db_res = SqliteStorage::open_in_memory();
    assert!(db_res.is_ok());
    let Ok(db) = db_res else { return };
    let storage: Arc<dyn Storage> = Arc::new(db);
    let clock: Arc<dyn Clock> = Arc::new(SimClock::new(20_000));
    let provider = Arc::new(FakeModelProvider::new());
    let gate_checks = Arc::new(AtomicUsize::new(0));
    let guarded_runs = Arc::new(AtomicUsize::new(0));
    let unsafe_runs = Arc::new(AtomicUsize::new(0));
    let sig_spec = approval_signal_spec();

    provider.push_response(Ok(ModelResponse {
        content: String::new(),
        tool_calls: vec![ModelToolCall {
            id: "c-gate".to_owned(),
            name: "guarded".to_owned(),
            arguments: json!({"v": "ok"}).as_object().cloned().unwrap_or_default(),
        }],
        stop_reason: ModelStopReason::ToolUse,
        usage: ModelUsage {
            input_tokens: 10,
            output_tokens: 5,
        },
    }));
    provider.push_response(stop_resp("all approved", 15, 6));

    let opened = Harness::open(
        storage,
        clock,
        Arc::clone(&provider) as Arc<dyn ModelProvider>,
        HarnessSettings::default(),
    );
    assert!(opened.is_ok());
    let Ok(harness) = opened else { return };
    harness.register_extension(Arc::new(TestExtension {
        tools: vec![
            Arc::new(CounterTool {
                name: "guarded".to_owned(),
                policy: ReplayPolicy::Safe,
                executions: Arc::clone(&guarded_runs),
            }),
            Arc::new(CounterTool {
                name: "danger".to_owned(),
                policy: ReplayPolicy::Unsafe,
                executions: Arc::clone(&unsafe_runs),
            }),
        ],
        hooks: Some(Arc::new(ApprovalGateHooks {
            signal_spec: sig_spec.clone(),
            gate_checks: Arc::clone(&gate_checks),
        })),
    }));

    let cid_res = harness
        .create_conversation(ConversationOwnership::Ownerless, None)
        .await;
    assert!(cid_res.is_ok());
    let Ok(cid) = cid_res else { return };
    assert!(
        harness
            .submit(cid, input_draft("run guarded", None))
            .await
            .is_ok()
    );
    assert_eq!(harness.run_until_idle().await, Ok(()));
    assert_eq!(gate_checks.load(Ordering::SeqCst), 1);
    assert_eq!(guarded_runs.load(Ordering::SeqCst), 0);
    assert_eq!(harness.wake().await.map(|w| w.active), Ok(false));

    let graph = harness.task_graph().await;
    assert!(graph.is_ok());
    let tool_task_id = graph
        .ok()
        .and_then(|g| g.tasks.values().find(|n| n.kind == "pi.tool").map(|n| n.id));
    assert!(tool_task_id.is_some());
    if let Some(tid) = tool_task_id {
        assert_eq!(
            harness
                .deliver_signal(tid, &sig_spec, "approve-1", json!({"approved": true}))
                .await,
            Ok(pcode_session::SignalDeliveryResult::Delivered)
        );
        assert_eq!(harness.run_until_idle().await, Ok(()));
        assert_eq!(gate_checks.load(Ordering::SeqCst), 2);
        assert_eq!(guarded_runs.load(Ordering::SeqCst), 1);
    }

    assert_unsafe_tool_crash_reports_interrupted(&harness, cid, &unsafe_runs).await;
}

async fn seed_compaction_entries(harness: &Harness, cid: ConversationId) {
    let seeded = harness
        .session()
        .commit(CommitOptions::default(), async move |tx| {
            tx.write(|w| {
                let _e1 = w.append_entry(
                    cid,
                    EntryDraft {
                        kind: "pi.user".to_owned(),
                        model: Some(vec![json!({"role": "user", "content": "a very long initial user prompt to exceed keepRecentTokens easily"})]),
                        data: None,
                        head: None,
                        edits: Vec::new(),
                        by_task_id: None,
                    },
                )?;
                let _e2 = w.append_entry(
                    cid,
                    EntryDraft {
                        kind: "pi.assistant".to_owned(),
                        model: Some(vec![json!({"role": "assistant", "stopReason": "stop", "content": "a long assistant answer with plenty of characters for token estimation"})]),
                        data: None,
                        head: None,
                        edits: Vec::new(),
                        by_task_id: None,
                    },
                )?;
                let _e3 = w.append_entry(
                    cid,
                    EntryDraft {
                        kind: "pi.user".to_owned(),
                        model: Some(vec![json!({"role": "user", "content": "recent short question"})]),
                        data: None,
                        head: None,
                        edits: Vec::new(),
                        by_task_id: None,
                    },
                )?;
                Ok(())
            })
        })
        .await;
    assert_eq!(seeded, Ok(()));
}

#[tokio::test]
async fn compaction_is_non_destructive_and_reset_creates_clean_context() {
    let storage: Arc<dyn Storage> = Arc::new(MemoryStorage::new());
    let clock: Arc<dyn Clock> = Arc::new(SimClock::new(30_000));
    let provider = Arc::new(FakeModelProvider::new());
    provider.push_response(stop_resp("Summary of earlier turns", 40, 15));

    let settings = HarnessSettings {
        compaction_keep_recent_tokens: 20,
        ..HarnessSettings::default()
    };
    let opened = Harness::open(
        storage,
        clock,
        Arc::clone(&provider) as Arc<dyn ModelProvider>,
        settings,
    );
    assert!(opened.is_ok());
    let Ok(harness) = opened else { return };

    let cid_res = harness
        .create_conversation(ConversationOwnership::Ownerless, None)
        .await;
    assert!(cid_res.is_ok());
    let Ok(cid) = cid_res else { return };
    seed_compaction_entries(&harness, cid).await;

    let comp_task = harness.compact(cid, CompactionReason::Manual, None).await;
    assert!(comp_task.is_ok());
    if let Ok(tid) = comp_task {
        assert!(matches!(
            harness.wait_for_task(tid).await,
            Ok(pcode_session::TaskOutcome::Completed { .. })
        ));
    }

    let ctx = harness.context(cid, None).await;
    assert!(ctx.is_ok());
    if let Ok(c) = ctx {
        assert!(c.head.is_some());
        assert!(c.messages.iter().any(|m| {
            m.get("content")
                .and_then(JsonValue::as_str)
                .is_some_and(|s| s.contains("Summary of earlier turns"))
        }));
    }

    let view = harness
        .conversation_view(
            cid,
            ConversationWindow {
                from: None,
                min: 2,
                max: 3,
            },
        )
        .await;
    assert!(matches!(view, Ok(ref v) if v.entries.len() == 2 && v.before.is_some()));

    assert!(
        harness
            .reset(cid, Some("fresh start".to_owned()))
            .await
            .is_ok()
    );
    let ctx_after_reset = harness.context(cid, None).await;
    assert!(matches!(
        ctx_after_reset,
        Ok(ref c)
            if c.messages.len() == 1
                && c.messages
                    .first()
                    .and_then(|m| m.get("content"))
                    .and_then(JsonValue::as_str)
                    == Some("fresh start")
    ));
}
