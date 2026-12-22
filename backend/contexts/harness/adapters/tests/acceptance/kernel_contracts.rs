#![expect(
    clippy::expect_used,
    reason = "black-box acceptance test helpers fail loudly on unexpected setup errors"
)]

use crate::support::{
    FaultInjectingStorage, assert_harness_invariants, input_draft, open_sqlite_env,
    read_live_state, text_response, tool_response,
};
use pcode_backend_core::{Clock, SimClock};
use pcode_delta::{JsonObject, JsonValue};
use pcode_durable_engine::{
    CommitOptions, ConversationId, ConversationOwnership, DocumentAddress, DocumentScopeKey,
    EntryQuery, EntryRecord, ScanOrder, Storage, SubmissionStatus, TaskEnvelopeData,
    TaskEnvelopeState, TaskOutcome, TaskRecord, TaskStatus,
};
use pcode_extension::{
    BoxFuture, ExtensionBundle, ExtensionError, ExtensionHooks, ExtensionMetadata, HookContext,
    ReplayPolicy, RunEndSummary, SignalKey, ToolControl, ToolDescriptor, ToolExecutionContext,
    ToolExecutionOutput, ToolHandler, ToolPark,
};
use pcode_harness_adapters::{
    AbortSubmissionResult, FakeModelProvider, Harness, HarnessHostOptions, SqliteStorage,
};
use pcode_harness_domain::{DOC_PROVIDER, ENTRY_TOOL_RESULT, ModelToolCall, ProviderState};
use pcode_harness_features::{DeferredPollOutcome, ModelProviderError, ModelResponse, ModelUsage};
use pcode_harness_public::{
    AgentState, CompactionReason, CompactionSettings, HarnessSettings, OnAbortPolicy, SubmitDraft,
    WhenBusy,
};
use serde_json::json;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

fn single_tool_turn(call_id: &str, name: &str, args: &JsonValue) -> ModelResponse {
    tool_response(vec![ModelToolCall {
        id: call_id.to_owned(),
        name: name.to_owned(),
        arguments: args.as_object().cloned().unwrap_or_default(),
    }])
}

async fn all_tasks(harness: &Harness) -> Vec<TaskRecord> {
    harness
        .session()
        .scan_all_tasks()
        .await
        .expect("scan tasks")
}

async fn all_entries(harness: &Harness, cid: ConversationId) -> Vec<EntryRecord> {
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

async fn read_provider_state(harness: &Harness, cid: ConversationId) -> ProviderState {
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

struct ConfigurableTool {
    desc: ToolDescriptor,
    calls: Arc<AtomicUsize>,
    cancelled: Arc<AtomicBool>,
    mode: ToolMode,
}

enum ToolMode {
    Echo,
    CrashHostOnFirstRun { faulty: Arc<FaultInjectingStorage> },
    ThrowError(&'static str),
    HugeOutput { lines: usize },
    ParkUntilSignal,
}

impl ToolHandler for ConfigurableTool {
    fn descriptor(&self) -> ToolDescriptor {
        self.desc.clone()
    }

    fn execute<'a>(
        &'a self,
        arguments: &'a JsonObject,
        ctx: &'a dyn ToolExecutionContext,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let args = arguments.clone();
        Box::pin(async move {
            match self.mode {
                ToolMode::Echo => Ok(ToolExecutionOutput::Result {
                    content: format!("echo:{args:?}"),
                    details: None,
                    is_error: false,
                    control: ToolControl::default(),
                }),
                ToolMode::CrashHostOnFirstRun { ref faulty } => {
                    faulty.crash_after(0);
                    Ok(ToolExecutionOutput::Result {
                        content: "side-effect-performed".to_owned(),
                        details: None,
                        is_error: false,
                        control: ToolControl::default(),
                    })
                }
                ToolMode::ThrowError(msg) => Err(ExtensionError::execution(msg)),
                ToolMode::HugeOutput { lines } => {
                    let body = (0..lines)
                        .map(|i| format!("line-{i:04}-payload"))
                        .collect::<Vec<_>>()
                        .join("\n");
                    Ok(ToolExecutionOutput::Result {
                        content: body,
                        details: None,
                        is_error: false,
                        control: ToolControl::default(),
                    })
                }
                ToolMode::ParkUntilSignal => {
                    if ctx.wake().is_none() {
                        let key = SignalKey::new("resume", "main")?;
                        return Ok(ToolExecutionOutput::Park(ToolPark::Sleep {
                            checkpoint: json!({ "waiting": true }),
                            until: None,
                            signals: vec![key],
                        }));
                    }
                    Ok(ToolExecutionOutput::Result {
                        content: "resumed".to_owned(),
                        details: None,
                        is_error: false,
                        control: ToolControl::default(),
                    })
                }
            }
        })
    }

    fn cancel<'a>(
        &'a self,
        _arguments: &'a JsonObject,
        _ctx: &'a dyn ToolExecutionContext,
    ) -> BoxFuture<'a, Result<(), ExtensionError>> {
        self.cancelled.store(true, Ordering::SeqCst);
        Box::pin(async { Ok(()) })
    }
}

struct SingleToolBundle {
    name: &'static str,
    tool: Arc<dyn ToolHandler>,
    hooks: Option<Arc<dyn ExtensionHooks>>,
}

impl ExtensionBundle for SingleToolBundle {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: self.name.to_owned(),
            version: 1,
        }
    }

    fn tools(&self) -> Vec<Arc<dyn ToolHandler>> {
        vec![Arc::clone(&self.tool)]
    }

    fn hooks(&self) -> Option<Arc<dyn ExtensionHooks>> {
        self.hooks.clone()
    }
}

struct FullHooksRecorder {
    events: Arc<Mutex<Vec<String>>>,
}

impl ExtensionHooks for FullHooksRecorder {
    fn before_request<'a>(
        &'a self,
        mut messages: Vec<JsonValue>,
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<Vec<JsonValue>, ExtensionError>> {
        if let Ok(mut g) = self.events.lock() {
            g.push("before_request".to_owned());
        }
        messages.push(json!({ "role": "user", "content": "[hook-injected]" }));
        Box::pin(async move { Ok(messages) })
    }

    fn before_provider_request<'a>(
        &'a self,
        payload: JsonValue,
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<JsonValue, ExtensionError>> {
        if let Ok(mut g) = self.events.lock() {
            g.push("before_provider_request".to_owned());
        }
        Box::pin(async move { Ok(payload) })
    }

    fn after_response<'a>(
        &'a self,
        stop_reason: &'a str,
        _content: &'a str,
        tool_call_count: usize,
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<(), ExtensionError>> {
        if let Ok(mut g) = self.events.lock() {
            g.push(format!("after_response:{stop_reason}:{tool_call_count}"));
        }
        Box::pin(async { Ok(()) })
    }

    fn on_run_end(&self, summary: &RunEndSummary) {
        if let Ok(mut g) = self.events.lock() {
            g.push(format!("on_run_end:{:?}", summary.end));
        }
    }
}

fn safe_echo_bundle() -> Arc<SingleToolBundle> {
    Arc::new(SingleToolBundle {
        name: "safe-ext",
        tool: Arc::new(ConfigurableTool {
            desc: ToolDescriptor {
                name: "echo_safe".to_owned(),
                description: "safe echo".to_owned(),
                replay_policy: ReplayPolicy::Safe,
                ..ToolDescriptor::default()
            },
            calls: Arc::new(AtomicUsize::new(0)),
            cancelled: Arc::new(AtomicBool::new(false)),
            mode: ToolMode::Echo,
        }),
        hooks: None,
    })
}

#[tokio::test]
async fn unsafe_tool_is_never_replayed_after_execute_checkpoint_restart() {
    let mem = Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    let faulty = Arc::new(FaultInjectingStorage::new(Arc::<SqliteStorage>::clone(
        &mem,
    )));
    let clock: Arc<dyn Clock> = Arc::new(SimClock::new(10_000));
    let calls = Arc::new(AtomicUsize::new(0));
    let bundle = Arc::new(SingleToolBundle {
        name: "unsafe-ext",
        tool: Arc::new(ConfigurableTool {
            desc: ToolDescriptor {
                name: "side_effect".to_owned(),
                description: "unsafe mutating tool".to_owned(),
                replay_policy: ReplayPolicy::Unsafe,
                ..ToolDescriptor::default()
            },
            calls: Arc::clone(&calls),
            cancelled: Arc::new(AtomicBool::new(false)),
            mode: ToolMode::CrashHostOnFirstRun {
                faulty: Arc::clone(&faulty),
            },
        }),
        hooks: None,
    });

    let provider1 = Arc::new(FakeModelProvider::new());
    provider1.push_response(Ok(single_tool_turn("c-unsafe", "side_effect", &json!({}))));
    let h1 = Harness::open(
        Arc::<FaultInjectingStorage>::clone(&faulty),
        Arc::clone(&clock),
        provider1,
        HarnessSettings::default(),
    )
    .expect("open h1");
    h1.register_extension(Arc::<SingleToolBundle>::clone(&bundle))
        .expect("register extension");

    let cid = h1
        .create_conversation(ConversationOwnership::Ownerless, None)
        .await
        .expect("create conv");
    let _ = h1
        .submit(
            cid,
            input_draft(
                "run unsafe",
                None,
                WhenBusy::FollowUp,
                OnAbortPolicy::Withdraw,
            ),
        )
        .await
        .expect("submit");
    let crashed = h1.run_until_idle().await;
    assert!(crashed.is_err());
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    let provider2 = Arc::new(FakeModelProvider::new());
    provider2.push_response(Ok(text_response("handled interruption")));
    let h2 = Harness::open(mem, clock, provider2, HarnessSettings::default()).expect("reopen h2");
    h2.register_extension(bundle).expect("register extension");
    h2.reconcile_on_open().await.expect("reconcile");
    h2.run_until_idle().await.expect("finish after restart");

    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "Unsafe tool must NOT be replayed after host crash during Execute phase"
    );
    let entries = all_entries(&h2, cid).await;
    let tool_entry = entries
        .iter()
        .find(|e| e.kind == ENTRY_TOOL_RESULT)
        .expect("sys.tool-result entry persisted");
    assert_eq!(ENTRY_TOOL_RESULT, "sys.tool-result");
    let content = tool_entry
        .model
        .as_ref()
        .and_then(|m| m.first())
        .and_then(|v| v.get("content"))
        .and_then(JsonValue::as_str)
        .unwrap_or("");
    assert!(content.contains("tool_interrupted"));
    assert_harness_invariants(&h2, cid).await;
}

fn register_validation_truncation_error_tools(harness: &Harness) -> Arc<AtomicUsize> {
    let schema_calls = Arc::new(AtomicUsize::new(0));
    harness
        .register_extension(Arc::new(SingleToolBundle {
            name: "schema-ext",
            tool: Arc::new(ConfigurableTool {
                desc: ToolDescriptor {
                    name: "strict_tool".to_owned(),
                    description: "requires path string".to_owned(),
                    parameters_schema: json!({
                        "type": "object",
                        "required": ["path"],
                        "properties": { "path": { "type": "string" } }
                    }),
                    ..ToolDescriptor::default()
                },
                calls: Arc::clone(&schema_calls),
                cancelled: Arc::new(AtomicBool::new(false)),
                mode: ToolMode::Echo,
            }),
            hooks: None,
        }))
        .expect("register extension");
    harness
        .register_extension(Arc::new(SingleToolBundle {
            name: "huge-ext",
            tool: Arc::new(ConfigurableTool {
                desc: ToolDescriptor {
                    name: "huge_tool".to_owned(),
                    description: "returns >2000 lines".to_owned(),
                    ..ToolDescriptor::default()
                },
                calls: Arc::new(AtomicUsize::new(0)),
                cancelled: Arc::new(AtomicBool::new(false)),
                mode: ToolMode::HugeOutput { lines: 2_500 },
            }),
            hooks: None,
        }))
        .expect("register extension");
    harness
        .register_extension(Arc::new(SingleToolBundle {
            name: "err-ext",
            tool: Arc::new(ConfigurableTool {
                desc: ToolDescriptor {
                    name: "boom_tool".to_owned(),
                    description: "throws error".to_owned(),
                    ..ToolDescriptor::default()
                },
                calls: Arc::new(AtomicUsize::new(0)),
                cancelled: Arc::new(AtomicBool::new(false)),
                mode: ToolMode::ThrowError("fatal disk failure"),
            }),
            hooks: None,
        }))
        .expect("register extension");
    schema_calls
}

#[tokio::test]
async fn schema_validation_truncation_and_thrown_error_outcome_work() {
    let env = open_sqlite_env(HarnessSettings::default());
    let cid = env
        .harness
        .create_conversation(ConversationOwnership::Ownerless, None)
        .await
        .expect("create conv");
    let schema_calls = register_validation_truncation_error_tools(&env.harness);

    env.provider
        .push_response(Ok(single_tool_turn("c1", "strict_tool", &json!({}))));
    env.provider
        .push_response(Ok(single_tool_turn("c2", "huge_tool", &json!({}))));
    env.provider
        .push_response(Ok(single_tool_turn("c3", "boom_tool", &json!({}))));
    env.provider.push_response(Ok(text_response("all done")));

    let _ = env
        .harness
        .submit(
            cid,
            input_draft(
                "exercise",
                None,
                WhenBusy::FollowUp,
                OnAbortPolicy::Withdraw,
            ),
        )
        .await
        .expect("submit");
    env.harness.run_until_idle().await.expect("run");

    assert_eq!(schema_calls.load(Ordering::SeqCst), 0);
    let entries = all_entries(&env.harness, cid).await;
    let tool_entries: Vec<_> = entries
        .iter()
        .filter(|e| e.kind == ENTRY_TOOL_RESULT)
        .collect();
    assert_eq!(tool_entries.len(), 3);
    let huge_diag = tool_entries
        .get(1)
        .expect("second tool entry")
        .data
        .as_ref()
        .and_then(|d| d.get("diagnostics"))
        .and_then(JsonValue::as_array)
        .expect("truncation diagnostics present");
    assert!(
        huge_diag
            .iter()
            .any(|d| d.get("code").and_then(JsonValue::as_str) == Some("output_truncated"))
    );

    let tasks = all_tasks(&env.harness).await;
    let boom_task = tasks
        .iter()
        .find(|t| {
            t.kind == "sys.tool" && t.input.get("callId").and_then(JsonValue::as_str) == Some("c3")
        })
        .expect("boom task exists");
    let boom_env = TaskEnvelopeData::from_record(boom_task).expect("decode boom env");
    assert!(matches!(
        boom_env.state,
        TaskEnvelopeState::Terminal {
            outcome: TaskOutcome::Failed { .. }
        }
    ));
    assert_harness_invariants(&env.harness, cid).await;
}

#[tokio::test]
async fn parked_tool_abort_fires_cancel_hook() {
    let env = open_sqlite_env(HarnessSettings::default());
    let cid = env
        .harness
        .create_conversation(ConversationOwnership::Ownerless, None)
        .await
        .expect("create conv");
    let park_calls = Arc::new(AtomicUsize::new(0));
    let park_cancelled = Arc::new(AtomicBool::new(false));
    env.harness
        .register_extension(Arc::new(SingleToolBundle {
            name: "park-ext",
            tool: Arc::new(ConfigurableTool {
                desc: ToolDescriptor {
                    name: "park_tool".to_owned(),
                    description: "parks for signal".to_owned(),
                    ..ToolDescriptor::default()
                },
                calls: Arc::clone(&park_calls),
                cancelled: Arc::clone(&park_cancelled),
                mode: ToolMode::ParkUntilSignal,
            }),
            hooks: None,
        }))
        .expect("register extension");

    env.provider
        .push_response(Ok(single_tool_turn("c4", "park_tool", &json!({}))));
    let _ = env
        .harness
        .submit(
            cid,
            input_draft(
                "park then abort",
                None,
                WhenBusy::FollowUp,
                OnAbortPolicy::Withdraw,
            ),
        )
        .await
        .expect("submit park");
    env.harness.run_until_idle().await.expect("run until park");
    assert_eq!(park_calls.load(Ordering::SeqCst), 1);

    let _aborted = env
        .harness
        .abort_conversation(cid, false)
        .await
        .expect("abort");
    env.harness.run_until_idle().await.expect("drain abort");
    assert!(park_cancelled.load(Ordering::SeqCst));
    assert_harness_invariants(&env.harness, cid).await;
}

#[tokio::test]
async fn generation_hooks_provider_session_id_and_deferred_poll_work() {
    let wake_count = Arc::new(AtomicUsize::new(0));
    let wake_ref = Arc::clone(&wake_count);
    let storage: Arc<dyn Storage> =
        Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    let clock = Arc::new(SimClock::new(50_000));
    let provider = Arc::new(FakeModelProvider::new());
    let harness = Harness::open_with_options(
        storage,
        Arc::<SimClock>::clone(&clock),
        Arc::<FakeModelProvider>::clone(&provider),
        HarnessSettings::default(),
        HarnessHostOptions {
            on_wake: Some(Arc::new(move |_w| {
                wake_ref.fetch_add(1, Ordering::SeqCst);
            })),
            on_report: None,
        },
    )
    .expect("open with options");

    let hook_events = Arc::new(Mutex::new(Vec::new()));
    harness
        .register_extension(Arc::new(SingleToolBundle {
            name: "hooks-ext",
            tool: Arc::new(ConfigurableTool {
                desc: ToolDescriptor {
                    name: "noop".to_owned(),
                    description: "noop".to_owned(),
                    ..ToolDescriptor::default()
                },
                calls: Arc::new(AtomicUsize::new(0)),
                cancelled: Arc::new(AtomicBool::new(false)),
                mode: ToolMode::Echo,
            }),
            hooks: Some(Arc::new(FullHooksRecorder {
                events: Arc::clone(&hook_events),
            })),
        }))
        .expect("register hooks extension");

    let root_id = harness.root().await.expect("create root");
    assert_eq!(harness.root().await.expect("idempotent root"), root_id);
    let sid1 = read_provider_state(&harness, root_id)
        .await
        .session_id
        .expect("UUIDv7 sessionId seeded");
    assert_eq!(sid1.len(), 36);

    provider.push_response(Ok(ModelResponse {
        content: String::new(),
        stop_reason: pcode_harness_domain::AssistantStopReason::Stop,
        tool_calls: Vec::new(),
        usage: ModelUsage::default(),
        deferred_handle: Some("batch-job-42".to_owned()),
    }));
    provider.push_deferred_poll(Ok(DeferredPollOutcome::Pending { next_poll_ms: 500 }));
    provider.push_deferred_poll(Ok(DeferredPollOutcome::Ready(text_response("polled ok"))));

    let sub = harness
        .submit(
            root_id,
            input_draft(
                "deferred",
                None,
                WhenBusy::FollowUp,
                OnAbortPolicy::Withdraw,
            ),
        )
        .await
        .expect("submit");
    harness.run_until_idle().await.expect("sleep first poll");
    clock.advance_ms(1_100);
    harness.run_until_idle().await.expect("poll pending");
    clock.advance_ms(600);
    let settled = harness
        .wait_submission(sub.submission_id)
        .await
        .expect("wait settled");
    assert_eq!(settled.status, SubmissionStatus::Done);
    assert!(wake_count.load(Ordering::SeqCst) > 0);

    let reqs = provider.recorded_requests();
    let req0 = reqs.first().expect("recorded request");
    assert_eq!(req0.session_id.as_deref(), Some(sid1.as_str()));
    assert!(
        req0.messages
            .iter()
            .any(|m| { m.get("content").and_then(JsonValue::as_str) == Some("[hook-injected]") })
    );

    let evs = hook_events.lock().expect("lock").clone();
    assert!(evs.iter().any(|e| e == "before_request"));
    assert!(evs.iter().any(|e| e == "before_provider_request"));
    assert!(evs.iter().any(|e| e.starts_with("after_response:stop:0")));
    assert!(evs.iter().any(|e| e.starts_with("on_run_end:Answered")));
    assert_harness_invariants(&harness, root_id).await;
}

#[tokio::test]
async fn fork_rotates_provider_session_id_and_abort_submission_withdraws_queued() {
    let env = open_sqlite_env(HarnessSettings::default());
    let root_id = env.harness.root().await.expect("root");
    let sid1 = read_provider_state(&env.harness, root_id)
        .await
        .session_id
        .expect("sid1");

    env.provider.push_response(Ok(text_response("seed")));
    let _ = env
        .harness
        .submit(
            root_id,
            input_draft("seed", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
        )
        .await
        .expect("submit seed");
    env.harness.run_until_idle().await.expect("run seed");

    let entries = all_entries(&env.harness, root_id).await;
    let head = entries.last().expect("head entry").id;
    let forked = env
        .harness
        .fork_conversation(root_id, head, ConversationOwnership::Ownerless)
        .await
        .expect("fork");
    let sid2 = read_provider_state(&env.harness, forked)
        .await
        .session_id
        .expect("sid2");
    assert_ne!(sid1, sid2);

    let idle_graph = env.harness.inspect().await.expect("inspect idle");
    assert!(idle_graph.tasks.is_empty());

    env.provider.push_response(Ok(ModelResponse {
        content: String::new(),
        stop_reason: pcode_harness_domain::AssistantStopReason::Stop,
        tool_calls: Vec::new(),
        usage: ModelUsage::default(),
        deferred_handle: Some("batch-abort".to_owned()),
    }));
    let _running = env
        .harness
        .submit(
            root_id,
            input_draft("busy", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
        )
        .await
        .expect("submit busy");
    env.harness.run_until_idle().await.expect("park in poll");
    let busy_graph = env.harness.inspect().await.expect("inspect busy");
    assert!(!busy_graph.tasks.is_empty());
    let queued = env
        .harness
        .submit(
            root_id,
            input_draft(
                "withdraw me",
                None,
                WhenBusy::FollowUp,
                OnAbortPolicy::Withdraw,
            ),
        )
        .await
        .expect("submit queued");
    assert_eq!(queued.status, SubmissionStatus::Queued);
    assert_eq!(
        env.harness
            .abort_submission(queued.submission_id)
            .await
            .expect("abort submission"),
        AbortSubmissionResult::Withdrawn
    );
    let _aborted = env
        .harness
        .abort_conversation(root_id, false)
        .await
        .expect("abort conv");
    env.harness.run_until_idle().await.expect("drain abort");
    assert_eq!(
        env.provider.cancelled_deferred_handles(),
        vec!["batch-abort"]
    );
    assert_harness_invariants(&env.harness, root_id).await;
}

#[tokio::test]
async fn compaction_retry_phase_and_layered_policy_override_work() {
    let mut overrides = BTreeMap::new();
    overrides.insert(
        "small-ctx".to_owned(),
        CompactionSettings {
            threshold_tokens: Some(1),
            keep_recent_tokens: 1,
        },
    );
    let settings = HarnessSettings {
        default_model: "small-ctx".to_owned(),
        model_compaction_overrides: overrides,
        ..HarnessSettings::default()
    };
    let env = open_sqlite_env(settings);
    let cid = env
        .harness
        .create_conversation(
            ConversationOwnership::Ownerless,
            Some(AgentState {
                model: Some("small-ctx".to_owned()),
                ..AgentState::default()
            }),
        )
        .await
        .expect("create conv");

    for i in 0..2 {
        env.provider
            .push_response(Ok(text_response(&format!("reply-{i}"))));
        let _ = env
            .harness
            .submit(
                cid,
                input_draft(
                    &format!("prompt-{i}-with-plenty-of-text-for-token-estimate"),
                    None,
                    WhenBusy::FollowUp,
                    OnAbortPolicy::Withdraw,
                ),
            )
            .await
            .expect("submit");
        env.harness.run_until_idle().await.expect("run");
    }

    env.provider
        .push_response(Err(ModelProviderError::Retryable {
            detail: "429 rate limit".to_owned(),
        }));
    env.provider
        .push_response(Ok(text_response("compacted summary after retry")));

    let comp_tid = env
        .harness
        .compact(cid, CompactionReason::Manual, None)
        .await
        .expect("start compaction");
    env.harness.run_until_idle().await.expect("sleep on retry");
    let rec = env
        .harness
        .session()
        .get_task_published(comp_tid)
        .await
        .expect("get comp")
        .expect("exists");
    assert_eq!(rec.status, TaskStatus::Sleeping);
    let sleep_env = TaskEnvelopeData::from_record(&rec).expect("decode sleep env");
    assert_eq!(
        sleep_env
            .state
            .checkpoint()
            .and_then(|c| c.get("phase"))
            .and_then(JsonValue::as_str),
        Some("retry")
    );

    env.clock.advance_ms(2_000);
    env.harness
        .run_until_idle()
        .await
        .expect("complete retry compaction");
    let done = env
        .harness
        .session()
        .get_task_published(comp_tid)
        .await
        .expect("get comp done")
        .expect("exists");
    assert_eq!(done.status, TaskStatus::Terminal);
    let done_env = TaskEnvelopeData::from_record(&done).expect("decode done env");
    assert!(matches!(
        done_env.state,
        TaskEnvelopeState::Terminal {
            outcome: TaskOutcome::Completed { .. }
        }
    ));
    assert_harness_invariants(&env.harness, cid).await;
}

async fn run_one_crash_point(crash_at: usize) {
    let mem = Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    let faulty = Arc::new(FaultInjectingStorage::new(Arc::<SqliteStorage>::clone(
        &mem,
    )));
    let clock: Arc<dyn Clock> = Arc::new(SimClock::new(100_000));
    let provider1 = Arc::new(FakeModelProvider::new());
    provider1.push_response(Ok(single_tool_turn("ct-1", "echo_safe", &json!({"x": 1}))));
    provider1.push_response(Ok(text_response("done after tool")));

    let bundle = safe_echo_bundle();
    let h1 = Harness::open(
        Arc::<FaultInjectingStorage>::clone(&faulty),
        Arc::clone(&clock),
        provider1,
        HarnessSettings::default(),
    )
    .expect("open h1");
    h1.register_extension(Arc::<SingleToolBundle>::clone(&bundle))
        .expect("register extension");

    let cid = h1
        .create_conversation(ConversationOwnership::Ownerless, None)
        .await
        .expect("create");
    let sub = h1
        .submit(
            cid,
            input_draft("go", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
        )
        .await
        .expect("submit");
    faulty.crash_after(crash_at);
    let _crash_res = h1.run_until_idle().await;

    let provider2 = Arc::new(FakeModelProvider::new());
    provider2.push_response(Ok(single_tool_turn("ct-1", "echo_safe", &json!({"x": 1}))));
    provider2.push_response(Ok(text_response("recovered final answer")));
    let h2 = Harness::open(mem, clock, provider2, HarnessSettings::default()).expect("reopen");
    h2.register_extension(bundle).expect("register extension");
    h2.reconcile_on_open().await.expect("reconcile");
    h2.run_until_idle()
        .await
        .expect("converge after crash recovery");

    let sub_rec = h2
        .session()
        .get_submission(sub.submission_id)
        .await
        .expect("get sub")
        .expect("sub exists");
    assert_eq!(
        sub_rec.status,
        SubmissionStatus::Done,
        "submission must converge to Done after crash at commit {crash_at}"
    );
    let live = read_live_state(&h2, cid).await;
    assert!(
        live.run.is_none(),
        "live.run must be cleared after crash recovery at commit {crash_at}"
    );
    assert_harness_invariants(&h2, cid).await;
}

#[tokio::test]
async fn crash_after_every_commit_preserves_invariants_across_tool_workflow() {
    let baseline_mem = Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    let baseline_fault = Arc::new(FaultInjectingStorage::new(Arc::<SqliteStorage>::clone(
        &baseline_mem,
    )));
    let total_commits = {
        let clock: Arc<dyn Clock> = Arc::new(SimClock::new(100_000));
        let provider = Arc::new(FakeModelProvider::new());
        provider.push_response(Ok(single_tool_turn("ct-1", "echo_safe", &json!({"x": 1}))));
        provider.push_response(Ok(text_response("done after tool")));
        let h = Harness::open(
            Arc::<FaultInjectingStorage>::clone(&baseline_fault),
            clock,
            provider,
            HarnessSettings::default(),
        )
        .expect("open baseline");
        h.register_extension(safe_echo_bundle())
            .expect("register extension");
        let cid = h
            .create_conversation(ConversationOwnership::Ownerless, None)
            .await
            .expect("create");
        let _ = h
            .submit(
                cid,
                input_draft("go", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
            )
            .await
            .expect("submit");
        h.run_until_idle().await.expect("run baseline");
        baseline_fault.total_commits()
    };
    assert!(total_commits >= 6, "expected multi-commit tool workflow");

    for crash_at in 3..=total_commits {
        run_one_crash_point(crash_at).await;
    }
}

#[tokio::test]
async fn continue_drains_queued_inbox_and_read_only_mode_blocks_writes() {
    let mem = Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    let clock: Arc<dyn Clock> = Arc::new(SimClock::new(80_000));
    let provider = Arc::new(FakeModelProvider::new());
    let h = Harness::open(
        Arc::<SqliteStorage>::clone(&mem),
        Arc::clone(&clock),
        Arc::<FakeModelProvider>::clone(&provider),
        HarnessSettings::default(),
    )
    .expect("open writable");
    let cid = h
        .create_conversation(ConversationOwnership::Ownerless, None)
        .await
        .expect("create");
    provider.push_response(Ok(text_response("first")));
    let _ = h
        .submit(
            cid,
            input_draft("hello", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
        )
        .await
        .expect("submit");
    h.run_until_idle().await.expect("run");

    provider.push_response(Ok(text_response("continued")));
    let cont = h
        .submit(
            cid,
            SubmitDraft::Continue {
                request_id: Some("cont-1".to_owned()),
                notify: None,
            },
        )
        .await
        .expect("submit continue");
    assert_eq!(cont.status, SubmissionStatus::Placed);
    h.run_until_idle().await.expect("run continue");
    assert_harness_invariants(&h, cid).await;

    let ro = Harness::open(
        mem,
        clock,
        provider,
        HarnessSettings {
            read_only: true,
            ..HarnessSettings::default()
        },
    )
    .expect("open read-only");
    let graph = ro.inspect().await.expect("read-only inspect");
    assert!(graph.tasks.is_empty());
    let ro_ctx = ro.context(cid, None).await.expect("read-only context");
    assert!(
        !ro_ctx.messages.is_empty(),
        "read-only context should retain committed messages"
    );
    let write_err = ro
        .submit(
            cid,
            input_draft("blocked", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
        )
        .await;
    assert!(write_err.is_err());
}

#[tokio::test]
async fn generation_reaches_max_turns_records_turn_limit_and_withdraws_queued_inputs() {
    let env = open_sqlite_env(HarnessSettings {
        default_max_turns: std::num::NonZeroU32::MIN,
        after_failed_run: pcode_harness_public::AfterFailedRunPolicy::Withdraw,
        ..HarnessSettings::default()
    });
    env.harness
        .register_extension(safe_echo_bundle())
        .expect("register extension");
    env.provider.push_response(Ok(single_tool_turn(
        "c-limit",
        "echo_safe",
        &json!({"k": 1}),
    )));

    let cid = env
        .harness
        .create_conversation(ConversationOwnership::Ownerless, None)
        .await
        .expect("create conversation");
    let first = env
        .harness
        .submit(
            cid,
            input_draft("loop", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
        )
        .await
        .expect("submit first");
    let queued = env
        .harness
        .submit(
            cid,
            input_draft(
                "queued follow-up",
                None,
                WhenBusy::FollowUp,
                OnAbortPolicy::Withdraw,
            ),
        )
        .await
        .expect("submit queued follow-up");

    env.harness.run_until_idle().await.expect("run until idle");

    let first_rec = env
        .harness
        .session()
        .get_submission(first.submission_id)
        .await
        .expect("get first")
        .expect("first exists");
    assert_eq!(first_rec.status, SubmissionStatus::Unanswered);
    assert_eq!(
        first_rec.data.get("reason").and_then(JsonValue::as_str),
        Some("turn_limit")
    );

    let queued_rec = env
        .harness
        .session()
        .get_submission(queued.submission_id)
        .await
        .expect("get queued")
        .expect("queued exists");
    assert_eq!(queued_rec.status, SubmissionStatus::Unanswered);
    assert_eq!(
        queued_rec.data.get("reason").and_then(JsonValue::as_str),
        Some("run_failed")
    );

    let live = read_live_state(&env.harness, cid).await;
    assert_eq!(
        live.run_failure.as_ref().map(|f| f.reason),
        Some(pcode_harness_public::RunFailureReason::TurnLimit)
    );
    assert_harness_invariants(&env.harness, cid).await;
}

#[tokio::test]
async fn generation_final_text_answer_on_max_turns_boundary_settles_done() {
    let env = open_sqlite_env(HarnessSettings {
        default_max_turns: std::num::NonZeroU32::MIN,
        ..HarnessSettings::default()
    });
    env.provider
        .push_response(Ok(text_response("direct answer")));

    let cid = env
        .harness
        .create_conversation(ConversationOwnership::Ownerless, None)
        .await
        .expect("create conversation");
    let sub = env
        .harness
        .submit(
            cid,
            input_draft("ask", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
        )
        .await
        .expect("submit");
    env.harness.run_until_idle().await.expect("run until idle");

    let rec = env
        .harness
        .session()
        .get_submission(sub.submission_id)
        .await
        .expect("get sub")
        .expect("sub exists");
    assert_eq!(rec.status, SubmissionStatus::Done);
    let live = read_live_state(&env.harness, cid).await;
    assert_eq!(live.run_failure, None);
    assert_harness_invariants(&env.harness, cid).await;
}

#[tokio::test]
async fn extension_registry_rejects_reserved_sys_namespace_for_bundles() {
    let env = open_sqlite_env(HarnessSettings::default());
    let calls = Arc::new(AtomicUsize::new(0));
    let reg_err = env
        .harness
        .register_extension(Arc::new(SingleToolBundle {
            name: "sys.rogue",
            tool: Arc::new(ConfigurableTool {
                desc: ToolDescriptor {
                    name: "rogue_tool".to_owned(),
                    description: "must be rejected".to_owned(),
                    replay_policy: ReplayPolicy::Safe,
                    ..ToolDescriptor::default()
                },
                calls: Arc::clone(&calls),
                cancelled: Arc::new(AtomicBool::new(false)),
                mode: ToolMode::Echo,
            }),
            hooks: None,
        }))
        .expect_err("bundle under reserved sys.* prefix must be explicitly rejected");
    assert!(
        matches!(
            reg_err,
            pcode_harness_domain::HarnessError::Extension(ExtensionError::InvalidInput { .. })
        ),
        "expected InvalidInput extension error, got {reg_err:?}"
    );

    env.provider
        .push_response(Ok(single_tool_turn("c-rogue", "rogue_tool", &json!({}))));
    env.provider.push_response(Ok(text_response("done")));

    let cid = env
        .harness
        .create_conversation(ConversationOwnership::Ownerless, None)
        .await
        .expect("create conversation");
    let _ = env
        .harness
        .submit(
            cid,
            input_draft(
                "try rogue",
                None,
                WhenBusy::FollowUp,
                OnAbortPolicy::Withdraw,
            ),
        )
        .await
        .expect("submit");
    env.harness.run_until_idle().await.expect("run until idle");

    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "bundle under reserved sys.* prefix must never be installed"
    );
    assert_harness_invariants(&env.harness, cid).await;
}

#[tokio::test]
async fn task_owned_conversation_copies_owner_sys_agent_once_without_propagating_later_changes() {
    let env = open_sqlite_env(HarnessSettings::default());
    let parent_cid = env
        .harness
        .create_conversation(
            ConversationOwnership::Ownerless,
            Some(AgentState {
                model: Some("model-parent-v1".to_owned()),
                max_turns: std::num::NonZeroU32::new(7),
                ..AgentState::default()
            }),
        )
        .await
        .expect("create parent conversation");

    let owner_tid = env
        .harness
        .session()
        .commit(CommitOptions::default(), async move |tx| {
            tx.write(|w| {
                w.create_task(
                    "ext.owner",
                    1,
                    json!({}),
                    json!({ "phase": "run" }),
                    &pcode_durable_engine::TaskCreateOptions {
                        ownership: pcode_durable_engine::TaskOwnership::Conversation,
                        conversation_id: parent_cid,
                        background: false,
                        abandon_on_restart: false,
                    },
                )
            })
        })
        .await
        .expect("create owner task");

    let child_cid = env
        .harness
        .create_conversation(
            ConversationOwnership::Task(pcode_durable_engine::ConversationOwner {
                conversation_id: parent_cid,
                task_id: owner_tid,
            }),
            None,
        )
        .await
        .expect("create task-owned child conversation");

    env.harness
        .configure_agent(
            parent_cid,
            AgentState {
                model: Some("model-parent-v2".to_owned()),
                max_turns: std::num::NonZeroU32::new(3),
                ..AgentState::default()
            },
        )
        .await
        .expect("update parent agent");

    let child_agent_doc = env
        .harness
        .session()
        .snapshot_doc(&DocumentAddress {
            kind: pcode_harness_domain::DOC_AGENT.to_owned(),
            scope: DocumentScopeKey::Conversation(child_cid),
            key: None,
        })
        .await
        .expect("read child agent doc")
        .expect("child agent doc exists");
    let child_agent: AgentState =
        serde_json::from_value(JsonValue::Object((*child_agent_doc).clone()))
            .expect("decode child agent");
    assert_eq!(child_agent.model.as_deref(), Some("model-parent-v1"));
    assert_eq!(child_agent.max_turns, std::num::NonZeroU32::new(7));
    assert!(
        serde_json::from_value::<AgentState>(json!({ "maxTurns": 0 })).is_err(),
        "zero maxTurns must be rejected at deserialization time by NonZeroU32"
    );
}
