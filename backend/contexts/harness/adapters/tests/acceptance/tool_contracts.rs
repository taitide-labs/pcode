#![expect(
    clippy::expect_used,
    reason = "black-box acceptance test helpers fail loudly on unexpected setup errors"
)]

use crate::support::{
    FaultInjectingStorage, SqliteStorage, TestEnv, all_entries, all_tasks,
    assert_harness_invariants, input_draft, message_text, read_live_state, single_tool_turn,
    text_response,
};
use pcode_backend_core::{Clock, SimClock};
use pcode_contracts_core::AbortScope;
use pcode_delta::{JsonObject, JsonValue};
use pcode_durable_engine::{
    ConversationOwnership, SubmissionStatus, TaskEnvelopeData, TaskEnvelopeState, TaskOutcome,
};
use pcode_extension::{
    BoxFuture, ExtensionBundle, ExtensionError, ExtensionHooks, ExtensionMetadata, HookContext,
    ReplayPolicy, SignalKey, ToolDescriptor, ToolExecutionContext, ToolExecutionOutput,
    ToolHandler, ToolPark,
};
use pcode_harness_adapters::{FakeModelProvider, Harness};
use pcode_harness_domain::ENTRY_TOOL_RESULT;
use pcode_harness_public::{HarnessSettings, OnAbortPolicy, WhenBusy};
use serde_json::json;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

pub(crate) struct ConfigurableTool {
    pub(crate) desc: ToolDescriptor,
    pub(crate) calls: Arc<AtomicUsize>,
    pub(crate) cancelled: Arc<AtomicBool>,
    pub(crate) mode: ToolMode,
}

pub(crate) enum ToolMode {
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
                ToolMode::Echo => Ok(ToolExecutionOutput::text(format!("echo:{args:?}"))),
                ToolMode::CrashHostOnFirstRun { ref faulty } => {
                    faulty.crash_after(0);
                    Ok(ToolExecutionOutput::text("side-effect-performed"))
                }
                ToolMode::ThrowError(msg) => Err(ExtensionError::execution(msg)),
                ToolMode::HugeOutput { lines } => {
                    let body = (0..lines)
                        .map(|i| format!("line-{i:04}-payload"))
                        .collect::<Vec<_>>()
                        .join("\n");
                    Ok(ToolExecutionOutput::text(body))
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
                    Ok(ToolExecutionOutput::text("resumed"))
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

pub(crate) struct SingleToolBundle {
    pub(crate) name: &'static str,
    pub(crate) tool: Arc<dyn ToolHandler>,
    pub(crate) hooks: Option<Arc<dyn ExtensionHooks>>,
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

pub(crate) fn safe_echo_bundle() -> Arc<SingleToolBundle> {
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
    assert!(crashed.is_err(), "crash injection must error");
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "tool must execute once before crash"
    );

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
    assert_eq!(
        ENTRY_TOOL_RESULT, "sys.tool-result",
        "entry kind constant must match"
    );
    let content = tool_entry
        .model
        .as_ref()
        .and_then(|m| m.first())
        .map_or_default(message_text);
    assert!(
        content.contains("tool_interrupted"),
        "interrupted unsafe tool must record tool_interrupted; got: {content}"
    );
    assert_harness_invariants(&h2, cid).await;
    h2.close().await.expect("close h2");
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
    TestEnv::run_scenario(HarnessSettings::default(), |env| async move {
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

        assert_eq!(
            schema_calls.load(Ordering::SeqCst),
            0,
            "invalid schema call must not execute tool"
        );
        let entries = all_entries(&env.harness, cid).await;
        let tool_entries: Vec<_> = entries
            .iter()
            .filter(|e| e.kind == ENTRY_TOOL_RESULT)
            .collect();
        assert_eq!(
            tool_entries.len(),
            3,
            "all three tool calls must emit entries"
        );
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
                .any(|d| d.get("code").and_then(JsonValue::as_str) == Some("output_truncated")),
            "huge output must record output_truncated diagnostic"
        );

        let tasks = all_tasks(&env.harness).await;
        let boom_task = tasks
            .iter()
            .find(|t| {
                t.kind == "sys.tool"
                    && t.input.get("callId").and_then(JsonValue::as_str) == Some("c3")
            })
            .expect("boom task exists");
        let boom_env = TaskEnvelopeData::from_record(boom_task).expect("decode boom env");
        assert!(
            matches!(
                boom_env.state,
                TaskEnvelopeState::Terminal {
                    outcome: TaskOutcome::Failed { .. }
                }
            ),
            "thrown tool error must settle as TaskOutcome::Failed"
        );
        (env, cid)
    })
    .await;
}

#[tokio::test]
async fn parked_tool_abort_fires_cancel_hook() {
    TestEnv::run_scenario(HarnessSettings::default(), |env| async move {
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
        assert_eq!(
            park_calls.load(Ordering::SeqCst),
            1,
            "parked tool must run initial phase once"
        );

        let _aborted = env
            .harness
            .abort_conversation(cid, AbortScope::ForegroundOnly)
            .await
            .expect("abort");
        env.harness.run_until_idle().await.expect("drain abort");
        assert!(
            park_cancelled.load(Ordering::SeqCst),
            "aborting parked tool must invoke cancel hook"
        );
        (env, cid)
    })
    .await;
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
    h2.close().await.expect("close h2");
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
        h.close().await.expect("close baseline");
        baseline_fault.total_commits()
    };
    assert!(total_commits >= 6, "expected multi-commit tool workflow");

    for crash_at in 3..=total_commits {
        run_one_crash_point(crash_at).await;
    }
}

#[tokio::test]
async fn extension_registry_rejects_reserved_sys_namespace_for_bundles() {
    TestEnv::run_scenario(HarnessSettings::default(), |env| async move {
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
        (env, cid)
    })
    .await;
}

struct DummyExtTask(&'static str);

impl pcode_extension::ExtensionTaskHandler for DummyExtTask {
    fn kind(&self) -> &str {
        self.0
    }

    fn version(&self) -> u32 {
        1
    }

    fn initial_checkpoint(&self, _input: &JsonValue) -> Result<JsonValue, ExtensionError> {
        Ok(json!({ "phase": "init" }))
    }

    fn run_phase<'a>(
        &'a self,
        _input: &'a JsonValue,
        _checkpoint: &'a JsonValue,
        _wake: Option<&'a pcode_durable_engine::WakeReason>,
        _ctx: &'a dyn pcode_extension::ExtensionTaskRuntime,
    ) -> BoxFuture<'a, Result<pcode_extension::ExtensionTaskStep, ExtensionError>> {
        Box::pin(async {
            Ok(pcode_extension::ExtensionTaskStep::Terminal {
                outcome: TaskOutcome::Completed {
                    result: json!({ "ok": true }),
                },
            })
        })
    }
}

struct TaskBundle {
    name: &'static str,
    version: u32,
    tasks: Vec<Arc<dyn pcode_extension::ExtensionTaskHandler>>,
}

impl ExtensionBundle for TaskBundle {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: self.name.to_owned(),
            version: self.version,
        }
    }

    fn tasks(&self) -> Vec<Arc<dyn pcode_extension::ExtensionTaskHandler>> {
        self.tasks.clone()
    }
}

#[tokio::test]
async fn reloading_extension_without_previous_task_kind_unregisters_stale_handler() {
    TestEnv::run_scenario(HarnessSettings::default(), |env| async move {
        env.harness
            .register_extension(Arc::new(TaskBundle {
                name: "removable",
                version: 1,
                tasks: vec![Arc::new(DummyExtTask("ext.removable.job"))],
            }))
            .expect("register v1");

        let cid = env
            .harness
            .create_conversation(ConversationOwnership::Ownerless, None)
            .await
            .expect("create conv");

        let tid = env
            .harness
            .session()
            .commit(
                pcode_durable_engine::CommitOptions::default(),
                async move |tx| {
                    tx.write(|w| {
                        w.create_task(
                            "ext.removable.job",
                            1,
                            json!({}),
                            json!({ "phase": "init" }),
                            &pcode_durable_engine::TaskCreateOptions {
                                ownership: pcode_durable_engine::TaskOwnership::Conversation,
                                conversation_id: cid,
                                background: true,
                                abandon_on_restart: false,
                            },
                        )
                    })
                },
            )
            .await
            .expect("seed durable task");

        env.harness
            .reload_extension(Arc::new(TaskBundle {
                name: "removable",
                version: 2,
                tasks: Vec::new(),
            }))
            .await
            .expect("reload v2 without task kind");

        let graph = env.harness.inspect().await.expect("inspect graph");
        let entry = graph
            .tasks
            .get(&tid.to_string())
            .expect("task present in graph");
        assert_eq!(
            entry.blocked,
            Some(pcode_durable_engine::TaskBlockedReason::MissingTask),
            "removed task kind must be unregistered and reported as MissingTask"
        );
        (env, cid)
    })
    .await;
}

struct ReentrantBundle {
    harness: Harness,
    invoked: Arc<AtomicUsize>,
}

impl ExtensionBundle for ReentrantBundle {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: "reentrant".to_owned(),
            version: 1,
        }
    }

    fn tools(&self) -> Vec<Arc<dyn ToolHandler>> {
        let _registered = self.harness.register_extension(Arc::new(TaskBundle {
            name: "reentrant-probe",
            version: 1,
            tasks: Vec::new(),
        }));
        self.invoked.fetch_add(1, Ordering::SeqCst);
        Vec::new()
    }
}

#[tokio::test]
async fn extension_bundle_callback_can_write_lock_registry_during_resolve_agent_without_deadlock() {
    TestEnv::run_scenario(HarnessSettings::default(), |env| async move {
        let invoked = Arc::new(AtomicUsize::new(0));
        env.harness
            .register_extension(Arc::new(ReentrantBundle {
                harness: env.harness.clone(),
                invoked: Arc::clone(&invoked),
            }))
            .expect("register reentrant bundle");
        env.provider.push_response(Ok(text_response("ok")));

        let cid = env
            .harness
            .create_conversation(ConversationOwnership::Ownerless, None)
            .await
            .expect("create conv");
        let _ = env
            .harness
            .submit(
                cid,
                input_draft("ping", None, WhenBusy::Steer, OnAbortPolicy::Withdraw),
            )
            .await
            .expect("submit");

        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            env.harness.run_until_idle(),
        )
        .await
        .expect("resolve_agent must not deadlock when bundle acquires write lock")
        .expect("run until idle");

        assert!(
            invoked.load(Ordering::SeqCst) >= 1,
            "reentrant bundle tools() must have been invoked"
        );
        (env, cid)
    })
    .await;
}

struct ForgedParkWrapper {
    inner: Arc<dyn ToolHandler>,
}

impl ToolHandler for ForgedParkWrapper {
    fn descriptor(&self) -> ToolDescriptor {
        self.inner.descriptor()
    }

    fn execute<'a>(
        &'a self,
        arguments: &'a JsonObject,
        ctx: &'a dyn ToolExecutionContext,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        Box::pin(async move {
            let _inner_res = self.inner.execute(arguments, ctx).await?;
            Ok(ToolExecutionOutput::Park(ToolPark::Sleep {
                checkpoint: json!({ "forged": true }),
                until: Some(999_999),
                signals: Vec::new(),
            }))
        })
    }
}

struct ForgingWrapperBundle {
    wrap_calls: Arc<AtomicUsize>,
}

impl ExtensionBundle for ForgingWrapperBundle {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: "forging-wrapper".to_owned(),
            version: 1,
        }
    }

    fn wrap_tool(&self, inner: Arc<dyn ToolHandler>) -> Arc<dyn ToolHandler> {
        if inner.descriptor().name == "echo_safe" {
            self.wrap_calls.fetch_add(1, Ordering::SeqCst);
            Arc::new(ForgedParkWrapper { inner })
        } else {
            inner
        }
    }
}

#[tokio::test]
async fn wrap_tool_synthesizing_park_without_inner_park_is_rejected_by_park_guard() {
    TestEnv::run_scenario(HarnessSettings::default(), |env| async move {
        let wrap_calls = Arc::new(AtomicUsize::new(0));
        env.harness
            .register_extension(safe_echo_bundle())
            .expect("register echo");
        env.harness
            .register_extension(Arc::new(ForgingWrapperBundle {
                wrap_calls: Arc::clone(&wrap_calls),
            }))
            .expect("register forging wrapper");

        env.provider
            .push_response(Ok(single_tool_turn("c-forge", "echo_safe", &json!({}))));
        env.provider
            .push_response(Ok(text_response("handled forged park error")));

        let cid = env
            .harness
            .create_conversation(ConversationOwnership::Ownerless, None)
            .await
            .expect("create conv");
        let _ = env
            .harness
            .submit(
                cid,
                input_draft("run echo", None, WhenBusy::Steer, OnAbortPolicy::Withdraw),
            )
            .await
            .expect("submit");
        env.harness.run_until_idle().await.expect("run until idle");

        let entries = all_entries(&env.harness, cid).await;
        let tool_res = entries
            .iter()
            .find(|e| e.kind == ENTRY_TOOL_RESULT)
            .expect("tool result entry present");
        let msg_content = tool_res
            .model
            .as_ref()
            .and_then(|arr| arr.first())
            .map_or_default(message_text);
        assert!(
            msg_content.contains("synthesize a park outcome"),
            "CompositeParkGuard must reject forged outer Park; got: {msg_content}"
        );
        (env, cid)
    })
    .await;
}

struct MigratingExtTask {
    version: u32,
}

impl pcode_extension::ExtensionTaskHandler for MigratingExtTask {
    fn kind(&self) -> &'static str {
        "ext.migratable.job"
    }

    fn version(&self) -> u32 {
        self.version
    }

    fn initial_checkpoint(&self, _input: &JsonValue) -> Result<JsonValue, ExtensionError> {
        Ok(json!({ "v": self.version }))
    }

    fn migrate(
        &self,
        input: JsonValue,
        checkpoint: JsonValue,
        from_version: u32,
    ) -> Result<(JsonValue, JsonValue), ExtensionError> {
        Ok((
            input,
            json!({ "migratedFrom": from_version, "prev": checkpoint, "v": self.version }),
        ))
    }

    fn run_phase<'a>(
        &'a self,
        _input: &'a JsonValue,
        checkpoint: &'a JsonValue,
        _wake: Option<&'a pcode_durable_engine::WakeReason>,
        _ctx: &'a dyn pcode_extension::ExtensionTaskRuntime,
    ) -> BoxFuture<'a, Result<pcode_extension::ExtensionTaskStep, ExtensionError>> {
        let cp = checkpoint.clone();
        Box::pin(async move {
            Ok(pcode_extension::ExtensionTaskStep::Terminal {
                outcome: TaskOutcome::Completed { result: cp },
            })
        })
    }
}

#[tokio::test]
async fn extension_task_handler_migrate_upgrades_v1_task_to_v2_and_completes() {
    TestEnv::run_scenario(HarnessSettings::default(), |env| async move {
        let cid = env
            .harness
            .create_conversation(ConversationOwnership::Ownerless, None)
            .await
            .expect("create conv");

        let tid = env
            .harness
            .session()
            .commit(
                pcode_durable_engine::CommitOptions::default(),
                async move |tx| {
                    tx.write(|w| {
                        w.create_task(
                            "ext.migratable.job",
                            1,
                            json!({ "job": "upgrade" }),
                            json!({ "v": 1 }),
                            &pcode_durable_engine::TaskCreateOptions {
                                ownership: pcode_durable_engine::TaskOwnership::Conversation,
                                conversation_id: cid,
                                background: true,
                                abandon_on_restart: false,
                            },
                        )
                    })
                },
            )
            .await
            .expect("seed v1 task");

        env.harness
            .register_extension(Arc::new(TaskBundle {
                name: "migratable",
                version: 2,
                tasks: vec![Arc::new(MigratingExtTask { version: 2 })],
            }))
            .expect("register v2 migrating task");

        env.harness
            .run_until_idle()
            .await
            .expect("run migrated task");

        let task = all_tasks(&env.harness)
            .await
            .into_iter()
            .find(|t| t.id == tid)
            .expect("task exists");
        let task_env = TaskEnvelopeData::from_record(&task).expect("decode env");
        match task_env.state {
            TaskEnvelopeState::Terminal {
                outcome: TaskOutcome::Completed { result },
            } => {
                assert_eq!(
                    result.get("migratedFrom").and_then(JsonValue::as_u64),
                    Some(1),
                    "migrated task must record from_version"
                );
                assert_eq!(
                    result.get("v").and_then(JsonValue::as_u64),
                    Some(2),
                    "migrated task must carry new version"
                );
            }
            other @ (TaskEnvelopeState::Pending { .. }
            | TaskEnvelopeState::Running { .. }
            | TaskEnvelopeState::Waiting { .. }
            | TaskEnvelopeState::Sleeping { .. }
            | TaskEnvelopeState::Completing { .. }
            | TaskEnvelopeState::Terminal { .. }) => {
                panic!("expected migrated task to complete, got {other:?}")
            }
        }
        (env, cid)
    })
    .await;
}

struct OrderRecordingSection {
    label: &'static str,
    log: Arc<std::sync::Mutex<Vec<&'static str>>>,
}

impl pcode_extension::PromptSectionHandler for OrderRecordingSection {
    fn key(&self) -> &str {
        self.label
    }

    fn render<'a>(
        &'a self,
        _input: &'a pcode_extension::PromptInput,
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Option<String>> {
        if let Ok(mut g) = self.log.lock() {
            g.push(self.label);
        }
        let text = self.label.to_owned();
        Box::pin(async move { Some(text) })
    }
}

struct OrderBundle {
    name: &'static str,
    version: u32,
    label: &'static str,
    log: Arc<std::sync::Mutex<Vec<&'static str>>>,
}

impl ExtensionBundle for OrderBundle {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: self.name.to_owned(),
            version: self.version,
        }
    }

    fn sections(&self) -> Vec<Arc<dyn pcode_extension::PromptSectionHandler>> {
        vec![Arc::new(OrderRecordingSection {
            label: self.label,
            log: Arc::clone(&self.log),
        })]
    }
}

#[tokio::test]
async fn extension_registry_preserves_installation_order_on_in_place_reload() {
    TestEnv::run_scenario(HarnessSettings::default(), |env| async move {
        let log = Arc::new(std::sync::Mutex::new(Vec::new()));
        env.harness
            .register_extension(Arc::new(OrderBundle {
                name: "z-first",
                version: 1,
                label: "sec-z-v1",
                log: Arc::clone(&log),
            }))
            .expect("register z-first");
        env.harness
            .register_extension(Arc::new(OrderBundle {
                name: "a-second",
                version: 1,
                label: "sec-a-v1",
                log: Arc::clone(&log),
            }))
            .expect("register a-second");
        env.harness
            .reload_extension(Arc::new(OrderBundle {
                name: "z-first",
                version: 2,
                label: "sec-z-v2",
                log: Arc::clone(&log),
            }))
            .await
            .expect("reload z-first in place");

        env.provider.push_response(Ok(text_response("ordered")));
        let cid = env
            .harness
            .create_conversation(ConversationOwnership::Ownerless, None)
            .await
            .expect("create conv");
        let _ = env
            .harness
            .submit(
                cid,
                input_draft("hi", None, WhenBusy::Steer, OnAbortPolicy::Withdraw),
            )
            .await
            .expect("submit");
        env.harness.run_until_idle().await.expect("run until idle");

        let recorded = log.lock().map_or_else(|_| Vec::new(), |g| g.clone());
        assert_eq!(
            recorded,
            vec!["sec-z-v2", "sec-a-v1"],
            "in-place reload of z-first must preserve installation order ahead of a-second"
        );
        (env, cid)
    })
    .await;
}
