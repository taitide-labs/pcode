use super::{
    NoopHook, PhaseHookBundle, RecordingTool, bind_matrix_case, open_harness_with_reporter,
};
use crate::spec_matrix::StrictReporter;
use crate::support::{input_draft, single_tool_turn, text_response};
use pcode_contracts_core::{BoxFuture, SignalKey, SignalSpec};
use pcode_delta::JsonObject;
use pcode_durable_engine::TaskStatus;
use pcode_extension::{
    BeforeToolDecision, ExtensionBundle, ExtensionError, ExtensionHooks, ExtensionMetadata,
    HookContext, HookPhase, ReportKind, ToolCaller, ToolDescriptor, ToolExecutionContext,
    ToolExecutionOutput, ToolHandler, ToolHookCall,
};
use pcode_harness_public::{OnAbortPolicy, WhenBusy};
use serde_json::json;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

struct PolicySleepSimple {
    signal: SignalKey,
    calls: Arc<AtomicUsize>,
    saw_wake: Arc<AtomicBool>,
}

impl ExtensionHooks for PolicySleepSimple {
    fn hook_phase(&self) -> HookPhase {
        HookPhase::Policy
    }

    fn before_tool<'a>(
        &'a self,
        _call: &'a ToolHookCall,
        ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<BeforeToolDecision, ExtensionError>> {
        let n = self.calls.fetch_add(1, Ordering::SeqCst);
        if ctx.wake().is_some() {
            self.saw_wake.store(true, Ordering::SeqCst);
        }
        let sig = self.signal.clone();
        Box::pin(async move {
            if n == 0 {
                Ok(BeforeToolDecision::Sleep {
                    until: None,
                    signals: vec![sig],
                    batch: None,
                })
            } else {
                Ok(BeforeToolDecision::Allow { arguments: None })
            }
        })
    }
}

struct BlockingPolicyHook {
    called: Arc<AtomicBool>,
}

impl ExtensionHooks for BlockingPolicyHook {
    fn hook_phase(&self) -> HookPhase {
        HookPhase::Policy
    }

    fn before_tool<'a>(
        &'a self,
        _call: &'a ToolHookCall,
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<BeforeToolDecision, ExtensionError>> {
        self.called.store(true, Ordering::SeqCst);
        Box::pin(async {
            Ok(BeforeToolDecision::Block {
                reason: "dlp blocked".to_owned(),
            })
        })
    }
}

struct WakeObserveHook {
    saw_wake: Arc<AtomicBool>,
}

impl ExtensionHooks for WakeObserveHook {
    fn hook_phase(&self) -> HookPhase {
        HookPhase::Observe
    }

    fn before_tool<'a>(
        &'a self,
        _call: &'a ToolHookCall,
        ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<BeforeToolDecision, ExtensionError>> {
        if ctx.wake().is_some() {
            self.saw_wake.store(true, Ordering::SeqCst);
        }
        Box::pin(async { Ok(BeforeToolDecision::Allow { arguments: None }) })
    }
}

struct InvalidTransformHook;

impl ExtensionHooks for InvalidTransformHook {
    fn hook_phase(&self) -> HookPhase {
        HookPhase::Transform
    }

    fn before_tool<'a>(
        &'a self,
        _call: &'a ToolHookCall,
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<BeforeToolDecision, ExtensionError>> {
        let mut bad = JsonObject::new();
        bad.insert("count".to_owned(), json!("not-an-integer"));
        Box::pin(async move {
            Ok(BeforeToolDecision::Allow {
                arguments: Some(bad),
            })
        })
    }
}

struct StrictSchemaTool {
    name: &'static str,
    executed: Arc<AtomicBool>,
}

impl ToolHandler for StrictSchemaTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: self.name.to_owned(),
            description: "requires integer count".to_owned(),
            parameters_schema: json!({
                "type": "object",
                "properties": { "count": { "type": "integer" } },
                "required": ["count"]
            }),
            structured_output_schema: None,
            namespace: None,
            callers: vec![ToolCaller::Model, ToolCaller::Tools],
            deferred: false,
            replay_policy: pcode_extension::ReplayPolicy::Safe,
            execution_mode: None,
            output_limits: None,
        }
    }

    fn execute<'a>(
        &'a self,
        _arguments: &'a JsonObject,
        _ctx: &'a ToolExecutionContext<'a>,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        self.executed.store(true, Ordering::SeqCst);
        Box::pin(async { Ok(ToolExecutionOutput::text("ok")) })
    }
}

struct GateBundle {
    name: &'static str,
    tools: Vec<Arc<dyn ToolHandler>>,
    hooks: Option<Arc<dyn ExtensionHooks>>,
}

impl ExtensionBundle for GateBundle {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: self.name.to_owned(),
            version: 1,
            mandatory: false,
        }
    }

    fn tools(&self) -> Vec<Arc<dyn ToolHandler>> {
        self.tools.clone()
    }

    fn hooks(&self) -> Option<Arc<dyn ExtensionHooks>> {
        self.hooks.clone()
    }
}

#[tokio::test]
async fn hot_reload_policy_blocker_runs_wake_is_isolated_and_transform_schema_revalidated() {
    bind_matrix_case("HARNESS-L4-HOOK-PIPELINE-TOCTOU");
    bind_matrix_case("HARNESS-L4-GATE-HOT-RELOAD-AND-TRANSFORM-SCHEMA");

    let reporter = StrictReporter::allowing(|r| r.kind == ReportKind::ExtensionError);
    let (harness, provider, _clock) = open_harness_with_reporter(&reporter);
    let cid = harness.root().await.expect("root");

    let sig = SignalKey::new("ext.approve", "s1").expect("sig");
    let sig_spec = SignalSpec::new("ext.approve", 1, Arc::new(|_| true), None).expect("spec");
    let policy_calls = Arc::new(AtomicUsize::new(0));
    let policy_saw_wake = Arc::new(AtomicBool::new(false));
    let observe_saw_wake = Arc::new(AtomicBool::new(false));
    let blocker_called = Arc::new(AtomicBool::new(false));
    let tool_args = Arc::new(Mutex::new(Vec::new()));

    harness
        .register_extension(Arc::new(GateBundle {
            name: "ext_base",
            tools: vec![Arc::new(RecordingTool {
                name: "rm_rf",
                deferred: false,
                seen_args: Arc::clone(&tool_args),
                cancel_hits: Arc::new(AtomicUsize::new(0)),
                park_on_first: None,
            })],
            hooks: None,
        }))
        .expect("register base");
    harness
        .register_extension(Arc::new(GateBundle {
            name: "ext_approve",
            tools: Vec::new(),
            hooks: Some(Arc::new(PolicySleepSimple {
                signal: sig,
                calls: Arc::clone(&policy_calls),
                saw_wake: Arc::clone(&policy_saw_wake),
            })),
        }))
        .expect("register approve");
    harness
        .register_extension(Arc::new(GateBundle {
            name: "ext_observe_wake",
            tools: Vec::new(),
            hooks: Some(Arc::new(WakeObserveHook {
                saw_wake: Arc::clone(&observe_saw_wake),
            })),
        }))
        .expect("register observe");

    provider.push_response(Ok(single_tool_turn("t1", "rm_rf", &json!({}))));
    provider.push_response(Ok(text_response("done1")));
    let _s1 = harness
        .submit(
            cid,
            input_draft("run", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
        )
        .await
        .expect("submit 1");
    harness.scheduler().run_until_idle().await.expect("park");

    let tasks = harness.session().scan_all_tasks().await.expect("scan");
    let sleep_tid = tasks
        .iter()
        .find(|t| t.kind == "sys.tool" && t.status() == TaskStatus::Sleeping)
        .expect("sleeping tool")
        .id;
    let _w = harness
        .reload_extension(Arc::new(GateBundle {
            name: "ext_dlp_blocker",
            tools: Vec::new(),
            hooks: Some(Arc::new(BlockingPolicyHook {
                called: Arc::clone(&blocker_called),
            })),
        }))
        .await
        .expect("hot reload blocker");
    let _d = harness
        .scheduler()
        .deliver_signal(sleep_tid, &sig_spec, "s1", json!({ "ok": true }))
        .await
        .expect("signal");
    harness.scheduler().run_until_idle().await.expect("resume");

    assert!(
        blocker_called.load(Ordering::SeqCst),
        "hot-reloaded Policy blocker MUST execute on resume"
    );
    assert!(
        tool_args.lock().expect("lock args").is_empty(),
        "blocked tool must NOT execute after hot-reloaded blocker"
    );
    assert!(
        !observe_saw_wake.load(Ordering::SeqCst),
        "subsequent Observe hook must NOT receive wake from sleeping Policy hook"
    );

    let strict_executed = Arc::new(AtomicBool::new(false));
    let _w2 = harness
        .unregister_extension("ext_dlp_blocker")
        .await
        .expect("unreg blocker");
    let _w3 = harness
        .unregister_extension("ext_approve")
        .await
        .expect("unreg approve");
    harness
        .register_extension(Arc::new(PhaseHookBundle {
            name: "ext_bad_transform",
            mandatory: false,
            tools: vec![Arc::new(StrictSchemaTool {
                name: "strict_tool",
                executed: Arc::clone(&strict_executed),
            })],
            hook: Arc::new(InvalidTransformHook),
        }))
        .expect("register bad transform");
    harness
        .register_extension(Arc::new(GateBundle {
            name: "ext_noop",
            tools: Vec::new(),
            hooks: Some(Arc::new(NoopHook {
                hits: Arc::new(AtomicUsize::new(0)),
            })),
        }))
        .expect("register noop");
    provider.push_response(Ok(single_tool_turn(
        "t2",
        "strict_tool",
        &json!({ "count": 1 }),
    )));
    provider.push_response(Ok(text_response("done2")));
    let _s2 = harness
        .submit(
            cid,
            input_draft("run2", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
        )
        .await
        .expect("submit 2");
    harness.scheduler().run_until_idle().await.expect("run 2");

    assert!(
        !strict_executed.load(Ordering::SeqCst),
        "Transform producing schema-invalid arguments must fail closed"
    );
    harness.close().await.expect("close");
}
