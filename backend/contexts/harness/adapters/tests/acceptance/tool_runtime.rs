use crate::support::{TestEnv, input_draft, message_text, text_response, tool_response};
use pcode_delta::{JsonObject, JsonValue};
use pcode_durable_engine::ConversationOwnership;
use pcode_extension::{
    BeforeToolDecision, BoxFuture, ExtensionBundle, ExtensionError, ExtensionHooks,
    ExtensionMetadata, HookContext, ReplayPolicy, SignalSpec, ToolDescriptor, ToolExecutionContext,
    ToolExecutionOutput, ToolHandler, ToolHookCall,
};
use pcode_harness_domain::ToolCallBlock;
use pcode_harness_public::{HarnessSettings, OnAbortPolicy, ToolExecutionMode, WhenBusy};
use serde_json::json;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};

struct RecordingTool {
    name: String,
    order: Arc<Mutex<Vec<String>>>,
    stream_chunk: Option<String>,
}

impl ToolHandler for RecordingTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: self.name.clone(),
            description: "recording tool".to_owned(),
            parameters_schema: json!({ "type": "object" }),
            replay_policy: ReplayPolicy::Safe,
            ..ToolDescriptor::default()
        }
    }

    fn execute<'a>(
        &'a self,
        args: &'a JsonObject,
        ctx: &'a ToolExecutionContext<'a>,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        let label = args
            .get("label")
            .and_then(JsonValue::as_str)
            .unwrap_or(&self.name)
            .to_owned();
        let order = Arc::clone(&self.order);
        let chunk = self.stream_chunk.clone();
        Box::pin(async move {
            if let Some(c) = chunk {
                let _ignored = ctx.report_output(c, None).await;
                tokio::task::yield_now().await;
            }
            if let Ok(mut g) = order.lock() {
                g.push(label.clone());
            }
            Ok(ToolExecutionOutput::text(format!("ran:{label}")))
        })
    }
}

struct RecordingExt {
    order: Arc<Mutex<Vec<String>>>,
    allow_gate: Arc<AtomicBool>,
    gate_calls: Arc<AtomicUsize>,
    stream_chunk: Option<String>,
}

struct RecordingHooks {
    allow_gate: Arc<AtomicBool>,
    gate_calls: Arc<AtomicUsize>,
}

impl ExtensionHooks for RecordingHooks {
    fn before_tool<'a>(
        &'a self,
        _call: &'a ToolHookCall,
        ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<BeforeToolDecision, ExtensionError>> {
        self.gate_calls.fetch_add(1, Ordering::SeqCst);
        let allowed = self.allow_gate.load(Ordering::SeqCst);
        Box::pin(async move {
            if allowed {
                Ok(BeforeToolDecision::Allow { arguments: None })
            } else {
                let spec = SignalSpec::new("ext.gate", 1, Arc::new(|_| true), None)?;
                let key = spec.key("k")?;
                Ok(BeforeToolDecision::Sleep {
                    until: Some(ctx.now_ms().saturating_add(60_000)),
                    signals: vec![key],
                    batch: None,
                })
            }
        })
    }
}

impl ExtensionBundle for RecordingExt {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: "ext.rec".to_owned(),
            version: 1,
            mandatory: false,
        }
    }

    fn tools(&self) -> Vec<Arc<dyn ToolHandler>> {
        vec![Arc::new(RecordingTool {
            name: "step".to_owned(),
            order: Arc::clone(&self.order),
            stream_chunk: self.stream_chunk.clone(),
        })]
    }

    fn hooks(&self) -> Option<Arc<dyn ExtensionHooks>> {
        Some(Arc::new(RecordingHooks {
            allow_gate: Arc::clone(&self.allow_gate),
            gate_calls: Arc::clone(&self.gate_calls),
        }))
    }
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "end-to-end sequential tool execution and live progress watch test"
)]
async fn sequential_mode_runs_calls_in_order_and_unoffered_tool_skips_gate() {
    TestEnv::run_scenario(
        HarnessSettings {
            tool_execution_mode: ToolExecutionMode::Sequential,
            ..HarnessSettings::default()
        },
        |env| async move {
            let order = Arc::new(Mutex::new(Vec::new()));
            let allow = Arc::new(AtomicBool::new(true));
            let gate_calls = Arc::new(AtomicUsize::new(0));
            env.harness
                .register_extension(Arc::new(RecordingExt {
                    order: Arc::clone(&order),
                    allow_gate: Arc::clone(&allow),
                    gate_calls: Arc::clone(&gate_calls),
                    stream_chunk: Some("progress-chunk".to_owned()),
                }))
                .expect("register recording extension");

            let mk_call = |id: &str, name: &str, label: Option<&str>| {
                ToolCallBlock::new(
                    id,
                    name,
                    label.map_or_default(|l| {
                        JsonObject::from_iter([("label".to_owned(), json!(l))])
                    }),
                )
            };
            env.provider.push_response(Ok(tool_response(vec![
                mk_call("c1", "step", Some("first")),
                mk_call("c_ghost", "hallucinated_tool", None),
                mk_call("c2", "step", Some("second")),
            ])));
            env.provider.push_response(Ok(text_response("all done")));

            let cid = env
                .harness
                .create_conversation(ConversationOwnership::Ownerless, None)
                .await
                .expect("create conversation");
            let mut live_watch = env.harness.watch_live(cid).await.expect("watch live");
            let watcher = tokio::spawn(async move {
                let mut saw = false;
                while let Ok(frame) = live_watch.next_frame().await {
                    if let Some(arr) = frame.value.get("tools").and_then(JsonValue::as_array)
                        && arr.iter().any(|s| {
                            s.get("output").and_then(JsonValue::as_str) == Some("progress-chunk")
                        })
                    {
                        saw = true;
                        break;
                    }
                }
                saw
            });
            tokio::task::yield_now().await;

            let _ = env
                .harness
                .submit(
                    cid,
                    input_draft("go", None, WhenBusy::Steer, OnAbortPolicy::Withdraw),
                )
                .await
                .expect("submit go");
            env.harness.run_until_idle().await.expect("run until idle");

            let ran = order.lock().map_or_else(|_| Vec::new(), |g| g.clone());
            assert_eq!(
                ran,
                vec!["first".to_owned(), "second".to_owned()],
                "sequential mode must execute tools in order"
            );
            assert_eq!(
                gate_calls.load(Ordering::SeqCst),
                2,
                "unoffered tool must skip before_tool gate"
            );

            let saw_tool_output = tokio::time::timeout(std::time::Duration::from_secs(2), watcher)
                .await
                .expect("watcher completed before timeout")
                .expect("watcher task joined");
            assert!(
                saw_tool_output,
                "live watch must receive streamed tool progress output"
            );

            let ctx = env
                .harness
                .context(cid, None)
                .await
                .expect("derive context");
            assert!(
                ctx.messages.iter().any(|m| {
                    matches!(
                        m,
                        pcode_harness_domain::ModelMessage::ToolResult(res)
                            if res.tool_call_id == "c1"
                                && !res.is_error
                                && message_text(m) == "ran:first"
                    )
                }),
                "c1 tool result must match"
            );
            assert!(
                ctx.messages.iter().any(|m| {
                    matches!(
                        m,
                        pcode_harness_domain::ModelMessage::ToolResult(res)
                            if res.tool_call_id == "c_ghost"
                                && res.is_error
                                && message_text(m).contains("tool_unavailable")
                    )
                }),
                "unoffered c_ghost must record tool_unavailable error"
            );
            assert!(
                ctx.messages.iter().any(|m| {
                    matches!(
                        m,
                        pcode_harness_domain::ModelMessage::ToolResult(res)
                            if res.tool_call_id == "c2"
                                && !res.is_error
                                && message_text(m) == "ran:second"
                    )
                }),
                "c2 tool result must match"
            );
            (env, cid)
        },
    )
    .await;
}

#[tokio::test]
async fn reload_extension_wakes_gate_parked_tool_immediately() {
    TestEnv::run_scenario(HarnessSettings::default(), |env| async move {
        let order = Arc::new(Mutex::new(Vec::new()));
        let allow = Arc::new(AtomicBool::new(false));
        let gate_calls = Arc::new(AtomicUsize::new(0));
        env.harness
            .register_extension(Arc::new(RecordingExt {
                order: Arc::clone(&order),
                allow_gate: Arc::clone(&allow),
                gate_calls: Arc::clone(&gate_calls),
                stream_chunk: None,
            }))
            .expect("register recording extension");

        env.provider
            .push_response(Ok(tool_response(vec![ToolCallBlock::new(
                "c1",
                "step",
                JsonObject::new(),
            )])));
        env.provider.push_response(Ok(text_response("finished")));

        let cid = env
            .harness
            .create_conversation(ConversationOwnership::Ownerless, None)
            .await
            .expect("create conversation");
        let _ = env
            .harness
            .submit(
                cid,
                input_draft("run gated", None, WhenBusy::Steer, OnAbortPolicy::Withdraw),
            )
            .await
            .expect("submit gated");
        env.harness.run_until_idle().await.expect("run to gate");
        assert!(
            order.lock().is_ok_and(|g| g.is_empty()),
            "gated tool must not execute before approval"
        );

        allow.store(true, Ordering::SeqCst);
        let woken = env
            .harness
            .reload_extension(Arc::new(RecordingExt {
                order: Arc::clone(&order),
                allow_gate: Arc::clone(&allow),
                gate_calls: Arc::clone(&gate_calls),
                stream_chunk: None,
            }))
            .await
            .expect("reload extension");
        assert_eq!(woken, 1, "reload_extension must wake 1 gate-parked tool");
        env.harness
            .run_until_idle()
            .await
            .expect("finish after reload");
        assert_eq!(
            order.lock().map_or(0, |g| g.len()),
            1,
            "woken tool must execute once"
        );
        (env, cid)
    })
    .await;
}
