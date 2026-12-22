use crate::support::{TestEnv, input_draft, text_response, tool_response};
use pcode_delta::{JsonObject, JsonValue};
use pcode_durable_engine::ConversationOwnership;
use pcode_extension::{
    BeforeToolDecision, BoxFuture, ExtensionBundle, ExtensionError, ExtensionHooks,
    ExtensionMetadata, HookContext, ReplayPolicy, SignalSpec, ToolControl, ToolDescriptor,
    ToolExecutionContext, ToolExecutionOutput, ToolHandler,
};
use pcode_harness_domain::ModelToolCall;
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
        ctx: &'a dyn ToolExecutionContext,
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
                let _ignored = ctx.report_output(c).await;
                tokio::task::yield_now().await;
            }
            if let Ok(mut g) = order.lock() {
                g.push(label.clone());
            }
            Ok(ToolExecutionOutput::Result {
                content: format!("ran:{label}"),
                details: None,
                is_error: false,
                control: ToolControl::default(),
            })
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
        _tool_name: &'a str,
        _args: &'a JsonObject,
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

            let mk_call = |id: &str, name: &str, label: Option<&str>| ModelToolCall {
                id: id.to_owned(),
                name: name.to_owned(),
                arguments: label
                    .map_or_default(|l| JsonObject::from_iter([("label".to_owned(), json!(l))])),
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
            assert_eq!(ran, vec!["first".to_owned(), "second".to_owned()]);
            assert_eq!(gate_calls.load(Ordering::SeqCst), 2);

            let saw_tool_output = tokio::time::timeout(std::time::Duration::from_secs(2), watcher)
                .await
                .expect("watcher completed before timeout")
                .expect("watcher task joined");
            assert!(saw_tool_output);

            let ctx = env
                .harness
                .context(cid, None)
                .await
                .expect("derive context");
            assert!(ctx.messages.iter().any(|m| {
                m.get("toolCallId").and_then(JsonValue::as_str) == Some("c1")
                    && m.get("content").and_then(JsonValue::as_str) == Some("ran:first")
                    && m.get("isError").and_then(JsonValue::as_bool) == Some(false)
            }));
            assert!(ctx.messages.iter().any(|m| {
                m.get("toolCallId").and_then(JsonValue::as_str) == Some("c_ghost")
                    && m.get("content")
                        .and_then(JsonValue::as_str)
                        .is_some_and(|s| s.contains("tool_unavailable"))
                    && m.get("isError").and_then(JsonValue::as_bool) == Some(true)
            }));
            assert!(ctx.messages.iter().any(|m| {
                m.get("toolCallId").and_then(JsonValue::as_str) == Some("c2")
                    && m.get("content").and_then(JsonValue::as_str) == Some("ran:second")
                    && m.get("isError").and_then(JsonValue::as_bool) == Some(false)
            }));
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
            .push_response(Ok(tool_response(vec![ModelToolCall {
                id: "c1".to_owned(),
                name: "step".to_owned(),
                arguments: JsonObject::new(),
            }])));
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
        assert!(order.lock().is_ok_and(|g| g.is_empty()));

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
        assert_eq!(woken, 1);
        env.harness
            .run_until_idle()
            .await
            .expect("finish after reload");
        assert_eq!(order.lock().map_or(0, |g| g.len()), 1);
        (env, cid)
    })
    .await;
}
