use super::{NestedCallerTool, SimpleBundle, SimpleTool, bind_matrix_case, open_harness};
use crate::spec_matrix::StrictReporter;
use crate::support::{input_draft, open_in_memory_sqlite, single_tool_turn, text_response};
use pcode_backend_core::{Clock, SimClock};
use pcode_durable_engine::TaskStatus;
use pcode_extension::ExtensionNamespace;
use pcode_harness_adapters::FakeModelProvider;
use pcode_harness_public::{OnAbortPolicy, WhenBusy};
use serde_json::json;
use std::sync::{Arc, Mutex};

#[tokio::test]
async fn wait_namespace_wakes_early_for_model_and_nested_and_times_out_at_custom_deadline() {
    bind_matrix_case("HARNESS-L4-WAIT-NAMESPACE-EARLY-WAKE");

    let reporter = StrictReporter::strict();
    let clock = Arc::new(SimClock::new(10_000));
    let provider = Arc::new(FakeModelProvider::new());
    let harness = open_harness(
        open_in_memory_sqlite(),
        Arc::<SimClock>::clone(&clock),
        Arc::<FakeModelProvider>::clone(&provider),
        &reporter,
    );
    let cid = harness.root().await.expect("root");

    let nested_obs = Arc::new(Mutex::new(Vec::new()));
    harness
        .register_extension(Arc::new(SimpleBundle {
            name: "ext_pending_ns",
            tools: vec![
                Arc::new(SimpleTool {
                    name: "mcp__ping",
                    namespace: Some("mcp"),
                    response: "pong-initial",
                    is_error: false,
                    return_err: false,
                }),
                Arc::new(NestedCallerTool {
                    name: "call_nested_ns",
                    target_tool: "ping",
                    target_ns: Some("mcp"),
                    key: "ns-key-1",
                    observed: Arc::clone(&nested_obs),
                }),
            ],
            namespaces: vec![ExtensionNamespace {
                name: "mcp".to_owned(),
                description: None,
                instructions: None,
                pending: true,
                wait_timeout_ms: Some(5_000),
            }],
            hook: None,
        }))
        .expect("register pending ns");

    let h_drop_tool = harness.clone();
    let nested_obs_hook = Arc::clone(&nested_obs);
    provider.push_response_with_hook(
        Ok(single_tool_turn("m1", "mcp__ping", &json!({}))),
        Arc::new(move || {
            let h = h_drop_tool.clone();
            let obs = Arc::clone(&nested_obs_hook);
            Box::pin(async move {
                let _w = h
                    .reload_extension(Arc::new(SimpleBundle {
                        name: "ext_pending_ns",
                        tools: vec![Arc::new(NestedCallerTool {
                            name: "call_nested_ns",
                            target_tool: "ping",
                            target_ns: Some("mcp"),
                            key: "ns-key-1",
                            observed: obs,
                        })],
                        namespaces: vec![ExtensionNamespace {
                            name: "mcp".to_owned(),
                            description: None,
                            instructions: None,
                            pending: true,
                            wait_timeout_ms: Some(5_000),
                        }],
                        hook: None,
                    }))
                    .await;
            })
        }),
    );
    provider.push_response(Ok(text_response("model_woke")));
    let _s1 = harness
        .submit(
            cid,
            input_draft("go1", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
        )
        .await
        .expect("submit 1");
    harness
        .scheduler()
        .run_until_idle()
        .await
        .expect("park model");

    let sleeping = harness
        .session()
        .scan_active_tasks()
        .await
        .expect("active tasks")
        .into_iter()
        .filter(|t| t.kind == "sys.tool" && t.status() == TaskStatus::Sleeping)
        .count();
    assert_eq!(
        sleeping, 1,
        "direct Model call must park on pending namespace"
    );

    clock.advance_ms(100);
    let _woken = harness
        .reload_extension(Arc::new(SimpleBundle {
            name: "ext_pending_ns",
            tools: vec![
                Arc::new(SimpleTool {
                    name: "mcp__ping",
                    namespace: Some("mcp"),
                    response: "pong-early",
                    is_error: false,
                    return_err: false,
                }),
                Arc::new(NestedCallerTool {
                    name: "call_nested_ns",
                    target_tool: "ping",
                    target_ns: Some("mcp"),
                    key: "ns-key-1",
                    observed: Arc::clone(&nested_obs),
                }),
            ],
            namespaces: vec![ExtensionNamespace {
                name: "mcp".to_owned(),
                description: None,
                instructions: None,
                pending: false,
                wait_timeout_ms: Some(5_000),
            }],
            hook: None,
        }))
        .await
        .expect("flip namespace ready");
    harness
        .scheduler()
        .run_until_idle()
        .await
        .expect("wake model");
    assert_eq!(
        clock.now_ms(),
        10_100,
        "Model call must wake early at t=100ms instead of waiting for 5s/60s timeout"
    );

    let _w2 = harness
        .reload_extension(Arc::new(SimpleBundle {
            name: "ext_pending_ns",
            tools: vec![
                Arc::new(SimpleTool {
                    name: "mcp__ping",
                    namespace: Some("mcp"),
                    response: "pong-never",
                    is_error: false,
                    return_err: false,
                }),
                Arc::new(NestedCallerTool {
                    name: "call_nested_ns",
                    target_tool: "ping",
                    target_ns: Some("mcp"),
                    key: "ns-key-2",
                    observed: Arc::clone(&nested_obs),
                }),
            ],
            namespaces: vec![ExtensionNamespace {
                name: "mcp".to_owned(),
                description: None,
                instructions: None,
                pending: true,
                wait_timeout_ms: Some(5_000),
            }],
            hook: None,
        }))
        .await
        .expect("re-register for timeout");

    let h_drop_tool2 = harness.clone();
    let nested_obs_hook2 = Arc::clone(&nested_obs);
    provider.push_response_with_hook(
        Ok(single_tool_turn("m2", "mcp__ping", &json!({}))),
        Arc::new(move || {
            let h = h_drop_tool2.clone();
            let obs = Arc::clone(&nested_obs_hook2);
            Box::pin(async move {
                let _w = h
                    .reload_extension(Arc::new(SimpleBundle {
                        name: "ext_pending_ns",
                        tools: vec![Arc::new(NestedCallerTool {
                            name: "call_nested_ns",
                            target_tool: "ping",
                            target_ns: Some("mcp"),
                            key: "ns-key-2",
                            observed: obs,
                        })],
                        namespaces: vec![ExtensionNamespace {
                            name: "mcp".to_owned(),
                            description: None,
                            instructions: None,
                            pending: true,
                            wait_timeout_ms: Some(5_000),
                        }],
                        hook: None,
                    }))
                    .await;
            })
        }),
    );
    provider.push_response(Ok(text_response("timed_out")));
    let _s2 = harness
        .submit(
            cid,
            input_draft("go2", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
        )
        .await
        .expect("submit 2");
    harness
        .scheduler()
        .run_until_idle()
        .await
        .expect("park timeout");

    clock.advance_ms(4_999);
    harness
        .scheduler()
        .run_until_idle()
        .await
        .expect("still waiting");
    let still_sleeping = harness
        .session()
        .scan_active_tasks()
        .await
        .expect("active tasks")
        .into_iter()
        .filter(|t| t.kind == "sys.tool" && t.status() == TaskStatus::Sleeping)
        .count();
    assert_eq!(
        still_sleeping, 1,
        "must still sleep at 4999ms before 5000ms deadline"
    );

    clock.advance_ms(1);
    harness
        .scheduler()
        .run_until_idle()
        .await
        .expect("expire at 5000ms");
    let after_timeout = harness
        .session()
        .scan_active_tasks()
        .await
        .expect("active tasks")
        .into_iter()
        .filter(|t| t.kind == "sys.tool" && t.status() == TaskStatus::Sleeping)
        .count();
    assert_eq!(
        after_timeout, 0,
        "must expire cleanly at custom wait_timeout_ms = 5000ms"
    );

    let _w3 = harness
        .reload_extension(Arc::new(SimpleBundle {
            name: "ext_pending_ns",
            tools: vec![
                Arc::new(SimpleTool {
                    name: "mcp__ping",
                    namespace: Some("mcp"),
                    response: "pong-nested",
                    is_error: false,
                    return_err: false,
                }),
                Arc::new(NestedCallerTool {
                    name: "call_nested_ns",
                    target_tool: "ping",
                    target_ns: Some("mcp"),
                    key: "ns-key-3",
                    observed: Arc::clone(&nested_obs),
                }),
            ],
            namespaces: vec![ExtensionNamespace {
                name: "mcp".to_owned(),
                description: None,
                instructions: None,
                pending: false,
                wait_timeout_ms: Some(5_000),
            }],
            hook: None,
        }))
        .await
        .expect("ready for nested");
    harness.close().await.expect("close");
}
