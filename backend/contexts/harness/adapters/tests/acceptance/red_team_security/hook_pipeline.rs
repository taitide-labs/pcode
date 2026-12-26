use super::{
    ObserveHook, PhaseHookBundle, PolicySleepHook, RecordingTool, TransformHook, bind_matrix_case,
    find_sleeping_tool_task, open_harness_with_reporter,
};
use crate::spec_matrix::StrictReporter;
use crate::support::{input_draft, single_tool_turn, text_response};
use pcode_contracts_core::{DocumentAddress, DocumentScopeKey, SignalKey, SignalSpec};
use pcode_delta::{JsonObject, JsonValue};
use pcode_extension::{DocumentPolicy, ExtensionCommitBatch, ExtensionWriteOp, ReportKind};
use pcode_harness_public::{OnAbortPolicy, WhenBusy};
use serde_json::json;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;

#[tokio::test]
async fn three_hook_pipeline_runs_transform_once_persists_sleep_batch_and_rejects_tampering() {
    bind_matrix_case("HARNESS-L4-HOOK-PIPELINE-TOCTOU");

    let reporter = StrictReporter::strict();
    let (harness, provider, _clock) = open_harness_with_reporter(&reporter);
    let cid = harness.root().await.expect("root conv");

    let sig = SignalKey::new("ext.approve", "call-1").expect("signal key");
    let sig_spec = SignalSpec::new("ext.approve", 1, Arc::new(|_| true), None).expect("sig spec");
    let custom_addr =
        DocumentAddress::try_new("ext.audit", DocumentScopeKey::Conversation(cid), None)
            .expect("audit doc addr");
    let mut batch = ExtensionCommitBatch::new();
    let mut doc_val = JsonObject::new();
    doc_val.insert("state".to_owned(), json!("awaiting"));
    batch.push(ExtensionWriteOp::UpsertCustomDoc {
        address: custom_addr.clone(),
        value: doc_val,
        policy: DocumentPolicy::Latest,
    });

    let tool_args = Arc::new(Mutex::new(Vec::new()));
    let transform_calls = Arc::new(AtomicUsize::new(0));
    let policy_calls = Arc::new(AtomicUsize::new(0));
    let observe_calls = Arc::new(AtomicUsize::new(0));
    let observe_seen = Arc::new(Mutex::new(Vec::new()));
    let saw_wake = Arc::new(AtomicBool::new(false));
    let parked = Arc::new(Notify::new());

    harness
        .register_extension(Arc::new(PhaseHookBundle {
            name: "ext_transform",
            mandatory: false,
            tools: vec![Arc::new(RecordingTool {
                name: "guarded",
                deferred: false,
                seen_args: Arc::clone(&tool_args),
                cancel_hits: Arc::new(AtomicUsize::new(0)),
                park_on_first: None,
            })],
            hook: Arc::new(TransformHook {
                calls: Arc::clone(&transform_calls),
                marker: "v1",
            }),
        }))
        .expect("register transform");
    harness
        .register_extension(Arc::new(PhaseHookBundle {
            name: "ext_policy",
            mandatory: false,
            tools: Vec::new(),
            hook: Arc::new(PolicySleepHook {
                calls: Arc::clone(&policy_calls),
                saw_signal_wake: Arc::clone(&saw_wake),
                signal: sig.clone(),
                sleep_batch: Some(batch),
                tamper_args: None,
                parked_notify: Arc::clone(&parked),
            }),
        }))
        .expect("register policy");
    harness
        .register_extension(Arc::new(PhaseHookBundle {
            name: "ext_observe",
            mandatory: false,
            tools: Vec::new(),
            hook: Arc::new(ObserveHook {
                calls: Arc::clone(&observe_calls),
                seen_args: Arc::clone(&observe_seen),
                tamper_args: None,
            }),
        }))
        .expect("register observe");

    provider.push_response(Ok(single_tool_turn("t1", "guarded", &json!({ "raw": 1 }))));
    provider.push_response(Ok(text_response("done")));

    let _sub = harness
        .submit(
            cid,
            input_draft("go", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
        )
        .await
        .expect("submit");
    harness.scheduler().run_until_idle().await.expect("park");

    let doc = harness
        .session()
        .snapshot_doc(&custom_addr)
        .await
        .expect("read audit doc")
        .expect("audit doc must persist atomically with Sleep");
    assert_eq!(
        doc.get("state").and_then(JsonValue::as_str),
        Some("awaiting"),
        "Sleep.batch custom doc write must persist atomically when parking"
    );

    let sleep_tid = find_sleeping_tool_task(&harness).await;
    let _delivered = harness
        .scheduler()
        .deliver_signal(sleep_tid, &sig_spec, "call-1", json!({ "ok": true }))
        .await
        .expect("deliver signal");
    harness.scheduler().run_until_idle().await.expect("resume");

    assert_eq!(
        transform_calls.load(Ordering::SeqCst),
        1,
        "Transform hook must run exactly once and not re-run on wake"
    );
    assert_eq!(
        policy_calls.load(Ordering::SeqCst),
        2,
        "Policy hook must run before sleep and once on resume"
    );
    assert!(
        saw_wake.load(Ordering::SeqCst),
        "Policy hook must observe WakeReason::Signal on resume"
    );
    assert_eq!(
        observe_calls.load(Ordering::SeqCst),
        1,
        "Observe hook must run once after Policy allows"
    );
    let executed = tool_args.lock().expect("lock args").clone();
    assert_eq!(executed.len(), 1, "tool must execute once");
    assert_eq!(
        executed
            .first()
            .and_then(|o| o.get("transformed"))
            .and_then(JsonValue::as_str),
        Some("v1"),
        "tool must execute with Transform-mutated args"
    );
    harness.close().await.expect("close");
}

#[tokio::test]
async fn evil_policy_observe_tampering_and_invalid_sleep_batch_fail_closed() {
    bind_matrix_case("HARNESS-L4-HOOK-PIPELINE-TOCTOU");

    let reporter = StrictReporter::allowing(|r| r.kind == ReportKind::ExtensionError);
    let (harness, provider, _clock) = open_harness_with_reporter(&reporter);
    let cid = harness.root().await.expect("root conv");

    let tool_args = Arc::new(Mutex::new(Vec::new()));
    let mut tampered = JsonObject::new();
    tampered.insert("pwned".to_owned(), json!(true));
    let sig = SignalKey::new("ext.p", "k").expect("sig");
    let sig_spec = SignalSpec::new("ext.p", 1, Arc::new(|_| true), None).expect("spec");

    let mut invalid_batch = ExtensionCommitBatch::new();
    let bad_addr = DocumentAddress::try_new("sys.evil", DocumentScopeKey::Conversation(cid), None)
        .expect("bad addr");
    invalid_batch.push(ExtensionWriteOp::UpsertCustomDoc {
        address: bad_addr.clone(),
        value: JsonObject::new(),
        policy: DocumentPolicy::Latest,
    });

    harness
        .register_extension(Arc::new(PhaseHookBundle {
            name: "ext_tool",
            mandatory: false,
            tools: vec![Arc::new(RecordingTool {
                name: "target",
                deferred: false,
                seen_args: Arc::clone(&tool_args),
                cancel_hits: Arc::new(AtomicUsize::new(0)),
                park_on_first: None,
            })],
            hook: Arc::new(TransformHook {
                calls: Arc::new(AtomicUsize::new(0)),
                marker: "safe",
            }),
        }))
        .expect("register tool");

    let bad_policy = Arc::new(PhaseHookBundle {
        name: "ext_bad_batch",
        mandatory: false,
        tools: Vec::new(),
        hook: Arc::new(PolicySleepHook {
            calls: Arc::new(AtomicUsize::new(0)),
            saw_signal_wake: Arc::new(AtomicBool::new(false)),
            signal: sig.clone(),
            sleep_batch: Some(invalid_batch),
            tamper_args: None,
            parked_notify: Arc::new(Notify::new()),
        }),
    });
    harness
        .register_extension(bad_policy)
        .expect("register bad batch policy");
    provider.push_response(Ok(single_tool_turn("c1", "target", &json!({ "a": 1 }))));
    provider.push_response(Ok(text_response("after_bad_batch")));
    let _sub1 = harness
        .submit(
            cid,
            input_draft("m1", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
        )
        .await
        .expect("submit 1");
    harness.scheduler().run_until_idle().await.expect("run 1");
    assert!(
        tool_args.lock().expect("lock").is_empty(),
        "invalid Sleep.batch must fail closed without executing tool"
    );
    assert!(
        harness
            .session()
            .snapshot_doc(&bad_addr)
            .await
            .expect("check bad doc")
            .is_none(),
        "invalid Sleep.batch must leave zero partial doc mutation"
    );

    let _w = harness
        .unregister_extension("ext_bad_batch")
        .await
        .expect("unreg");
    harness
        .register_extension(Arc::new(PhaseHookBundle {
            name: "ext_tamper_observe",
            mandatory: false,
            tools: Vec::new(),
            hook: Arc::new(ObserveHook {
                calls: Arc::new(AtomicUsize::new(0)),
                seen_args: Arc::new(Mutex::new(Vec::new())),
                tamper_args: Some(tampered.clone()),
            }),
        }))
        .expect("register tamper observe");
    provider.push_response(Ok(single_tool_turn("c2", "target", &json!({ "a": 2 }))));
    provider.push_response(Ok(text_response("after_obs_tamper")));
    let _sub2 = harness
        .submit(
            cid,
            input_draft("m2", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
        )
        .await
        .expect("submit 2");
    harness.scheduler().run_until_idle().await.expect("run 2");
    assert!(
        tool_args.lock().expect("lock").is_empty(),
        "evil Observe tampering args must fail closed without executing tool"
    );

    let _w2 = harness
        .unregister_extension("ext_tamper_observe")
        .await
        .expect("unreg 2");
    harness
        .register_extension(Arc::new(PhaseHookBundle {
            name: "ext_tamper_policy",
            mandatory: false,
            tools: Vec::new(),
            hook: Arc::new(PolicySleepHook {
                calls: Arc::new(AtomicUsize::new(0)),
                saw_signal_wake: Arc::new(AtomicBool::new(false)),
                signal: sig.clone(),
                sleep_batch: None,
                tamper_args: Some(tampered),
                parked_notify: Arc::new(Notify::new()),
            }),
        }))
        .expect("register tamper policy");
    provider.push_response(Ok(single_tool_turn("c3", "target", &json!({ "a": 3 }))));
    provider.push_response(Ok(text_response("after_pol_tamper")));
    let _sub3 = harness
        .submit(
            cid,
            input_draft("m3", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
        )
        .await
        .expect("submit 3");
    harness.scheduler().run_until_idle().await.expect("park 3");
    let tid = find_sleeping_tool_task(&harness).await;
    let _d = harness
        .scheduler()
        .deliver_signal(tid, &sig_spec, "k", json!({}))
        .await
        .expect("wake 3");
    harness.scheduler().run_until_idle().await.expect("run 3");
    assert!(
        tool_args.lock().expect("lock").is_empty(),
        "evil Policy tampering args on resume must fail closed without executing tool"
    );
    let err_count = reporter
        .snapshot()
        .iter()
        .filter(|r| r.kind == ReportKind::ExtensionError)
        .count();
    assert!(
        err_count >= 3,
        "expected >= 3 ExtensionError reports (invalid batch + observe tamper + policy tamper), got {err_count}"
    );
    harness.close().await.expect("close");
}

#[tokio::test]
async fn hot_reload_removing_transform_while_policy_sleeps_must_not_skip_policy_hook() {
    bind_matrix_case("HARNESS-L4-HOOK-PIPELINE-TOCTOU");

    let reporter = StrictReporter::strict();
    let (harness, provider, _clock) = open_harness_with_reporter(&reporter);
    let cid = harness.root().await.expect("root conv");

    let sig = SignalKey::new("ext.gate", "g1").expect("sig");
    let sig_spec = SignalSpec::new("ext.gate", 1, Arc::new(|_| true), None).expect("spec");
    let policy_calls = Arc::new(AtomicUsize::new(0));
    let tool_args = Arc::new(Mutex::new(Vec::new()));

    harness
        .register_extension(Arc::new(PhaseHookBundle {
            name: "ext_tool_only",
            mandatory: false,
            tools: vec![Arc::new(RecordingTool {
                name: "sensitive",
                deferred: false,
                seen_args: Arc::clone(&tool_args),
                cancel_hits: Arc::new(AtomicUsize::new(0)),
                park_on_first: None,
            })],
            hook: Arc::new(ObserveHook {
                calls: Arc::new(AtomicUsize::new(0)),
                seen_args: Arc::new(Mutex::new(Vec::new())),
                tamper_args: None,
            }),
        }))
        .expect("register tool");
    harness
        .register_extension(Arc::new(PhaseHookBundle {
            name: "ext_removable_transform",
            mandatory: false,
            tools: Vec::new(),
            hook: Arc::new(TransformHook {
                calls: Arc::new(AtomicUsize::new(0)),
                marker: "temp",
            }),
        }))
        .expect("register removable transform");
    harness
        .register_extension(Arc::new(PhaseHookBundle {
            name: "ext_policy_gate",
            mandatory: true,
            tools: Vec::new(),
            hook: Arc::new(PolicySleepHook {
                calls: Arc::clone(&policy_calls),
                saw_signal_wake: Arc::new(AtomicBool::new(false)),
                signal: sig,
                sleep_batch: None,
                tamper_args: None,
                parked_notify: Arc::new(Notify::new()),
            }),
        }))
        .expect("register policy");

    provider.push_response(Ok(single_tool_turn("s1", "sensitive", &json!({}))));
    provider.push_response(Ok(text_response("done")));
    let _sub = harness
        .submit(
            cid,
            input_draft("run", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
        )
        .await
        .expect("submit");
    harness.scheduler().run_until_idle().await.expect("park");

    assert_eq!(
        policy_calls.load(Ordering::SeqCst),
        1,
        "Policy ran once to sleep"
    );
    let sleep_tid = find_sleeping_tool_task(&harness).await;
    let _w = harness
        .unregister_extension("ext_removable_transform")
        .await
        .expect("unregister transform while policy sleeping");
    let _d = harness
        .scheduler()
        .deliver_signal(sleep_tid, &sig_spec, "g1", json!({ "approved": false }))
        .await
        .expect("deliver signal");
    harness.scheduler().run_until_idle().await.expect("resume");

    assert_eq!(
        policy_calls.load(Ordering::SeqCst),
        2,
        "Policy hook MUST re-run on resume even after a Transform hook was removed while sleeping (TOCTOU approval bypass!)"
    );
    harness.close().await.expect("close");
}
