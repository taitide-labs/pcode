use super::{
    CancelObserverHook, NoopHook, PhaseHookBundle, RecordingTool, bind_matrix_case,
    open_harness_with_reporter,
};
use crate::spec_matrix::StrictReporter;
use crate::support::{input_draft, single_tool_turn, text_response};
use pcode_contracts_core::SignalKey;
use pcode_harness_public::{OnAbortPolicy, WhenBusy};
use serde_json::json;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;

#[tokio::test]
async fn hot_reload_replacing_parked_tool_calls_original_pinned_cancel_and_live_cancel_token() {
    bind_matrix_case("HARNESS-L4-HOT-RELOAD-ABORT-AND-CANCEL");

    let reporter = StrictReporter::strict();
    let (harness, provider, _clock) = open_harness_with_reporter(&reporter);
    let cid = harness.root().await.expect("root conv");

    let v1_entered = Arc::new(Notify::new());
    let v1_cancel = Arc::new(AtomicUsize::new(0));
    let v2_cancel = Arc::new(AtomicUsize::new(0));
    let park_sig = SignalKey::new("ext.hold", "h1").expect("sig");

    harness
        .register_extension(Arc::new(PhaseHookBundle {
            name: "ext_replaceable",
            mandatory: false,
            tools: vec![Arc::new(RecordingTool {
                name: "long_tool",
                deferred: false,
                seen_args: Arc::new(Mutex::new(Vec::new())),
                cancel_hits: Arc::clone(&v1_cancel),
                park_on_first: Some((Arc::clone(&v1_entered), park_sig)),
            })],
            hook: Arc::new(NoopHook {
                hits: Arc::new(AtomicUsize::new(0)),
            }),
        }))
        .expect("register v1");

    provider.push_response(Ok(single_tool_turn("c1", "long_tool", &json!({}))));
    let _s = harness
        .submit(
            cid,
            input_draft("go", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
        )
        .await
        .expect("submit");
    harness.scheduler().run_until_idle().await.expect("park");

    let _w = harness
        .reload_extension(Arc::new(PhaseHookBundle {
            name: "ext_replaceable",
            mandatory: false,
            tools: vec![Arc::new(RecordingTool {
                name: "long_tool",
                deferred: false,
                seen_args: Arc::new(Mutex::new(Vec::new())),
                cancel_hits: Arc::clone(&v2_cancel),
                park_on_first: None,
            })],
            hook: Arc::new(NoopHook {
                hits: Arc::new(AtomicUsize::new(0)),
            }),
        }))
        .await
        .expect("replace tool with v2");

    harness
        .abort_conversation(cid, pcode_contracts_core::AbortScope::ForegroundOnly)
        .await
        .expect("abort");
    harness
        .scheduler()
        .run_until_idle()
        .await
        .expect("drain abort");

    assert_eq!(
        v1_cancel.load(Ordering::SeqCst),
        1,
        "aborting a parked tool replaced by hot-reload MUST invoke original pinned v1 cancel()"
    );
    assert_eq!(
        v2_cancel.load(Ordering::SeqCst),
        0,
        "aborting a parked tool must NOT invoke the replacement v2 cancel()"
    );
    harness.close().await.expect("close");
}

#[tokio::test]
async fn before_provider_request_observes_live_cancel_token_on_abort() {
    bind_matrix_case("HARNESS-L4-HOT-RELOAD-ABORT-AND-CANCEL");

    let reporter = StrictReporter::strict();
    let (harness, provider, _clock) = open_harness_with_reporter(&reporter);
    let cid = harness.root().await.expect("root conv");

    let entered = Arc::new(Notify::new());
    let captured_token = Arc::new(Mutex::new(None));
    harness
        .register_extension(Arc::new(PhaseHookBundle {
            name: "ext_cancel_obs",
            mandatory: false,
            tools: Vec::new(),
            hook: Arc::new(CancelObserverHook {
                entered: Arc::clone(&entered),
                captured_token: Arc::clone(&captured_token),
            }),
        }))
        .expect("register cancel obs");

    provider.push_response(Ok(text_response("never")));
    let _s2 = harness
        .submit(
            cid,
            input_draft("go2", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
        )
        .await
        .expect("submit 2");
    harness.resume().expect("resume");
    entered.notified().await;
    let token = captured_token
        .lock()
        .expect("lock token")
        .clone()
        .expect("before_provider_request must capture live cancel_token");
    assert!(
        !token.is_cancelled(),
        "captured cancel_token must start uncancelled"
    );
    harness
        .abort_conversation(cid, pcode_contracts_core::AbortScope::ForegroundOnly)
        .await
        .expect("abort gen");
    harness
        .wait_for_idle(cid)
        .await
        .expect("wait idle after abort");
    assert!(
        token.is_cancelled(),
        "before_provider_request hook must receive live cancel_token (not CancelToken::never())"
    );
    harness.close().await.expect("close");
}

#[tokio::test]
async fn hot_reload_removing_parked_tool_calls_original_pinned_cancel() {
    bind_matrix_case("HARNESS-L4-HOT-RELOAD-ABORT-AND-CANCEL");

    let reporter = StrictReporter::strict();
    let (harness, provider, _clock) = open_harness_with_reporter(&reporter);
    let cid = harness.root().await.expect("root conv");

    let v1_entered = Arc::new(Notify::new());
    let v1_cancel = Arc::new(AtomicUsize::new(0));
    let park_sig = SignalKey::new("ext.hold_rem", "h1").expect("sig");

    harness
        .register_extension(Arc::new(PhaseHookBundle {
            name: "ext_removable",
            mandatory: false,
            tools: vec![Arc::new(RecordingTool {
                name: "park_then_remove",
                deferred: false,
                seen_args: Arc::new(Mutex::new(Vec::new())),
                cancel_hits: Arc::clone(&v1_cancel),
                park_on_first: Some((Arc::clone(&v1_entered), park_sig)),
            })],
            hook: Arc::new(NoopHook {
                hits: Arc::new(AtomicUsize::new(0)),
            }),
        }))
        .expect("register removable tool");

    provider.push_response(Ok(single_tool_turn("r1", "park_then_remove", &json!({}))));
    let _s = harness
        .submit(
            cid,
            input_draft("go", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
        )
        .await
        .expect("submit");
    harness.scheduler().run_until_idle().await.expect("park");

    let _w = harness
        .unregister_extension("ext_removable")
        .await
        .expect("remove tool while parked");

    harness
        .abort_conversation(cid, pcode_contracts_core::AbortScope::ForegroundOnly)
        .await
        .expect("abort");
    harness
        .scheduler()
        .run_until_idle()
        .await
        .expect("drain abort");

    assert_eq!(
        v1_cancel.load(Ordering::SeqCst),
        1,
        "aborting a parked tool removed by hot-reload must invoke original pinned cancel()"
    );
    harness.close().await.expect("close");
}
