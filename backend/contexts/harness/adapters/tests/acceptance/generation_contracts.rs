use crate::support::{
    TestEnv, assert_harness_invariants, input_draft, read_live_state, read_provider_state,
    single_tool_turn, text_response,
};
use crate::tool_contracts::{ConfigurableTool, SingleToolBundle, ToolMode, safe_echo_bundle};
use pcode_backend_core::SimClock;
use pcode_delta::JsonValue;
use pcode_durable_engine::{
    ConversationOwnership, Storage, SubmissionStatus, TaskEnvelopeData, TaskEnvelopeState,
    TaskOutcome, TaskStatus,
};
use pcode_extension::{
    BoxFuture, ExtensionError, ExtensionHooks, HookContext, RunEndSummary, ToolDescriptor,
};
use pcode_harness_adapters::{FakeModelProvider, Harness, HarnessHostOptions, SqliteStorage};
use pcode_harness_features::{DeferredPollOutcome, ModelProviderError, ModelResponse, ModelUsage};
use pcode_harness_public::{
    AgentState, CompactionReason, CompactionSettings, HarnessSettings, OnAbortPolicy, WhenBusy,
};
use serde_json::json;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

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
    TestEnv::run_scenario(settings, |env| async move {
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
        (env, cid)
    })
    .await;
}

#[tokio::test]
async fn generation_reaches_max_turns_records_turn_limit_and_withdraws_queued_inputs() {
    TestEnv::run_scenario(
        HarnessSettings {
            default_max_turns: std::num::NonZeroU32::MIN,
            after_failed_run: pcode_harness_public::AfterFailedRunPolicy::Withdraw,
            ..HarnessSettings::default()
        },
        |env| async move {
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
            (env, cid)
        },
    )
    .await;
}

#[tokio::test]
async fn generation_final_text_answer_on_max_turns_boundary_settles_done() {
    TestEnv::run_scenario(
        HarnessSettings {
            default_max_turns: std::num::NonZeroU32::MIN,
            ..HarnessSettings::default()
        },
        |env| async move {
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
            (env, cid)
        },
    )
    .await;
}
