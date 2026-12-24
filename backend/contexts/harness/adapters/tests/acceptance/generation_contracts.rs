use crate::support::{
    SqliteStorage, TestEnv, assert_harness_invariants, input_draft, read_live_state,
    read_provider_state, single_tool_turn, text_response,
};
use crate::tool_contracts::{ConfigurableTool, SingleToolBundle, ToolMode, safe_echo_bundle};
use pcode_backend_core::SimClock;
use pcode_delta::JsonValue;
use pcode_durable_engine::{
    ConversationOwnership, Storage, SubmissionStatus, TaskEnvelopeData, TaskEnvelopeState,
    TaskOutcome, TaskStatus,
};
use pcode_extension::{
    AssistantMessage, BoxFuture, ExtensionError, ExtensionHooks, HookContext, ModelInfo,
    ModelMessage, RunEnd, RunEndContext, ToolDescriptor,
};
use pcode_harness_adapters::{FakeModelProvider, Harness, HarnessHostOptions};
use pcode_harness_domain::{AssistantStopReason, DeferredHandle};
use pcode_harness_features::{DeferredPollOutcome, ModelProviderError, ModelResponse, ModelUsage};
use pcode_harness_public::{
    AgentPatch, CompactionOverride, CompactionReason, FieldPatch, HarnessSettings, OnAbortPolicy,
    WhenBusy,
};
use pcode_model::ModelRef;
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
        mut messages: Vec<ModelMessage>,
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<Vec<ModelMessage>, ExtensionError>> {
        if let Ok(mut g) = self.events.lock() {
            g.push("before_request".to_owned());
        }
        messages.push(ModelMessage::user_text("[hook-injected]"));
        Box::pin(async move { Ok(messages) })
    }

    fn before_provider_request<'a>(
        &'a self,
        model: &'a ModelInfo,
        mut payload: JsonValue,
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<JsonValue, ExtensionError>> {
        if let Ok(mut g) = self.events.lock() {
            g.push(format!("before_provider_request:{}", model.model_id));
        }
        if let Some(obj) = payload.as_object_mut() {
            obj.insert("hookTag".to_owned(), json!("mutated-wire-payload"));
        }
        Box::pin(async move { Ok(payload) })
    }

    fn after_response<'a>(
        &'a self,
        message: &'a AssistantMessage,
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<(), ExtensionError>> {
        if let Ok(mut g) = self.events.lock() {
            let tool_call_count = message.tool_calls().count();
            g.push(format!(
                "after_response:{}:{tool_call_count}",
                message.stop_reason.as_str()
            ));
        }
        Box::pin(async { Ok(()) })
    }

    fn on_run_end<'a>(
        &'a self,
        end: &'a RunEnd,
        _ctx: &'a dyn RunEndContext,
    ) -> BoxFuture<'a, Result<(), ExtensionError>> {
        if let Ok(mut g) = self.events.lock() {
            let tag = match end {
                RunEnd::Answered { .. } => "Answered",
                RunEnd::Unanswered { .. } => "Unanswered",
                _ => "Other",
            };
            g.push(format!("on_run_end:{tag}"));
        }
        Box::pin(async { Ok(()) })
    }
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "end-to-end generation hooks and deferred poll contract test"
)]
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
    assert_eq!(
        harness.root().await.expect("idempotent root"),
        root_id,
        "root() must be idempotent"
    );
    let sid1 = read_provider_state(&harness, root_id)
        .await
        .session_id
        .expect("UUIDv7 sessionId seeded");
    assert_eq!(sid1.len(), 36, "session_id must be UUID format");

    provider.push_response(Ok(ModelResponse {
        message: AssistantMessage {
            api: "fake-api".to_owned(),
            provider: "default".to_owned(),
            model: "model".to_owned(),
            content: Vec::new(),
            usage: ModelUsage::default(),
            stop_reason: AssistantStopReason::Deferred,
            thinking_level: None,
            deferred: Some(DeferredHandle {
                provider: "default".to_owned(),
                model_id: "model".to_owned(),
                api: "fake-api".to_owned(),
                id: "batch-job-42".to_owned(),
                expires_at: None,
                poll_after_ms: Some(1_000),
                data: None,
            }),
            error_message: None,
            duration_ms: None,
        },
    }));
    provider.push_deferred_poll(Ok(DeferredPollOutcome::Pending { next_poll_ms: 500 }));
    provider.push_deferred_poll(Ok(DeferredPollOutcome::Ready(Box::new(text_response(
        "polled ok",
    )))));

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
    assert_eq!(
        settled.status,
        SubmissionStatus::Done,
        "deferred submission must settle Done"
    );
    harness
        .wait_for_idle(root_id)
        .await
        .expect("wait for drain and on_run_end");
    assert!(
        wake_count.load(Ordering::SeqCst) > 0,
        "on_wake callback must be invoked"
    );

    let reqs = provider.recorded_requests();
    let req0 = reqs.first().expect("recorded request");
    assert_eq!(
        req0.session_id.as_deref(),
        Some(sid1.as_str()),
        "request must carry provider session_id"
    );
    assert!(
        req0.messages.iter().any(|m| match m {
            ModelMessage::User(u) => u.text_content() == "[hook-injected]",
            ModelMessage::System(_)
            | ModelMessage::Assistant(_)
            | ModelMessage::ToolResult(_)
            | _ => false,
        }),
        "before_request injected message must reach provider"
    );

    let payloads = provider.recorded_payloads();
    let payload0 = payloads.first().expect("recorded wire payload");
    assert_eq!(
        payload0.get("hookTag").and_then(JsonValue::as_str),
        Some("mutated-wire-payload"),
        "before_provider_request on_payload mutation must be observed on wire payload"
    );

    let evs = hook_events.lock().expect("lock").clone();
    assert!(
        evs.iter().any(|e| e == "before_request"),
        "before_request must fire"
    );
    assert!(
        evs.iter().any(|e| e == "before_provider_request:model"),
        "before_provider_request must fire with ModelInfo"
    );
    assert!(
        evs.iter().any(|e| e.starts_with("after_response:stop:0")),
        "after_response must fire for settled answer"
    );
    assert!(
        evs.iter().any(|e| e.starts_with("on_run_end:Answered")),
        "on_run_end must fire with RunEnd::Answered"
    );
    assert_harness_invariants(&harness, root_id).await;
    harness.close().await.expect("close harness");
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "end-to-end compaction retry and layered override test"
)]
async fn compaction_retry_phase_and_layered_policy_override_work() {
    let mut overrides = BTreeMap::new();
    overrides.insert(
        "default/small-ctx".to_owned(),
        CompactionOverride {
            enabled: Some(true),
            threshold_tokens: Some(1),
            keep_recent_tokens: Some(1),
            ..CompactionOverride::default()
        },
    );
    let mut settings = HarnessSettings {
        default_model: ModelRef::try_new("default", "small-ctx").expect("valid ref"),
        ..HarnessSettings::default()
    };
    settings.compaction.model_overrides = overrides;
    TestEnv::run_scenario(settings, |env| async move {
        let cid = env
            .harness
            .create_conversation(
                ConversationOwnership::Ownerless,
                Some(AgentPatch {
                    model: FieldPatch::Set(
                        ModelRef::try_new("default", "small-ctx").expect("valid ref"),
                    ),
                    ..AgentPatch::default()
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
        assert_eq!(
            rec.status,
            TaskStatus::Sleeping,
            "retryable compaction error must sleep"
        );
        let sleep_env = TaskEnvelopeData::from_record(&rec).expect("decode sleep env");
        assert_eq!(
            sleep_env
                .state
                .checkpoint()
                .and_then(|c| c.get("phase"))
                .and_then(JsonValue::as_str),
            Some("retry"),
            "sleeping compaction must be at retry checkpoint"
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
        assert_eq!(
            done.status,
            TaskStatus::Terminal,
            "retried compaction must settle Terminal"
        );
        let done_env = TaskEnvelopeData::from_record(&done).expect("decode done env");
        assert!(
            matches!(
                done_env.state,
                TaskEnvelopeState::Terminal {
                    outcome: TaskOutcome::Completed { .. }
                }
            ),
            "retried compaction outcome must be Completed"
        );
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
            assert_eq!(
                first_rec.status,
                SubmissionStatus::Unanswered,
                "turn-limited run must settle Unanswered"
            );
            assert_eq!(
                first_rec.data.get("reason").and_then(JsonValue::as_str),
                Some("turn_limit"),
                "submission reason must be turn_limit"
            );

            let queued_rec = env
                .harness
                .session()
                .get_submission(queued.submission_id)
                .await
                .expect("get queued")
                .expect("queued exists");
            assert_eq!(
                queued_rec.status,
                SubmissionStatus::Unanswered,
                "queued input must be withdrawn after failed run"
            );
            assert_eq!(
                queued_rec.data.get("reason").and_then(JsonValue::as_str),
                Some("run_failed"),
                "withdrawn queued input reason must be run_failed"
            );

            let live = read_live_state(&env.harness, cid).await;
            assert_eq!(
                live.run_failure.as_ref().map(|f| f.reason),
                Some(pcode_harness_public::RunFailureReason::TurnLimit),
                "live.run_failure must record TurnLimit"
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
            assert_eq!(
                rec.status,
                SubmissionStatus::Done,
                "final text answer on max_turns boundary must settle Done"
            );
            let live = read_live_state(&env.harness, cid).await;
            assert_eq!(
                live.run_failure, None,
                "direct answer on boundary must not record failure"
            );
            (env, cid)
        },
    )
    .await;
}
