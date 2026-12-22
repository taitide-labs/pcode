//! Black-box BDD acceptance tests for `pcode.generation` v3: streaming deferred deltas,
//! retryable backoff, overflow blocking compaction, `onYield` continue, and two-phase `afterRun`.

use crate::support::{assert_harness_invariants, input_draft, open_memory_env, text_response};
use pcode_delta::JsonValue;
use pcode_extension::{
    BoxFuture, ExtensionBundle, ExtensionHooks, ExtensionMetadata, ExtensionTaskHandler,
    ExtensionTaskRuntime, ExtensionTaskStep, HookContext, HookTaskRequest, YieldHookDecision,
};
use pcode_harness_features::ModelProviderError;
use pcode_harness_public::{
    CompactionSettings, HarnessSettings, OnAbortPolicy, RetrySettings, WhenBusy,
};
use pcode_session::{ConversationOwnership, EntryId, SubmissionStatus, TaskOutcome, WakeReason};
use serde_json::json;
use std::sync::{Arc, Mutex};

struct ReviewTask;

impl ExtensionTaskHandler for ReviewTask {
    fn kind(&self) -> &str {
        "ext.review"
    }

    fn version(&self) -> u32 {
        1
    }

    fn initial_checkpoint(&self, _input: &JsonValue) -> Result<JsonValue, String> {
        Ok(json!({ "phase": "check" }))
    }

    fn run_phase<'a>(
        &'a self,
        input: &'a JsonValue,
        _checkpoint: &'a JsonValue,
        _wake: Option<&'a WakeReason>,
        _runtime: &'a dyn ExtensionTaskRuntime,
    ) -> BoxFuture<'a, Result<ExtensionTaskStep, String>> {
        let draft = input
            .get("answer")
            .and_then(JsonValue::as_str)
            .unwrap_or("")
            .to_owned();
        Box::pin(async move {
            let result = if draft.contains("DRAFT") {
                json!({ "continue": "polish draft" })
            } else {
                json!({})
            };
            Ok(ExtensionTaskStep::Terminal {
                outcome: TaskOutcome::Completed { result },
            })
        })
    }
}

struct AuditAfterRunTask {
    recorded_entries: Arc<Mutex<Vec<u64>>>,
}

impl ExtensionTaskHandler for AuditAfterRunTask {
    fn kind(&self) -> &str {
        "ext.audit-after-run"
    }

    fn version(&self) -> u32 {
        1
    }

    fn initial_checkpoint(&self, _input: &JsonValue) -> Result<JsonValue, String> {
        Ok(json!({ "phase": "log" }))
    }

    fn run_phase<'a>(
        &'a self,
        input: &'a JsonValue,
        _checkpoint: &'a JsonValue,
        _wake: Option<&'a WakeReason>,
        _runtime: &'a dyn ExtensionTaskRuntime,
    ) -> BoxFuture<'a, Result<ExtensionTaskStep, String>> {
        let rec = Arc::clone(&self.recorded_entries);
        let eid = input.get("entry").and_then(JsonValue::as_u64).unwrap_or(0);
        Box::pin(async move {
            if let Ok(mut guard) = rec.lock() {
                guard.push(eid);
            }
            Ok(ExtensionTaskStep::Terminal {
                outcome: TaskOutcome::Completed {
                    result: json!({ "audited": eid }),
                },
            })
        })
    }
}

struct ReviewAndAuditExt {
    recorded_entries: Arc<Mutex<Vec<u64>>>,
}

struct ReviewAndAuditHooks;

impl ExtensionHooks for ReviewAndAuditHooks {
    fn on_yield<'a>(
        &'a self,
        answer_text: &'a str,
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<Option<YieldHookDecision>, String>> {
        let text = answer_text.to_owned();
        Box::pin(async move {
            Ok(Some(YieldHookDecision::Tasks {
                tasks: vec![HookTaskRequest {
                    kind: "ext.review".to_owned(),
                    input: json!({ "answer": text }),
                }],
            }))
        })
    }

    fn after_run<'a>(
        &'a self,
        answer_entry: EntryId,
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<Vec<HookTaskRequest>, String>> {
        Box::pin(async move {
            Ok(vec![HookTaskRequest {
                kind: "ext.audit-after-run".to_owned(),
                input: json!({ "entry": answer_entry.get() }),
            }])
        })
    }
}

impl ExtensionBundle for ReviewAndAuditExt {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: "ext.review-audit".to_owned(),
            version: 1,
        }
    }

    fn hooks(&self) -> Option<Arc<dyn ExtensionHooks>> {
        Some(Arc::new(ReviewAndAuditHooks))
    }

    fn tasks(&self) -> Vec<Arc<dyn ExtensionTaskHandler>> {
        vec![
            Arc::new(ReviewTask),
            Arc::new(AuditAfterRunTask {
                recorded_entries: Arc::clone(&self.recorded_entries),
            }),
        ]
    }
}

#[tokio::test]
async fn streaming_generation_publishes_deferred_deltas_on_pi_live() {
    let env = open_memory_env(HarnessSettings::default());
    env.provider.push_streaming_response(
        vec!["Hello".to_owned(), " ".to_owned(), "world".to_owned()],
        text_response("Hello world"),
    );

    let cid = env
        .harness
        .create_conversation(ConversationOwnership::Ownerless, None)
        .await
        .expect("create conversation");
    let mut watch = env.harness.watch_live(cid).await.expect("watch pcode.live");

    let watcher = tokio::spawn(async move {
        let mut saw_partial = false;
        while let Ok(frame) = watch.next_frame().await {
            if let Some(gm) = frame.value.get("generationMessage")
                && let Some(text) = gm.get("content").and_then(JsonValue::as_str)
                && !text.is_empty()
            {
                saw_partial = true;
                break;
            }
        }
        saw_partial
    });
    tokio::task::yield_now().await;

    let _ = env
        .harness
        .submit(
            cid,
            input_draft("greet", None, WhenBusy::Steer, OnAbortPolicy::Withdraw),
        )
        .await
        .expect("submit greet");
    env.harness.run_until_idle().await.expect("run until idle");
    assert_harness_invariants(&env.harness, cid).await;
    env.harness.close().await.expect("close harness");

    let saw_partial = watcher.await.expect("watcher task joined");
    assert!(saw_partial);
}

#[tokio::test]
async fn retryable_model_error_sleeps_with_backoff_and_succeeds_after_clock_advance() {
    let env = open_memory_env(HarnessSettings {
        retry: RetrySettings {
            max_retries: 2,
            base_delay_ms: 1_000,
            max_delay_ms: 5_000,
        },
        ..HarnessSettings::default()
    });
    env.provider
        .push_response(Err(ModelProviderError::Retryable {
            detail: "429 rate limited".to_owned(),
        }));
    env.provider.push_response(Ok(text_response("recovered")));

    let cid = env
        .harness
        .create_conversation(ConversationOwnership::Ownerless, None)
        .await
        .expect("create conversation");
    let sub = env
        .harness
        .submit(
            cid,
            input_draft("try me", None, WhenBusy::Steer, OnAbortPolicy::Withdraw),
        )
        .await
        .expect("submit");

    env.harness
        .run_until_idle()
        .await
        .expect("run first attempt");
    let wake = env.harness.wake().await.expect("query wake");
    assert!(!wake.active);
    assert_eq!(wake.at, Some(11_000));

    env.clock.advance_ms(1_000);
    env.harness
        .run_until_idle()
        .await
        .expect("run retry attempt");
    assert_eq!(env.provider.recorded_requests().len(), 2);
    assert!(matches!(
            env.harness
    .session()
    .get_submission(sub.submission_id)
    .await
    .expect("get submission"),
            Some(ref r) if r.status == SubmissionStatus::Done
        ));
    assert_harness_invariants(&env.harness, cid).await;
}

#[tokio::test]
async fn context_overflow_spawns_blocking_compaction_and_retries_request() {
    let env = open_memory_env(HarnessSettings {
        compaction: CompactionSettings {
            keep_recent_tokens: 20,
            threshold_tokens: None,
        },
        ..HarnessSettings::default()
    });
    env.provider
        .push_response(Ok(text_response("first long answer ".repeat(10).as_str())));
    env.provider
        .push_response(Err(ModelProviderError::ContextOverflow {
            detail: "prompt too long".to_owned(),
        }));
    env.provider
        .push_response(Ok(text_response("compact summary of earlier turn")));
    env.provider
        .push_response(Ok(text_response("final answer after compaction")));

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
                &"A".repeat(200),
                None,
                WhenBusy::FollowUp,
                OnAbortPolicy::Withdraw,
            ),
        )
        .await
        .expect("submit turn 1");
    env.harness.run_until_idle().await.expect("run turn 1");

    let sub2 = env
        .harness
        .submit(
            cid,
            input_draft(
                "second question",
                None,
                WhenBusy::FollowUp,
                OnAbortPolicy::Withdraw,
            ),
        )
        .await
        .expect("submit turn 2");
    env.harness.run_until_idle().await.expect("run turn 2");
    assert!(matches!(
            env.harness
    .session()
    .get_submission(sub2.submission_id)
    .await
    .expect("get sub2"),
            Some(ref r) if r.status == SubmissionStatus::Done
        ));
    let ctx = env.harness.context(cid, None).await.expect("get context");
    assert!(ctx.head.is_some());
    assert_harness_invariants(&env.harness, cid).await;
}

#[tokio::test]
async fn on_yield_continues_run_and_two_phase_after_run_receives_real_answer_entry_id() {
    let env = open_memory_env(HarnessSettings::default());
    let audited = Arc::new(Mutex::new(Vec::new()));
    env.harness.register_extension(Arc::new(ReviewAndAuditExt {
        recorded_entries: Arc::clone(&audited),
    }));
    env.provider.push_response(Ok(text_response("DRAFT text")));
    env.provider.push_response(Ok(text_response("FINAL text")));

    let cid = env
        .harness
        .create_conversation(ConversationOwnership::Ownerless, None)
        .await
        .expect("create conversation");
    let sub = env
        .harness
        .submit(
            cid,
            input_draft("write", None, WhenBusy::Steer, OnAbortPolicy::Withdraw),
        )
        .await
        .expect("submit");
    env.harness.run_until_idle().await.expect("run until idle");

    let rec = env
        .harness
        .session()
        .get_submission(sub.submission_id)
        .await
        .expect("get submission")
        .expect("submission record present");
    assert_eq!(rec.status, SubmissionStatus::Done);
    let real_answer_id = rec
        .data
        .get("answerEntryId")
        .and_then(JsonValue::as_u64)
        .expect("answerEntryId on done submission");
    assert!(real_answer_id > 1);
    let seen = audited.lock().map_or_else(|_| Vec::new(), |g| g.clone());
    assert_eq!(seen, vec![real_answer_id]);
    assert_harness_invariants(&env.harness, cid).await;
}
