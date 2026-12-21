//! Regression tests for P0+P1 hardening: decoupled extension tasks, onYield/afterTools/afterRun
//! hook task spawning, afterFailedRun policies, cleanup settlement, owner validation, and gate reload wake.

use crate::{FakeModelProvider, Harness};
use pcode_backend_core::{Clock, SimClock};
use pcode_delta::{JsonObject, JsonValue};
use pcode_extension::{
    AfterToolsDecision, BeforeToolDecision, BoxFuture, ExtensionBundle, ExtensionHooks,
    ExtensionMetadata, ExtensionTaskHandler, ExtensionTaskRuntime, ExtensionTaskStep, HookContext,
    HookTaskRequest, ReplayPolicy, SignalSpec, ToolControl, ToolDescriptor, ToolExecutionContext,
    ToolExecutionOutput, ToolHandler, YieldHookDecision,
};
use pcode_harness_domain::HarnessError;
use pcode_harness_features::{
    ModelProvider, ModelResponse, ModelStopReason, ModelToolCall, ModelUsage,
};
use pcode_harness_public::{
    AfterFailedRunPolicy, HarnessSettings, OnAbortPolicy, SubmitDraft, WhenBusy, WhenIdle,
};
use pcode_session::{
    CommitOptions, ConversationOwner, ConversationOwnership, EntryId, MemoryStorage, SessionError,
    Storage, SubmissionStatus, TaskOutcome, WakeReason,
};
use serde_json::json;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

struct ReviewTask;

impl ExtensionTaskHandler for ReviewTask {
    fn kind(&self) -> &str {
        "ext.review"
    }

    fn version(&self) -> u32 {
        1
    }

    fn initial_checkpoint(&self, _input: &JsonValue) -> Result<JsonValue, String> {
        Ok(json!({"phase": "check"}))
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
                json!({"continue": "refine the draft"})
            } else {
                json!({})
            };
            Ok(ExtensionTaskStep::Terminal {
                outcome: TaskOutcome::Completed { result },
            })
        })
    }
}

struct AfterRunNotifyTask {
    ran: Arc<AtomicUsize>,
}

impl ExtensionTaskHandler for AfterRunNotifyTask {
    fn kind(&self) -> &str {
        "ext.notify"
    }

    fn version(&self) -> u32 {
        1
    }

    fn initial_checkpoint(&self, _input: &JsonValue) -> Result<JsonValue, String> {
        Ok(json!({"phase": "send"}))
    }

    fn run_phase<'a>(
        &'a self,
        _input: &'a JsonValue,
        _checkpoint: &'a JsonValue,
        _wake: Option<&'a WakeReason>,
        _runtime: &'a dyn ExtensionTaskRuntime,
    ) -> BoxFuture<'a, Result<ExtensionTaskStep, String>> {
        let ran = Arc::clone(&self.ran);
        Box::pin(async move {
            ran.fetch_add(1, Ordering::SeqCst);
            Ok(ExtensionTaskStep::Terminal {
                outcome: TaskOutcome::Completed {
                    result: json!({"sent": true}),
                },
            })
        })
    }
}

struct ReviewHooks {
    terminate_after_tools: bool,
}

impl ExtensionHooks for ReviewHooks {
    fn after_tools<'a>(
        &'a self,
        _assistant_entry: EntryId,
        _result_entries: &'a [EntryId],
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<AfterToolsDecision, String>> {
        let term = self.terminate_after_tools;
        Box::pin(async move {
            Ok(AfterToolsDecision {
                tasks: Vec::new(),
                terminate: term,
            })
        })
    }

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
                    input: json!({"answer": text}),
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
                kind: "ext.notify".to_owned(),
                input: json!({"entry": answer_entry.get()}),
            }])
        })
    }
}

struct ReviewExtension {
    notify_ran: Arc<AtomicUsize>,
}

impl ExtensionBundle for ReviewExtension {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: "ext.review-bundle".to_owned(),
            version: 1,
        }
    }

    fn hooks(&self) -> Option<Arc<dyn ExtensionHooks>> {
        Some(Arc::new(ReviewHooks {
            terminate_after_tools: false,
        }))
    }

    fn tasks(&self) -> Vec<Arc<dyn ExtensionTaskHandler>> {
        vec![
            Arc::new(ReviewTask),
            Arc::new(AfterRunNotifyTask {
                ran: Arc::clone(&self.notify_ran),
            }),
        ]
    }
}

struct ToggleGateExtension {
    allow: Arc<AtomicBool>,
    tool_runs: Arc<AtomicUsize>,
}

struct SimpleTool {
    runs: Arc<AtomicUsize>,
}

impl ToolHandler for SimpleTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "ping".to_owned(),
            description: "ping".to_owned(),
            parameters_schema: json!({"type": "object"}),
            replay_policy: ReplayPolicy::Safe,
        }
    }

    fn execute<'a>(
        &'a self,
        _args: &'a JsonObject,
        _ctx: &'a dyn ToolExecutionContext,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, String>> {
        self.runs.fetch_add(1, Ordering::SeqCst);
        Box::pin(async {
            Ok(ToolExecutionOutput::Result {
                content: "pong".to_owned(),
                details: None,
                is_error: false,
                control: ToolControl::default(),
            })
        })
    }
}

struct ToggleHooks {
    allow: Arc<AtomicBool>,
}

impl ExtensionHooks for ToggleHooks {
    fn before_tool<'a>(
        &'a self,
        _tool_name: &'a str,
        _args: &'a JsonObject,
        ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<BeforeToolDecision, String>> {
        let allowed = self.allow.load(Ordering::SeqCst);
        Box::pin(async move {
            if allowed {
                Ok(BeforeToolDecision::Allow { arguments: None })
            } else {
                let spec = SignalSpec::new("ext.gate", 1, Arc::new(|_| true), None)
                    .map_err(|e| e.to_string())?;
                let key = spec.key("k").map_err(|e| e.to_string())?;
                Ok(BeforeToolDecision::Sleep {
                    until: Some(ctx.now_ms().saturating_add(60_000)),
                    signals: vec![key],
                })
            }
        })
    }
}

impl ExtensionBundle for ToggleGateExtension {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: "ext.toggle".to_owned(),
            version: 1,
        }
    }

    fn tools(&self) -> Vec<Arc<dyn ToolHandler>> {
        vec![Arc::new(SimpleTool {
            runs: Arc::clone(&self.tool_runs),
        })]
    }

    fn hooks(&self) -> Option<Arc<dyn ExtensionHooks>> {
        Some(Arc::new(ToggleHooks {
            allow: Arc::clone(&self.allow),
        }))
    }
}

fn input_draft(content: &str) -> SubmitDraft {
    SubmitDraft::Input {
        content: content.to_owned(),
        request_id: None,
        when_busy: WhenBusy::FollowUp,
        when_idle: WhenIdle::Start,
        on_abort: OnAbortPolicy::Withdraw,
        entry_kind: None,
        entry_data: None,
        notify: None,
    }
}

#[tokio::test]
async fn on_yield_review_task_continues_run_and_after_run_task_drains() {
    let storage: Arc<dyn Storage> = Arc::new(MemoryStorage::new());
    let clock: Arc<dyn Clock> = Arc::new(SimClock::new(1_000));
    let provider = Arc::new(FakeModelProvider::new());
    provider.push_response(Ok(ModelResponse {
        content: "DRAFT answer".to_owned(),
        tool_calls: Vec::new(),
        stop_reason: ModelStopReason::Stop,
        usage: ModelUsage {
            input_tokens: 5,
            output_tokens: 5,
        },
    }));
    provider.push_response(Ok(ModelResponse {
        content: "FINAL polished answer".to_owned(),
        tool_calls: Vec::new(),
        stop_reason: ModelStopReason::Stop,
        usage: ModelUsage {
            input_tokens: 8,
            output_tokens: 6,
        },
    }));

    let opened = Harness::open(
        storage,
        clock,
        Arc::clone(&provider) as Arc<dyn ModelProvider>,
        HarnessSettings::default(),
    );
    assert!(opened.is_ok());
    let Ok(harness) = opened else { return };

    let notify_ran = Arc::new(AtomicUsize::new(0));
    harness.register_extension(Arc::new(ReviewExtension {
        notify_ran: Arc::clone(&notify_ran),
    }));

    let cid_res = harness
        .create_conversation(ConversationOwnership::Ownerless, None)
        .await;
    assert!(cid_res.is_ok());
    let Ok(cid) = cid_res else { return };

    let sub = harness.submit(cid, input_draft("write doc")).await;
    assert!(sub.is_ok());
    let Ok(outcome) = sub else { return };

    assert_eq!(harness.run_until_idle().await, Ok(()));
    assert_eq!(provider.recorded_requests().len(), 2);
    assert_eq!(notify_ran.load(Ordering::SeqCst), 1);

    let settled = harness
        .session()
        .get_submission(outcome.submission_id)
        .await;
    assert!(matches!(
        settled,
        Ok(Some(ref rec)) if rec.status == SubmissionStatus::Done
    ));
}

#[tokio::test]
async fn extension_reload_wakes_gate_parked_tool_and_dead_owner_conversation_rejected() {
    let storage: Arc<dyn Storage> = Arc::new(MemoryStorage::new());
    let clock: Arc<dyn Clock> = Arc::new(SimClock::new(2_000));
    let provider = Arc::new(FakeModelProvider::new());
    provider.push_response(Ok(ModelResponse {
        content: String::new(),
        tool_calls: vec![ModelToolCall {
            id: "c1".to_owned(),
            name: "ping".to_owned(),
            arguments: JsonObject::new(),
        }],
        stop_reason: ModelStopReason::ToolUse,
        usage: ModelUsage::default(),
    }));
    provider.push_response(Ok(ModelResponse {
        content: "done".to_owned(),
        tool_calls: Vec::new(),
        stop_reason: ModelStopReason::Stop,
        usage: ModelUsage::default(),
    }));

    let opened = Harness::open(
        storage,
        clock,
        Arc::clone(&provider) as Arc<dyn ModelProvider>,
        HarnessSettings::default(),
    );
    assert!(opened.is_ok());
    let Ok(harness) = opened else { return };

    let allow = Arc::new(AtomicBool::new(false));
    let tool_runs = Arc::new(AtomicUsize::new(0));
    harness.register_extension(Arc::new(ToggleGateExtension {
        allow: Arc::clone(&allow),
        tool_runs: Arc::clone(&tool_runs),
    }));

    let Ok(cid) = harness
        .create_conversation(ConversationOwnership::Ownerless, None)
        .await
    else {
        return;
    };
    assert!(harness.submit(cid, input_draft("go")).await.is_ok());
    assert_eq!(harness.run_until_idle().await, Ok(()));
    assert_eq!(tool_runs.load(Ordering::SeqCst), 0);

    allow.store(true, Ordering::SeqCst);
    let woken = harness
        .reload_extension(Arc::new(ToggleGateExtension {
            allow: Arc::clone(&allow),
            tool_runs: Arc::clone(&tool_runs),
        }))
        .await;
    assert_eq!(woken, Ok(1));
    assert_eq!(harness.run_until_idle().await, Ok(()));
    assert_eq!(tool_runs.load(Ordering::SeqCst), 1);

    let fake_task_id = pcode_session::TaskId::new(999).unwrap_or_else(|| unreachable!());
    let bad_conv = harness
        .session()
        .commit(CommitOptions::default(), async move |tx| {
            tx.write(|w| {
                w.create_conversation(ConversationOwnership::Task(ConversationOwner {
                    conversation_id: cid,
                    task_id: fake_task_id,
                }))
            })
        })
        .await;
    assert!(matches!(bad_conv, Err(SessionError::InvalidOwner { .. })));
}

#[tokio::test]
async fn after_failed_run_withdraw_and_cleanup_hook_settle_submissions() {
    let storage: Arc<dyn Storage> = Arc::new(MemoryStorage::new());
    let clock: Arc<dyn Clock> = Arc::new(SimClock::new(3_000));
    let provider = Arc::new(FakeModelProvider::new());
    provider.push_response(Err(HarnessError::ModelProvider {
        detail: "upstream 503".to_owned(),
    }));

    let settings = HarnessSettings {
        after_failed_run: AfterFailedRunPolicy::Withdraw,
        ..HarnessSettings::default()
    };
    let opened = Harness::open(
        storage,
        clock,
        Arc::clone(&provider) as Arc<dyn ModelProvider>,
        settings,
    );
    assert!(opened.is_ok());
    let Ok(harness) = opened else { return };

    let Ok(cid) = harness
        .create_conversation(ConversationOwnership::Ownerless, None)
        .await
    else {
        return;
    };
    let s1 = harness.submit(cid, input_draft("first")).await;
    let s2 = harness.submit(cid, input_draft("queued behind")).await;
    assert!(s1.is_ok() && s2.is_ok());
    let (Ok(o1), Ok(o2)) = (s1, s2) else { return };

    assert_eq!(harness.run_until_idle().await, Ok(()));
    assert!(matches!(
        harness.session().get_submission(o1.submission_id).await,
        Ok(Some(ref r)) if r.status == SubmissionStatus::Unanswered
    ));
    assert!(matches!(
        harness.session().get_submission(o2.submission_id).await,
        Ok(Some(ref r)) if r.status == SubmissionStatus::Unanswered
    ));
}
