use crate::support::{
    TestEnv, assert_harness_invariants, input_draft, read_live_state, single_tool_turn,
    text_response,
};
use pcode_contracts_core::{AbortScope, EntryPageQuery, ScanOrder};
use pcode_delta::{JsonObject, JsonValue, Path, Segment};
use pcode_durable_engine::{
    CommitOptions, ConversationId, ConversationOwnership, DocumentAddress, DocumentScopeKey,
    EntryDraft, EntryHead, EntryId, Persistence, ROOT_CONVERSATION_ID, SubmissionRecord,
    SubmissionStatus, TaskOutcome, TaskStatus, WakeReason,
};
use pcode_extension::{
    AfterToolsDecision, AssistantMessage, BatchConversationTarget, BoxFuture, ExtensionBundle,
    ExtensionCommitBatch, ExtensionCommitReceipt, ExtensionError, ExtensionHooks,
    ExtensionMetadata, ExtensionSubmitDraft, ExtensionTaskHandler, ExtensionTaskRuntime,
    ExtensionTaskStep, ExtensionWriteOp, HookContext, HookTaskRequest, ModelMessage, OnAbortPolicy,
    OutputRetain, ReplayPolicy, RunEnd, RunEndContext, RunSummary, ToolControl, ToolDescriptor,
    ToolExecutionContext, ToolExecutionOutput, ToolHandler, ToolOutputLimits, UserContentBlock,
    WhenBusy, WhenIdle, YieldHookDecision,
};
use pcode_harness_adapters::Harness;
use pcode_harness_domain::{
    BoundaryKind, DOC_AGENT, DOC_INBOX, DOC_LIVE, DOC_PROVIDER, DOC_USAGE, InboxState, LiveState,
    ToolSlotStatus, encode_entry_draft, inbox_doc_spec, live_doc_spec,
};
use pcode_harness_features::commands::{BoundaryParams, apply_boundary_in_tx};
use pcode_harness_public::{ConversationWindow, HarnessSettings, InboxItem};
use serde_json::json;
use std::num::NonZeroU32;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

struct SimpleCompleteTask {
    kind: &'static str,
    result: JsonValue,
    runs: Arc<AtomicUsize>,
}

impl ExtensionTaskHandler for SimpleCompleteTask {
    fn kind(&self) -> &str {
        self.kind
    }

    fn version(&self) -> u32 {
        1
    }

    fn initial_checkpoint(&self, _input: &JsonValue) -> Result<JsonValue, ExtensionError> {
        Ok(json!({ "phase": "run" }))
    }

    fn run_phase<'a>(
        &'a self,
        _input: &'a JsonValue,
        _checkpoint: &'a JsonValue,
        _wake: Option<&'a WakeReason>,
        _runtime: &'a dyn ExtensionTaskRuntime,
    ) -> BoxFuture<'a, Result<ExtensionTaskStep, ExtensionError>> {
        let runs = Arc::clone(&self.runs);
        let result = self.result.clone();
        Box::pin(async move {
            runs.fetch_add(1, Ordering::SeqCst);
            Ok(ExtensionTaskStep::Terminal {
                outcome: TaskOutcome::Completed { result },
            })
        })
    }
}

struct SpawnBatchTool {
    receipt_slot: Arc<Mutex<Option<ExtensionCommitReceipt>>>,
}

impl ToolHandler for SpawnBatchTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "spawn_batch".to_owned(),
            description: "spawns background task and child conversation task".to_owned(),
            parameters_schema: json!({ "type": "object" }),
            replay_policy: ReplayPolicy::Safe,
            ..ToolDescriptor::default()
        }
    }

    fn execute<'a>(
        &'a self,
        _args: &'a JsonObject,
        ctx: &'a ToolExecutionContext<'a>,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        let receipt_slot = Arc::clone(&self.receipt_slot);
        Box::pin(async move {
            let cid = ctx.conversation_id();
            let mut batch = ExtensionCommitBatch::new();
            let _ = batch.push(ExtensionWriteOp::CreateTask {
                key: Some("bg-key".to_owned()),
                conversation: BatchConversationTarget::Existing(cid),
                kind: "ext.bg.worker".to_owned(),
                input: json!({ "mode": "background" }),
                background: true,
                abandon_on_restart: false,
            });
            let child_ref = batch.create_owned_conversation(None, None);
            let _ = batch.push(ExtensionWriteOp::CreateTask {
                key: Some("child-key".to_owned()),
                conversation: BatchConversationTarget::Created(child_ref),
                kind: "ext.bg.worker".to_owned(),
                input: json!({ "mode": "child" }),
                background: false,
                abandon_on_restart: false,
            });
            let receipt = ctx.commit_batch(batch).await?;
            if let Ok(mut guard) = receipt_slot.lock() {
                *guard = Some(receipt);
            }
            Ok(ToolExecutionOutput::text("spawned"))
        })
    }
}

struct SpawnBatchExt {
    worker_runs: Arc<AtomicUsize>,
    receipt_slot: Arc<Mutex<Option<ExtensionCommitReceipt>>>,
}

impl ExtensionBundle for SpawnBatchExt {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: "ext.spawn-batch-regression".to_owned(),
            version: 1,
            mandatory: false,
        }
    }

    fn tools(&self) -> Vec<Arc<dyn ToolHandler>> {
        vec![Arc::new(SpawnBatchTool {
            receipt_slot: Arc::clone(&self.receipt_slot),
        })]
    }

    fn tasks(&self) -> Vec<Arc<dyn ExtensionTaskHandler>> {
        vec![Arc::new(SimpleCompleteTask {
            kind: "ext.bg.worker",
            result: json!({ "ok": true }),
            runs: Arc::clone(&self.worker_runs),
        })]
    }
}

#[tokio::test]
async fn commit_batch_create_task_allows_background_and_created_child_conversation() {
    TestEnv::run_scenario(HarnessSettings::default(), |env| async move {
        let worker_runs = Arc::new(AtomicUsize::new(0));
        let receipt_slot = Arc::new(Mutex::new(None));
        env.harness
            .register_extension(Arc::new(SpawnBatchExt {
                worker_runs: Arc::clone(&worker_runs),
                receipt_slot: Arc::clone(&receipt_slot),
            }))
            .expect("register spawn batch extension");

        env.provider.push_response(Ok(single_tool_turn(
            "call-batch-1",
            "spawn_batch",
            &json!({}),
        )));
        env.provider.push_response(Ok(text_response("batch done")));

        let cid = env
            .harness
            .create_conversation(ConversationOwnership::Ownerless, None)
            .await
            .expect("create conversation");
        let _ = env
            .harness
            .submit(
                cid,
                input_draft("run batch", None, WhenBusy::FollowUp, OnAbortPolicy::Keep),
            )
            .await
            .expect("submit");
        env.harness.run_until_idle().await.expect("run until idle");

        let receipt = receipt_slot
            .lock()
            .expect("lock receipt")
            .clone()
            .expect("receipt captured");
        assert_eq!(receipt.created_conversations.len(), 1);
        assert_eq!(receipt.created_tasks.len(), 2);
        assert_eq!(worker_runs.load(Ordering::SeqCst), 2);

        let child_cid = *receipt
            .created_conversations
            .first()
            .expect("child conversation created");
        let bg_tid = *receipt.created_tasks.first().expect("bg task created");
        let child_tid = *receipt.created_tasks.get(1).expect("child task created");

        let bg_task = env
            .harness
            .session()
            .get_task_published(bg_tid)
            .await
            .expect("get bg task")
            .expect("bg task exists");
        assert!(bg_task.background);
        assert_eq!(bg_task.owner_task_id, None);
        assert_eq!(bg_task.conversation_id, cid);
        assert_eq!(bg_task.status(), TaskStatus::Terminal);

        let child_task = env
            .harness
            .session()
            .get_task_published(child_tid)
            .await
            .expect("get child task")
            .expect("child task exists");
        assert!(!child_task.background);
        assert_eq!(child_task.owner_task_id, None);
        assert_eq!(child_task.conversation_id, child_cid);
        assert_eq!(child_task.status(), TaskStatus::Terminal);

        assert_harness_invariants(&env.harness, child_cid).await;
        (env, cid)
    })
    .await;
}

fn live_generation_text(view: &pcode_harness_public::ConversationView) -> String {
    view.docs
        .get(DOC_LIVE)
        .and_then(|obj| obj.get("generationMessage"))
        .and_then(|gm| gm.get("blocks"))
        .and_then(JsonValue::as_array)
        .and_then(|blocks| blocks.first())
        .and_then(|b| b.get("text"))
        .and_then(JsonValue::as_str)
        .unwrap_or("")
        .to_owned()
}

async fn append_live_text_delta(
    harness: &Harness,
    cid: ConversationId,
    delta: &'static str,
    persistence: Persistence,
) -> Result<(), pcode_durable_engine::SessionError> {
    let addr = DocumentAddress::try_new(DOC_LIVE, DocumentScopeKey::Conversation(cid), None)
        .map_err(|err| pcode_durable_engine::SessionError::InvalidTaskState {
            detail: err.to_string(),
        })?;
    let spec = live_doc_spec();
    harness
        .session()
        .commit(CommitOptions { persistence }, move |tx| {
            tx.write(move |w| {
                let doc_id = w.find_doc_id(&addr)?.ok_or_else(|| {
                    pcode_durable_engine::SessionError::DocumentMismatch {
                        kind: DOC_LIVE.to_owned(),
                    }
                })?;
                w.change_doc(doc_id, &spec, move |change| {
                    let path = Path::from_segments(vec![
                        Segment::key("generationMessage")?,
                        Segment::key("blocks")?,
                        Segment::index(0),
                        Segment::key("text")?,
                    ])
                    .into_non_empty()?;
                    change.append_text(&path, delta)?;
                    Ok(())
                })
            })
        })
        .await
}

async fn set_live_generation_message(
    harness: &Harness,
    cid: ConversationId,
    value: JsonValue,
    persistence: Persistence,
) -> Result<(), pcode_durable_engine::SessionError> {
    let addr = DocumentAddress::try_new(DOC_LIVE, DocumentScopeKey::Conversation(cid), None)
        .map_err(|err| pcode_durable_engine::SessionError::InvalidTaskState {
            detail: err.to_string(),
        })?;
    let spec = live_doc_spec();
    harness
        .session()
        .commit(CommitOptions { persistence }, move |tx| {
            tx.write(move |w| {
                let doc_id = w.find_doc_id(&addr)?.ok_or_else(|| {
                    pcode_durable_engine::SessionError::DocumentMismatch {
                        kind: DOC_LIVE.to_owned(),
                    }
                })?;
                w.change_doc(doc_id, &spec, move |change| {
                    if let Some(root) = change.state_mut().as_object_mut() {
                        root.insert("generationMessage".to_owned(), value);
                    }
                    Ok(())
                })
            })
        })
        .await
}

#[tokio::test]
async fn watch_conversation_view_does_not_double_apply_unflushed_deferred_deltas() {
    let settings = HarnessSettings {
        stream_persist_within_ms: 5_000,
        ..HarnessSettings::default()
    };
    TestEnv::run_scenario(settings, |env| async move {
        let cid = env
            .harness
            .create_conversation(ConversationOwnership::Ownerless, None)
            .await
            .expect("create conversation");
        let deferred = Persistence::Deferred { within_ms: 5_000 };
        set_live_generation_message(
            &env.harness,
            cid,
            json!({
                "api": "fake",
                "provider": "fake",
                "model": "fake",
                "blocks": [{ "type": "text", "text": "hello" }],
                "usage": {
                    "inputTokens": 0,
                    "outputTokens": 0,
                    "cacheReadTokens": 0,
                    "cacheWriteTokens": 0,
                    "totalTokens": 0,
                    "cost": {
                        "input": 0.0,
                        "output": 0.0,
                        "cacheRead": 0.0,
                        "cacheWrite": 0.0,
                        "total": 0.0
                    }
                }
            }),
            deferred,
        )
        .await
        .expect("deferred init live generationMessage");
        append_live_text_delta(&env.harness, cid, " world", deferred)
            .await
            .expect("deferred append_text delta");

        let mut watch = env
            .harness
            .watch_conversation_view(cid, ConversationWindow::default())
            .await
            .expect("open conversation view watch");
        assert_eq!(live_generation_text(watch.view()), "hello world");

        env.clock.advance_ms(6_000);
        tokio::task::yield_now().await;
        while let Some(res) = watch.try_next_view() {
            let view = res.expect("watch view ok");
            assert_eq!(live_generation_text(&view), "hello world");
        }
        assert_eq!(live_generation_text(watch.view()), "hello world");

        append_live_text_delta(&env.harness, cid, "!", Persistence::Immediate)
            .await
            .expect("post-watch append_text");
        let next_view = watch.next_view().await.expect("observe post-watch delta");
        assert_eq!(live_generation_text(&next_view), "hello world!");

        set_live_generation_message(&env.harness, cid, JsonValue::Null, Persistence::Immediate)
            .await
            .expect("clear generationMessage");
        watch.stop();
        (env, cid)
    })
    .await;
}

#[tokio::test]
async fn root_conversation_is_atomic_idempotent_under_concurrency_and_after_other_conversations() {
    TestEnv::run_multi_scenario(HarnessSettings::default(), |env| async move {
        let other_a = env
            .harness
            .create_conversation(ConversationOwnership::Ownerless, None)
            .await
            .expect("create other_a");
        let other_b = env
            .harness
            .create_conversation(ConversationOwnership::Ownerless, None)
            .await
            .expect("create other_b");
        assert_ne!(other_a, ROOT_CONVERSATION_ID);
        assert_ne!(other_b, ROOT_CONVERSATION_ID);

        let mut join_set = tokio::task::JoinSet::new();
        for _ in 0..8 {
            let h = env.harness.clone();
            let _handle = join_set.spawn(async move { h.root().await });
        }
        let mut results = Vec::new();
        while let Some(res) = join_set.join_next().await {
            let cid = res.expect("join root task").expect("root() succeeds");
            results.push(cid);
        }
        assert_eq!(results.len(), 8);
        assert!(results.iter().all(|&cid| cid == ROOT_CONVERSATION_ID));

        let root_again = env.harness.root().await.expect("root() idempotent");
        assert_eq!(root_again, ROOT_CONVERSATION_ID);

        let view = env
            .harness
            .conversation_view(ROOT_CONVERSATION_ID, ConversationWindow::default())
            .await
            .expect("root conversation view");
        for doc_kind in [DOC_AGENT, DOC_LIVE, DOC_INBOX, DOC_PROVIDER, DOC_USAGE] {
            assert!(
                view.docs.contains_key(doc_kind),
                "root missing built-in doc `{doc_kind}`"
            );
        }

        (env, vec![ROOT_CONVERSATION_ID, other_a, other_b])
    })
    .await;
}

struct BlockedYieldContinueHook {
    yield_fired: Arc<AtomicBool>,
    after_run_count: Arc<AtomicUsize>,
    run_ends: Arc<Mutex<Vec<String>>>,
    harness: Harness,
}

impl ExtensionHooks for BlockedYieldContinueHook {
    fn on_yield<'a>(
        &'a self,
        _message: &'a AssistantMessage,
        ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<Option<YieldHookDecision>, ExtensionError>> {
        let fired = Arc::clone(&self.yield_fired);
        let harness = self.harness.clone();
        let cid = ctx.conversation_id();
        Box::pin(async move {
            if !fired.swap(true, Ordering::SeqCst) {
                let _ = harness
                    .submit(
                        cid,
                        input_draft(
                            "queued follow-up blocking continuation",
                            Some("req-block-cont"),
                            WhenBusy::FollowUp,
                            OnAbortPolicy::Keep,
                        ),
                    )
                    .await
                    .map_err(|err| ExtensionError::execution(err.to_string()))?;
                return Ok(Some(YieldHookDecision::Continue {
                    content: vec![UserContentBlock::text("should not be appended")],
                }));
            }
            Ok(None)
        })
    }

    fn after_run<'a>(
        &'a self,
        _summary: &'a RunSummary,
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<Vec<HookTaskRequest>, ExtensionError>> {
        let count = Arc::clone(&self.after_run_count);
        Box::pin(async move {
            let n = count.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                return Ok(vec![HookTaskRequest {
                    kind: "ext.after_run.drain".to_owned(),
                    input: json!({}),
                }]);
            }
            Ok(Vec::new())
        })
    }

    fn on_run_end<'a>(
        &'a self,
        end: &'a RunEnd,
        _ctx: &'a dyn RunEndContext,
    ) -> BoxFuture<'a, Result<(), ExtensionError>> {
        if let Ok(mut g) = self.run_ends.lock() {
            let tag = match end {
                RunEnd::Answered { .. } => "Answered".to_owned(),
                RunEnd::Unanswered { reason, .. } => format!("Unanswered:{reason}"),
                _ => "Other".to_owned(),
            };
            g.push(tag);
        }
        Box::pin(async { Ok(()) })
    }
}

struct BlockedYieldContinueExt {
    yield_fired: Arc<AtomicBool>,
    after_run_count: Arc<AtomicUsize>,
    drain_runs: Arc<AtomicUsize>,
    run_ends: Arc<Mutex<Vec<String>>>,
    harness: Harness,
}

impl ExtensionBundle for BlockedYieldContinueExt {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: "ext.blocked-yield-continue".to_owned(),
            version: 1,
            mandatory: false,
        }
    }

    fn hooks(&self) -> Option<Arc<dyn ExtensionHooks>> {
        Some(Arc::new(BlockedYieldContinueHook {
            yield_fired: Arc::clone(&self.yield_fired),
            after_run_count: Arc::clone(&self.after_run_count),
            run_ends: Arc::clone(&self.run_ends),
            harness: self.harness.clone(),
        }))
    }

    fn tasks(&self) -> Vec<Arc<dyn ExtensionTaskHandler>> {
        vec![Arc::new(SimpleCompleteTask {
            kind: "ext.after_run.drain",
            result: json!({ "drained": true }),
            runs: Arc::clone(&self.drain_runs),
        })]
    }
}

#[tokio::test]
async fn yield_continue_blocked_by_inbox_routes_through_after_run_drain_and_on_run_end() {
    TestEnv::run_scenario(HarnessSettings::default(), |env| async move {
        let after_run_count = Arc::new(AtomicUsize::new(0));
        let drain_runs = Arc::new(AtomicUsize::new(0));
        let run_ends = Arc::new(Mutex::new(Vec::new()));
        env.harness
            .register_extension(Arc::new(BlockedYieldContinueExt {
                yield_fired: Arc::new(AtomicBool::new(false)),
                after_run_count: Arc::clone(&after_run_count),
                drain_runs: Arc::clone(&drain_runs),
                run_ends: Arc::clone(&run_ends),
                harness: env.harness.clone(),
            }))
            .expect("register blocked yield ext");

        env.provider
            .push_response(Ok(text_response("first answer")));
        env.provider
            .push_response(Ok(text_response("follow-up answer")));

        let cid = env
            .harness
            .create_conversation(ConversationOwnership::Ownerless, None)
            .await
            .expect("create conv");
        let _ = env
            .harness
            .submit(
                cid,
                input_draft(
                    "initial prompt",
                    None,
                    WhenBusy::FollowUp,
                    OnAbortPolicy::Keep,
                ),
            )
            .await
            .expect("submit");
        env.harness.run_until_idle().await.expect("run until idle");

        assert_eq!(after_run_count.load(Ordering::SeqCst), 2);
        assert_eq!(drain_runs.load(Ordering::SeqCst), 1);
        let ends = run_ends.lock().expect("lock run_ends").clone();
        assert_eq!(ends, vec!["Answered".to_owned(), "Answered".to_owned()]);

        let view = env
            .harness
            .conversation_view(cid, ConversationWindow::default())
            .await
            .expect("conversation view");
        let combined = serde_json::to_string(&view.entries).expect("serialize entries");
        assert!(!combined.contains("should not be appended"));
        assert!(combined.contains("queued follow-up blocking continuation"));

        (env, cid)
    })
    .await;
}

struct QueueResetTool {
    harness: Harness,
}

impl ToolHandler for QueueResetTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "queue_reset".to_owned(),
            description: "queues a conversation reset while running".to_owned(),
            parameters_schema: json!({ "type": "object" }),
            replay_policy: ReplayPolicy::Safe,
            ..ToolDescriptor::default()
        }
    }

    fn execute<'a>(
        &'a self,
        _args: &'a JsonObject,
        ctx: &'a ToolExecutionContext<'a>,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        let harness = self.harness.clone();
        let cid = ctx.conversation_id();
        Box::pin(async move {
            let _ = harness
                .reset(cid, Some("reset during tool".to_owned()))
                .await
                .map_err(|err| ExtensionError::execution(err.to_string()))?;
            Ok(ToolExecutionOutput::text("queued reset"))
        })
    }
}

struct RunEndRecorderHook {
    run_ends: Arc<Mutex<Vec<String>>>,
}

impl ExtensionHooks for RunEndRecorderHook {
    fn on_run_end<'a>(
        &'a self,
        end: &'a RunEnd,
        _ctx: &'a dyn RunEndContext,
    ) -> BoxFuture<'a, Result<(), ExtensionError>> {
        if let Ok(mut g) = self.run_ends.lock() {
            let tag = match end {
                RunEnd::Answered { .. } => "Answered".to_owned(),
                RunEnd::Unanswered { reason, .. } => format!("Unanswered:{reason}"),
                _ => "Other".to_owned(),
            };
            g.push(tag);
        }
        Box::pin(async { Ok(()) })
    }
}

struct PostToolsResetExt {
    harness: Harness,
    run_ends: Arc<Mutex<Vec<String>>>,
}

impl ExtensionBundle for PostToolsResetExt {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: "ext.post-tools-reset".to_owned(),
            version: 1,
            mandatory: false,
        }
    }

    fn tools(&self) -> Vec<Arc<dyn ToolHandler>> {
        vec![Arc::new(QueueResetTool {
            harness: self.harness.clone(),
        })]
    }

    fn hooks(&self) -> Option<Arc<dyn ExtensionHooks>> {
        Some(Arc::new(RunEndRecorderHook {
            run_ends: Arc::clone(&self.run_ends),
        }))
    }
}

#[tokio::test]
async fn post_tools_reset_triggers_on_run_end_with_unanswered_reset() {
    TestEnv::run_scenario(HarnessSettings::default(), |env| async move {
        let run_ends = Arc::new(Mutex::new(Vec::new()));
        env.harness
            .register_extension(Arc::new(PostToolsResetExt {
                harness: env.harness.clone(),
                run_ends: Arc::clone(&run_ends),
            }))
            .expect("register post tools reset ext");

        env.provider.push_response(Ok(single_tool_turn(
            "call-reset-1",
            "queue_reset",
            &json!({}),
        )));

        let cid = env
            .harness
            .create_conversation(ConversationOwnership::Ownerless, None)
            .await
            .expect("create conv");
        let _ = env
            .harness
            .submit(
                cid,
                input_draft(
                    "run tool then reset",
                    None,
                    WhenBusy::FollowUp,
                    OnAbortPolicy::Keep,
                ),
            )
            .await
            .expect("submit");
        env.harness.run_until_idle().await.expect("run until idle");

        let ends = run_ends.lock().expect("lock run_ends").clone();
        assert_eq!(ends, vec!["Unanswered:reset".to_owned()]);
        let live = read_live_state(&env.harness, cid).await;
        assert_eq!(
            live.run_failure.as_ref().map(|f| f.reason),
            Some(pcode_harness_public::RunFailureReason::Reset)
        );
        (env, cid)
    })
    .await;
}

struct TurnLimitYieldTask;

impl ExtensionTaskHandler for TurnLimitYieldTask {
    fn kind(&self) -> &'static str {
        "ext.turn_limit.yield"
    }

    fn version(&self) -> u32 {
        1
    }

    fn initial_checkpoint(&self, _input: &JsonValue) -> Result<JsonValue, ExtensionError> {
        Ok(json!({ "phase": "run" }))
    }

    fn run_phase<'a>(
        &'a self,
        _input: &'a JsonValue,
        _checkpoint: &'a JsonValue,
        _wake: Option<&'a WakeReason>,
        runtime: &'a dyn ExtensionTaskRuntime,
    ) -> BoxFuture<'a, Result<ExtensionTaskStep, ExtensionError>> {
        Box::pin(async move {
            let cid = runtime.conversation_id();
            let mut batch = ExtensionCommitBatch::new();
            let _ = batch.admit_submission(
                cid,
                ExtensionSubmitDraft::Input {
                    content: vec![UserContentBlock::text("queued during yield task")],
                    request_id: Some("req-turn-limit-block".to_owned()),
                    when_busy: WhenBusy::FollowUp,
                    when_idle: WhenIdle::Start,
                    on_abort: OnAbortPolicy::Keep,
                    entry_kind: None,
                    entry_data: None,
                    notify: None,
                },
            );
            let outcome = TaskOutcome::Completed {
                result: json!({ "continue": "try to extend turn limit" }),
            };
            let _receipt = runtime
                .commit(
                    batch,
                    Some(ExtensionTaskStep::Terminal {
                        outcome: outcome.clone(),
                    }),
                )
                .await?;
            Ok(ExtensionTaskStep::Terminal { outcome })
        })
    }
}

struct NoopTool;

impl ToolHandler for NoopTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "noop_tool".to_owned(),
            description: "returns ok".to_owned(),
            parameters_schema: json!({ "type": "object" }),
            replay_policy: ReplayPolicy::Safe,
            ..ToolDescriptor::default()
        }
    }

    fn execute<'a>(
        &'a self,
        _args: &'a JsonObject,
        _ctx: &'a ToolExecutionContext<'a>,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        Box::pin(async { Ok(ToolExecutionOutput::text("ok")) })
    }
}

struct TurnLimitYieldHook {
    run_ends: Arc<Mutex<Vec<String>>>,
}

impl ExtensionHooks for TurnLimitYieldHook {
    fn on_yield<'a>(
        &'a self,
        _message: &'a AssistantMessage,
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<Option<YieldHookDecision>, ExtensionError>> {
        Box::pin(async {
            Ok(Some(YieldHookDecision::Tasks {
                tasks: vec![HookTaskRequest {
                    kind: "ext.turn_limit.yield".to_owned(),
                    input: json!({}),
                }],
            }))
        })
    }

    fn on_run_end<'a>(
        &'a self,
        end: &'a RunEnd,
        _ctx: &'a dyn RunEndContext,
    ) -> BoxFuture<'a, Result<(), ExtensionError>> {
        if let Ok(mut g) = self.run_ends.lock() {
            let tag = match end {
                RunEnd::Answered { .. } => "Answered".to_owned(),
                RunEnd::Unanswered { reason, .. } => format!("Unanswered:{reason}"),
                _ => "Other".to_owned(),
            };
            g.push(tag);
        }
        Box::pin(async { Ok(()) })
    }
}

struct TurnLimitYieldBlockedExt {
    run_ends: Arc<Mutex<Vec<String>>>,
}

impl ExtensionBundle for TurnLimitYieldBlockedExt {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: "ext.turn-limit-yield-blocked".to_owned(),
            version: 1,
            mandatory: false,
        }
    }

    fn tools(&self) -> Vec<Arc<dyn ToolHandler>> {
        vec![Arc::new(NoopTool)]
    }

    fn tasks(&self) -> Vec<Arc<dyn ExtensionTaskHandler>> {
        vec![Arc::new(TurnLimitYieldTask)]
    }

    fn hooks(&self) -> Option<Arc<dyn ExtensionHooks>> {
        Some(Arc::new(TurnLimitYieldHook {
            run_ends: Arc::clone(&self.run_ends),
        }))
    }
}

#[tokio::test]
async fn turn_limit_yield_blocked_by_inbox_triggers_on_run_end() {
    let settings = HarnessSettings {
        default_max_turns: NonZeroU32::new(1).expect("non-zero max turns"),
        ..HarnessSettings::default()
    };
    TestEnv::run_scenario(settings, |env| async move {
        let run_ends = Arc::new(Mutex::new(Vec::new()));
        env.harness
            .register_extension(Arc::new(TurnLimitYieldBlockedExt {
                run_ends: Arc::clone(&run_ends),
            }))
            .expect("register turn limit yield ext");

        env.provider
            .push_response(Ok(single_tool_turn("call-tl-1", "noop_tool", &json!({}))));
        env.provider
            .push_response(Ok(text_response("follow-up after turn limit")));

        let cid = env
            .harness
            .create_conversation(ConversationOwnership::Ownerless, None)
            .await
            .expect("create conv");
        let _ = env
            .harness
            .submit(
                cid,
                input_draft(
                    "hit turn limit",
                    None,
                    WhenBusy::FollowUp,
                    OnAbortPolicy::Keep,
                ),
            )
            .await
            .expect("submit");
        env.harness.run_until_idle().await.expect("run until idle");

        let ends = run_ends.lock().expect("lock run_ends").clone();
        assert!(
            ends.iter().any(|e| e == "Unanswered:turn_limit"),
            "expected Unanswered:turn_limit in {ends:?}"
        );
        (env, cid)
    })
    .await;
}

struct StreamingTruncTool;

impl ToolHandler for StreamingTruncTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "streaming_trunc".to_owned(),
            description: "streams more than output_limits and omits explicit output".to_owned(),
            parameters_schema: json!({ "type": "object" }),
            replay_policy: ReplayPolicy::Safe,
            output_limits: Some(ToolOutputLimits {
                max_bytes: Some(24),
                max_lines: Some(2),
                retain: OutputRetain::Tail,
            }),
            ..ToolDescriptor::default()
        }
    }

    fn execute<'a>(
        &'a self,
        _args: &'a JsonObject,
        ctx: &'a ToolExecutionContext<'a>,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        Box::pin(async move {
            ctx.report_output(
                "line-1-overflow-content\nline-2-overflow-content\nline-3-overflow\nline-4-tail\n"
                    .to_owned(),
                None,
            )
            .await?;
            Ok(ToolExecutionOutput::Result {
                output: None,
                structured_output: None,
                details: None,
                diagnostics: Vec::new(),
                usage: None,
                is_error: false,
                control: ToolControl::default(),
            })
        })
    }
}

struct InspectSlotAfterToolsHook {
    observed_drops: Arc<Mutex<Option<(ToolSlotStatus, usize, usize)>>>,
}

impl ExtensionHooks for InspectSlotAfterToolsHook {
    fn after_tools<'a>(
        &'a self,
        _assistant_entry: EntryId,
        _tool_results: &'a [EntryId],
        ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<AfterToolsDecision, ExtensionError>> {
        let observed = Arc::clone(&self.observed_drops);
        Box::pin(async move {
            let addr = DocumentAddress::try_new(
                DOC_LIVE,
                DocumentScopeKey::Conversation(ctx.conversation_id()),
                None,
            )
            .map_err(|err| ExtensionError::invalid_input(err.to_string()))?;
            if let Some(doc) = ctx.snapshot_doc(&addr).await?
                && let Ok(live) =
                    serde_json::from_value::<LiveState>(JsonValue::Object((*doc).clone()))
                && let Some(slot) = live.tools.first()
                && let Ok(mut g) = observed.lock()
            {
                *g = Some((slot.status, slot.dropped_bytes, slot.dropped_lines));
            }
            Ok(AfterToolsDecision::default())
        })
    }
}

struct StreamingTruncExt {
    observed_drops: Arc<Mutex<Option<(ToolSlotStatus, usize, usize)>>>,
}

impl ExtensionBundle for StreamingTruncExt {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: "ext.streaming-trunc".to_owned(),
            version: 1,
            mandatory: false,
        }
    }

    fn tools(&self) -> Vec<Arc<dyn ToolHandler>> {
        vec![Arc::new(StreamingTruncTool)]
    }

    fn hooks(&self) -> Option<Arc<dyn ExtensionHooks>> {
        Some(Arc::new(InspectSlotAfterToolsHook {
            observed_drops: Arc::clone(&self.observed_drops),
        }))
    }
}

#[tokio::test]
async fn streaming_tool_omitting_output_preserves_dropped_bytes_and_lines() {
    TestEnv::run_scenario(HarnessSettings::default(), |env| async move {
        let observed_drops = Arc::new(Mutex::new(None));
        env.harness
            .register_extension(Arc::new(StreamingTruncExt {
                observed_drops: Arc::clone(&observed_drops),
            }))
            .expect("register streaming trunc ext");

        env.provider.push_response(Ok(single_tool_turn(
            "call-trunc-1",
            "streaming_trunc",
            &json!({}),
        )));
        env.provider.push_response(Ok(text_response("trunc done")));

        let cid = env
            .harness
            .create_conversation(ConversationOwnership::Ownerless, None)
            .await
            .expect("create conv");
        let _ = env
            .harness
            .submit(
                cid,
                input_draft(
                    "stream output",
                    None,
                    WhenBusy::FollowUp,
                    OnAbortPolicy::Keep,
                ),
            )
            .await
            .expect("submit");
        env.harness.run_until_idle().await.expect("run until idle");

        let (status, dropped_bytes, dropped_lines) = observed_drops
            .lock()
            .expect("lock observed_drops")
            .expect("slot observed in after_tools");
        assert_eq!(status, ToolSlotStatus::Done);
        assert!(
            dropped_bytes > 0,
            "streaming dropped_bytes must be preserved on terminal commit, got {dropped_bytes}"
        );
        assert!(
            dropped_lines > 0,
            "streaming dropped_lines must be preserved on terminal commit, got {dropped_lines}"
        );

        (env, cid)
    })
    .await;
}

struct StreamingSkipTailTool;

impl ToolHandler for StreamingSkipTailTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "streaming_skip_tail".to_owned(),
            description: "streams a prefix then reports an upstream skip in Tail mode".to_owned(),
            parameters_schema: json!({ "type": "object" }),
            replay_policy: ReplayPolicy::Safe,
            output_limits: Some(ToolOutputLimits {
                max_bytes: Some(128),
                max_lines: Some(16),
                retain: OutputRetain::Tail,
            }),
            ..ToolDescriptor::default()
        }
    }

    fn execute<'a>(
        &'a self,
        _args: &'a JsonObject,
        ctx: &'a ToolExecutionContext<'a>,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        Box::pin(async move {
            ctx.report_output("old-line-1\nold-line-2\n".to_owned(), None)
                .await?;
            ctx.report_output(
                "tail-line\n".to_owned(),
                Some(pcode_extension::OutputSkip {
                    bytes: 100,
                    lines: 5,
                    ends_with_newline: true,
                }),
            )
            .await?;
            Ok(ToolExecutionOutput::Result {
                output: None,
                structured_output: None,
                details: None,
                diagnostics: Vec::new(),
                usage: None,
                is_error: false,
                control: ToolControl::default(),
            })
        })
    }
}

struct StreamingSkipTailExt {
    observed_drops: Arc<Mutex<Option<(ToolSlotStatus, usize, usize)>>>,
}

impl ExtensionBundle for StreamingSkipTailExt {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: "ext.streaming-skip-tail".to_owned(),
            version: 1,
            mandatory: false,
        }
    }

    fn tools(&self) -> Vec<Arc<dyn ToolHandler>> {
        vec![Arc::new(StreamingSkipTailTool)]
    }

    fn hooks(&self) -> Option<Arc<dyn ExtensionHooks>> {
        Some(Arc::new(InspectSlotAfterToolsHook {
            observed_drops: Arc::clone(&self.observed_drops),
        }))
    }
}

#[tokio::test]
async fn streaming_tail_skip_accounts_for_cleared_prior_buffer_bytes_and_lines() {
    TestEnv::run_scenario(HarnessSettings::default(), |env| async move {
        let observed_drops = Arc::new(Mutex::new(None));
        env.harness
            .register_extension(Arc::new(StreamingSkipTailExt {
                observed_drops: Arc::clone(&observed_drops),
            }))
            .expect("register streaming skip tail ext");

        env.provider.push_response(Ok(single_tool_turn(
            "call-skip-tail-1",
            "streaming_skip_tail",
            &json!({}),
        )));
        env.provider.push_response(Ok(text_response("skip done")));

        let cid = env
            .harness
            .create_conversation(ConversationOwnership::Ownerless, None)
            .await
            .expect("create conv");
        let _ = env
            .harness
            .submit(
                cid,
                input_draft(
                    "stream skip tail",
                    None,
                    WhenBusy::FollowUp,
                    OnAbortPolicy::Keep,
                ),
            )
            .await
            .expect("submit");
        env.harness.run_until_idle().await.expect("run until idle");

        let (status, dropped_bytes, dropped_lines) = observed_drops
            .lock()
            .expect("lock observed_drops")
            .expect("slot observed in after_tools");
        assert_eq!(status, ToolSlotStatus::Done, "tool slot must be Done");
        assert_eq!(
            dropped_bytes, 122,
            "Tail skip must include bytes cleared from prior buffer"
        );
        assert_eq!(
            dropped_lines, 7,
            "Tail skip must include lines cleared from prior buffer"
        );

        (env, cid)
    })
    .await;
}

async fn collect_hook_entries(
    ctx: &dyn HookContext,
    order: ScanOrder,
    limit: usize,
) -> Result<Vec<EntryId>, ExtensionError> {
    let mut ids = Vec::new();
    let mut cursor = None;
    loop {
        let page = ctx
            .list_entries(&EntryPageQuery {
                min_entry_id: None,
                max_entry_id: None,
                order,
                limit,
                cursor,
            })
            .await?;
        ids.extend(page.items.iter().map(|e| e.id));
        match page.next {
            Some(next) => cursor = Some(next),
            None => break,
        }
    }
    Ok(ids)
}

async fn collect_tool_conv_entries(
    ctx: &ToolExecutionContext<'_>,
    cid: ConversationId,
    order: ScanOrder,
    limit: usize,
) -> Result<Vec<EntryId>, ExtensionError> {
    let mut ids = Vec::new();
    let mut cursor = None;
    loop {
        let page = ctx
            .conversation_entries(
                cid,
                &EntryPageQuery {
                    min_entry_id: None,
                    max_entry_id: None,
                    order,
                    limit,
                    cursor,
                },
            )
            .await?;
        ids.extend(page.items.iter().map(|e| e.id));
        match page.next {
            Some(next) => cursor = Some(next),
            None => break,
        }
    }
    Ok(ids)
}

async fn collect_run_end_entries(
    ctx: &dyn RunEndContext,
    order: ScanOrder,
    limit: usize,
) -> Result<Vec<EntryId>, ExtensionError> {
    let mut ids = Vec::new();
    let mut cursor = None;
    loop {
        let page = ctx
            .list_entries(&EntryPageQuery {
                min_entry_id: None,
                max_entry_id: None,
                order,
                limit,
                cursor,
            })
            .await?;
        ids.extend(page.items.iter().map(|e| e.id));
        match page.next {
            Some(next) => cursor = Some(next),
            None => break,
        }
    }
    Ok(ids)
}

#[derive(Default)]
struct ForkScanObservations {
    hook_asc: Vec<EntryId>,
    hook_desc: Vec<EntryId>,
    provider_hook_asc: Vec<EntryId>,
    provider_hook_desc: Vec<EntryId>,
    tool_asc: Vec<EntryId>,
    tool_desc: Vec<EntryId>,
    run_end_asc: Vec<EntryId>,
    run_end_desc: Vec<EntryId>,
}

struct ForkInspectTool {
    target_cid: Arc<Mutex<Option<ConversationId>>>,
    obs: Arc<Mutex<ForkScanObservations>>,
}

impl ToolHandler for ForkInspectTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "fork_inspect".to_owned(),
            description: "reads conversation_entries across fork boundary".to_owned(),
            parameters_schema: json!({ "type": "object" }),
            replay_policy: ReplayPolicy::Safe,
            ..ToolDescriptor::default()
        }
    }

    fn execute<'a>(
        &'a self,
        _args: &'a JsonObject,
        ctx: &'a ToolExecutionContext<'a>,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        let target_cid = Arc::clone(&self.target_cid);
        let obs = Arc::clone(&self.obs);
        Box::pin(async move {
            let cid = target_cid
                .lock()
                .ok()
                .and_then(|g| *g)
                .unwrap_or_else(|| ctx.conversation_id());
            let asc = collect_tool_conv_entries(ctx, cid, ScanOrder::Ascending, 2).await?;
            let desc = collect_tool_conv_entries(ctx, cid, ScanOrder::Descending, 2).await?;
            if let Ok(mut g) = obs.lock() {
                g.tool_asc = asc;
                g.tool_desc = desc;
            }
            Ok(ToolExecutionOutput::text("inspected"))
        })
    }
}

struct ForkInspectHook {
    target_cid: Arc<Mutex<Option<ConversationId>>>,
    obs: Arc<Mutex<ForkScanObservations>>,
}

impl ExtensionHooks for ForkInspectHook {
    fn before_request<'a>(
        &'a self,
        messages: Vec<ModelMessage>,
        ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<Vec<ModelMessage>, ExtensionError>> {
        let target_cid = Arc::clone(&self.target_cid);
        let obs = Arc::clone(&self.obs);
        Box::pin(async move {
            if target_cid.lock().ok().and_then(|g| *g) == Some(ctx.conversation_id()) {
                let asc = collect_hook_entries(ctx, ScanOrder::Ascending, 2).await?;
                let desc = collect_hook_entries(ctx, ScanOrder::Descending, 2).await?;
                if let Ok(mut g) = obs.lock()
                    && g.hook_asc.is_empty()
                {
                    g.hook_asc = asc;
                    g.hook_desc = desc;
                }
            }
            Ok(messages)
        })
    }

    fn before_provider_request<'a>(
        &'a self,
        _model: &'a pcode_extension::ModelInfo,
        payload: JsonValue,
        ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<JsonValue, ExtensionError>> {
        let target_cid = Arc::clone(&self.target_cid);
        let obs = Arc::clone(&self.obs);
        Box::pin(async move {
            if target_cid.lock().ok().and_then(|g| *g) == Some(ctx.conversation_id()) {
                let asc = collect_hook_entries(ctx, ScanOrder::Ascending, 2).await?;
                let desc = collect_hook_entries(ctx, ScanOrder::Descending, 2).await?;
                if let Ok(mut g) = obs.lock()
                    && g.provider_hook_asc.is_empty()
                {
                    g.provider_hook_asc = asc;
                    g.provider_hook_desc = desc;
                }
            }
            Ok(payload)
        })
    }

    fn on_run_end<'a>(
        &'a self,
        _end: &'a RunEnd,
        ctx: &'a dyn RunEndContext,
    ) -> BoxFuture<'a, Result<(), ExtensionError>> {
        let target = self.target_cid.lock().ok().and_then(|g| *g);
        let obs = Arc::clone(&self.obs);
        Box::pin(async move {
            if target == Some(ctx.conversation_id()) {
                let asc = collect_run_end_entries(ctx, ScanOrder::Ascending, 2)
                    .await
                    .unwrap_or_default();
                let desc = collect_run_end_entries(ctx, ScanOrder::Descending, 2)
                    .await
                    .unwrap_or_default();
                if let Ok(mut g) = obs.lock() {
                    g.run_end_asc = asc;
                    g.run_end_desc = desc;
                }
            }
            Ok(())
        })
    }
}

struct ForkInspectExt {
    target_cid: Arc<Mutex<Option<ConversationId>>>,
    obs: Arc<Mutex<ForkScanObservations>>,
}

impl ExtensionBundle for ForkInspectExt {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: "ext.fork-inspect".to_owned(),
            version: 1,
            mandatory: false,
        }
    }

    fn tools(&self) -> Vec<Arc<dyn ToolHandler>> {
        vec![Arc::new(ForkInspectTool {
            target_cid: Arc::clone(&self.target_cid),
            obs: Arc::clone(&self.obs),
        })]
    }

    fn hooks(&self) -> Option<Arc<dyn ExtensionHooks>> {
        Some(Arc::new(ForkInspectHook {
            target_cid: Arc::clone(&self.target_cid),
            obs: Arc::clone(&self.obs),
        }))
    }
}

fn assert_fork_scan_observations(
    recorded: &ForkScanObservations,
    inherited_ids: &[EntryId],
    post_fork_parent_ids: &[EntryId],
    expected_final_asc: &[EntryId],
) {
    let expected_final_desc: Vec<EntryId> = expected_final_asc.iter().rev().copied().collect();
    assert!(
        recorded.hook_asc.starts_with(inherited_ids),
        "HookContext::list_entries Asc must include parent entries before fork"
    );
    assert_eq!(
        recorded.hook_asc.iter().rev().copied().collect::<Vec<_>>(),
        recorded.hook_desc,
        "HookContext::list_entries Desc must mirror Asc"
    );
    for excluded in post_fork_parent_ids {
        assert!(
            !recorded.hook_asc.contains(excluded),
            "HookContext::list_entries must exclude post-fork parent entry"
        );
        assert!(
            !recorded.provider_hook_asc.contains(excluded),
            "OwnedGenerationHookContext::list_entries must exclude post-fork parent entry"
        );
        assert!(
            !recorded.tool_asc.contains(excluded),
            "ToolExecutionContext::conversation_entries must exclude post-fork parent entry"
        );
        assert!(
            !recorded.run_end_asc.contains(excluded),
            "RunEndContext::list_entries must exclude post-fork parent entry"
        );
    }
    assert!(
        recorded.provider_hook_asc.starts_with(inherited_ids),
        "OwnedGenerationHookContext::list_entries Asc must include parent entries before fork"
    );
    assert_eq!(
        recorded
            .provider_hook_asc
            .iter()
            .rev()
            .copied()
            .collect::<Vec<_>>(),
        recorded.provider_hook_desc,
        "OwnedGenerationHookContext::list_entries Desc must mirror Asc"
    );
    assert!(
        recorded.tool_asc.starts_with(inherited_ids),
        "ToolExecutionContext::conversation_entries Asc must include parent entries before fork"
    );
    assert_eq!(
        recorded.tool_asc.iter().rev().copied().collect::<Vec<_>>(),
        recorded.tool_desc,
        "ToolExecutionContext::conversation_entries Desc must mirror Asc"
    );
    assert_eq!(
        recorded.run_end_asc, expected_final_asc,
        "RunEndContext::list_entries Asc must match full fork view"
    );
    assert_eq!(
        recorded.run_end_desc, expected_final_desc,
        "RunEndContext::list_entries Desc must match reversed fork view"
    );
}

async fn setup_forked_parent(
    env: &TestEnv,
) -> Result<(ConversationId, EntryId, Vec<EntryId>, Vec<EntryId>), pcode_harness_domain::HarnessError>
{
    env.provider
        .push_response(Ok(text_response("parent answer 1")));
    env.provider
        .push_response(Ok(text_response("parent answer 2")));

    let parent_cid = env
        .harness
        .create_conversation(ConversationOwnership::Ownerless, None)
        .await?;
    let _ = env
        .harness
        .submit(
            parent_cid,
            input_draft(
                "parent turn 1",
                None,
                WhenBusy::FollowUp,
                OnAbortPolicy::Keep,
            ),
        )
        .await?;
    env.harness.run_until_idle().await?;

    let parent_after_t1 = env
        .harness
        .conversation_view(parent_cid, ConversationWindow::default())
        .await?;
    let fork_point = parent_after_t1
        .entries
        .last()
        .map(|e| e.id)
        .ok_or_else(|| {
            pcode_harness_domain::HarnessError::Session(
                pcode_durable_engine::SessionError::InvalidTaskState {
                    detail: "missing parent turn 1 entry".to_owned(),
                },
            )
        })?;
    let inherited_ids: Vec<EntryId> = parent_after_t1.entries.iter().map(|e| e.id).collect();

    let _ = env
        .harness
        .submit(
            parent_cid,
            input_draft(
                "parent turn 2",
                None,
                WhenBusy::FollowUp,
                OnAbortPolicy::Keep,
            ),
        )
        .await?;
    env.harness.run_until_idle().await?;

    let parent_after_t2 = env
        .harness
        .conversation_view(parent_cid, ConversationWindow::default())
        .await?;
    let post_fork_parent_ids: Vec<EntryId> = parent_after_t2
        .entries
        .iter()
        .filter(|e| e.id > fork_point)
        .map(|e| e.id)
        .collect();
    Ok((parent_cid, fork_point, inherited_ids, post_fork_parent_ids))
}

#[tokio::test]
async fn fork_aware_list_entries_and_conversation_entries_traverse_parent_chain() {
    TestEnv::run_multi_scenario(HarnessSettings::default(), |env| async move {
        let target_cid = Arc::new(Mutex::new(None));
        let obs = Arc::new(Mutex::new(ForkScanObservations::default()));
        env.harness
            .register_extension(Arc::new(ForkInspectExt {
                target_cid: Arc::clone(&target_cid),
                obs: Arc::clone(&obs),
            }))
            .expect("register fork inspect ext");

        let (parent_cid, fork_point, inherited_ids, post_fork_parent_ids) =
            setup_forked_parent(&env)
                .await
                .expect("setup forked parent");
        assert!(inherited_ids.len() >= 2);
        assert_eq!(post_fork_parent_ids.len(), 2);

        let fork_cid = env
            .harness
            .fork_conversation(parent_cid, fork_point, ConversationOwnership::Ownerless)
            .await
            .expect("fork conversation");
        *target_cid.lock().expect("lock target_cid") = Some(fork_cid);

        env.provider.push_response(Ok(single_tool_turn(
            "call-fork-1",
            "fork_inspect",
            &json!({}),
        )));
        env.provider.push_response(Ok(text_response("fork answer")));

        let _ = env
            .harness
            .submit(
                fork_cid,
                input_draft("fork turn 1", None, WhenBusy::FollowUp, OnAbortPolicy::Keep),
            )
            .await
            .expect("submit fork turn");
        env.harness.run_until_idle().await.expect("run fork turn");

        let fork_view = env
            .harness
            .conversation_view(fork_cid, ConversationWindow::default())
            .await
            .expect("fork final view");
        let expected_final_asc: Vec<EntryId> = fork_view.entries.iter().map(|e| e.id).collect();
        {
            let recorded = obs.lock().expect("lock obs");
            assert_fork_scan_observations(
                &recorded,
                &inherited_ids,
                &post_fork_parent_ids,
                &expected_final_asc,
            );
        }

        env.harness
            .wait_for_session_idle_with_scope(AbortScope::IncludeBackground)
            .await
            .expect("wait session idle");
        (env, vec![parent_cid, fork_cid])
    })
    .await;
}

struct StaleBoundaryOutcome {
    old_eid: EntryId,
    new_head_eid: EntryId,
    stale_sub_id: pcode_durable_engine::SubmissionId,
    placed_first_entry: Option<EntryId>,
    merged_active_start: Option<EntryId>,
}

fn seed_stale_write_and_apply_boundary(
    w: &mut pcode_durable_engine::WriteTx<'_>,
    cid: ConversationId,
) -> Result<StaleBoundaryOutcome, pcode_durable_engine::SessionError> {
    let old_eid = w.append_entry(
        cid,
        EntryDraft {
            kind: "custom.note".to_owned(),
            model: None,
            data: Some(json!({ "seq": 1 })),
            head: None,
            edits: Vec::new(),
            by_task_id: None,
        },
    )?;
    let new_head_eid = w.append_entry(
        cid,
        EntryDraft {
            kind: "sys.reset".to_owned(),
            model: None,
            data: Some(json!({ "seq": 2 })),
            head: Some(EntryHead::SelfEntry),
            edits: Vec::new(),
            by_task_id: None,
        },
    )?;
    let stale_draft = EntryDraft {
        kind: "custom.compaction".to_owned(),
        model: None,
        data: Some(json!({ "stale": true })),
        head: Some(EntryHead::Entry(old_eid)),
        edits: Vec::new(),
        by_task_id: None,
    };
    let stale_sub_id = w.alloc_submission_id()?;
    w.upsert_submission(SubmissionRecord {
        id: stale_sub_id,
        conversation_id: cid,
        kind: "write".to_owned(),
        request_id: None,
        status: SubmissionStatus::Queued,
        data: json!({}),
    })?;
    let mut inbox = InboxState {
        items: vec![InboxItem::Write {
            id: stale_sub_id,
            entry: encode_entry_draft(&stale_draft),
        }],
    };
    let addr = DocumentAddress::try_new(DOC_INBOX, DocumentScopeKey::Conversation(cid), None)
        .map_err(|err| pcode_durable_engine::SessionError::InvalidTaskState {
            detail: err.to_string(),
        })?;
    if let Some(doc_id) = w.find_doc_id(&addr)?
        && let Ok(inbox_val) = serde_json::to_value(&inbox)
    {
        w.change_doc(doc_id, &inbox_doc_spec(), move |c| {
            *c.state_mut() = inbox_val;
            Ok(())
        })?;
    }
    let mut stale_active_start = Some(old_eid);
    let settings = HarnessSettings::default();
    let applied = apply_boundary_in_tx(
        w,
        &mut inbox,
        &mut stale_active_start,
        &BoundaryParams {
            conversation_id: cid,
            boundary: BoundaryKind::Final,
            settings: &settings,
            now_ms: 10_000,
            by_task_id: None,
        },
    )?;
    Ok(StaleBoundaryOutcome {
        old_eid,
        new_head_eid,
        stale_sub_id,
        placed_first_entry: applied.first_entry_id,
        merged_active_start: stale_active_start,
    })
}

#[tokio::test]
async fn apply_boundary_in_tx_merges_latest_active_head_to_reject_stale_writes() {
    TestEnv::run_scenario(HarnessSettings::default(), |env| async move {
        let cid = env
            .harness
            .create_conversation(ConversationOwnership::Ownerless, None)
            .await
            .expect("create conv");

        let outcome = env
            .harness
            .session()
            .commit(CommitOptions::default(), move |tx| {
                tx.write(move |w| seed_stale_write_and_apply_boundary(w, cid))
            })
            .await
            .expect("commit boundary test");

        assert!(outcome.new_head_eid > outcome.old_eid);
        assert!(outcome.placed_first_entry.is_none());
        assert_eq!(outcome.merged_active_start, Some(outcome.new_head_eid));
        let sub = env
            .harness
            .session()
            .get_submission(outcome.stale_sub_id)
            .await
            .expect("get stale submission")
            .expect("submission exists");
        assert_eq!(sub.status, SubmissionStatus::Unanswered);
        assert_eq!(
            sub.data.get("reason").and_then(JsonValue::as_str),
            Some("stale")
        );
        (env, cid)
    })
    .await;
}
