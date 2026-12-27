use super::{CountingStorage, ScriptedProvider, StrictReporter, bind_matrix_case, router_with};
use crate::support::{
    SqliteStorage, all_entries, all_tasks, assert_harness_invariants, input_draft,
    single_tool_turn, text_response,
};
use pcode_backend_core::SimClock;
use pcode_contracts_core::{
    AbortScope, BoxFuture, ConversationId, ConversationOwner, ConversationRecord, EntryDraft,
    EntryId, SignalKey, SignalSpec, TaskEnvelopeState, TaskOutcome, TaskStatus, WakeReason,
};
use pcode_delta::{JsonObject, JsonValue};
use pcode_durable_core::Storage;
use pcode_durable_engine::{
    CommitOptions, ConversationOwnership, DocumentAddress, DocumentScopeKey, TaskCreateOptions,
    TaskOwnership,
};
use pcode_extension::{
    AgentPatch, BatchConversationTarget, ExtensionBundle, ExtensionCommitBatch,
    ExtensionCommitReceipt, ExtensionError, ExtensionHooks, ExtensionMetadata,
    ExtensionTaskHandler, ExtensionTaskRuntime, ExtensionTaskStep, FieldPatch, NextTool,
    ReplayPolicy, RunEnd, RunEndContext, ToolDescriptor, ToolExecutionContext, ToolExecutionOutput,
    ToolHandler, ToolPark, ToolWrapContext, ToolWrapper,
};
use pcode_harness_adapters::{Harness, HarnessHostOptions};
use pcode_harness_domain::{
    AssistantContentBlock, AssistantMessage, AssistantStopReason, DOC_AGENT, ENTRY_USER,
    ModelMessage, ModelUsage, TASK_COMPACTION,
};
use pcode_harness_public::{
    AgentState, CompactionSettings, HarnessSettings, OnAbortPolicy, WhenBusy,
};
use serde_json::json;
use std::num::NonZeroU32;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::{Notify, oneshot};

async fn read_agent_state(harness: &Harness, cid: ConversationId) -> AgentState {
    let addr = DocumentAddress::try_new(DOC_AGENT, DocumentScopeKey::Conversation(cid), None)
        .expect("valid sys.agent address");
    let doc = harness
        .session()
        .snapshot_doc(&addr)
        .await
        .expect("read sys.agent")
        .expect("sys.agent doc exists");
    serde_json::from_value(JsonValue::Object((*doc).clone())).expect("decode AgentState")
}

struct WriteOpsTask {
    root_cid: ConversationId,
    fork_at: EntryId,
    receipt_tx: Arc<Mutex<Option<oneshot::Sender<ExtensionCommitReceipt>>>>,
    neg_rejected: Arc<AtomicBool>,
}

impl ExtensionTaskHandler for WriteOpsTask {
    fn kind(&self) -> &'static str {
        "ext.write_ops.complete"
    }

    fn version(&self) -> u32 {
        1
    }

    fn initial_checkpoint(&self, _input: &JsonValue) -> Result<JsonValue, ExtensionError> {
        Ok(json!({ "phase": "run" }))
    }

    #[expect(
        clippy::too_many_lines,
        reason = "commits invalid rollback batches followed by all 5 new ExtensionWriteOp variants atomically"
    )]
    fn run_phase<'a>(
        &'a self,
        _input: &'a JsonValue,
        _checkpoint: &'a JsonValue,
        _wake: Option<&'a WakeReason>,
        runtime: &'a dyn ExtensionTaskRuntime,
    ) -> BoxFuture<'a, Result<ExtensionTaskStep, ExtensionError>> {
        let root_cid = self.root_cid;
        let fork_at = self.fork_at;
        let receipt_tx = Arc::clone(&self.receipt_tx);
        let neg_rejected = Arc::clone(&self.neg_rejected);
        Box::pin(async move {
            let mut bad_batch: ExtensionCommitBatch = serde_json::from_value(json!({
                "ops": [
                    {
                        "op": "createOwnedConversation"
                    },
                    {
                        "op": "recordUsage",
                        "conversation": { "target": "existing", "id": root_cid.get() },
                        "usage": { "inputTokens": 999, "outputTokens": 999, "totalTokens": 1998 },
                        "source": "must-rollback"
                    },
                    {
                        "op": "appendCustomEntry",
                        "conversation": { "target": "created", "id": 1 },
                        "draft": { "kind": "app.oob", "edits": [] }
                    }
                ]
            }))
            .expect("deserialize crafted out-of-bounds LocalConvRef batch");
            let oob_err = runtime.commit(bad_batch, None).await.is_err();

            bad_batch = serde_json::from_value(json!({
                "ops": [
                    {
                        "op": "upsertCustomDoc",
                        "address": {
                            "kind": "app.must-rollback",
                            "scope": { "kind": "conversation", "id": root_cid.get() }
                        },
                        "value": { "leaked": true }
                    },
                    {
                        "op": "patchAgent",
                        "conversation": { "target": "created", "id": 0 },
                        "patch": { "cwd": "/bad" }
                    }
                ]
            }))
            .expect("deserialize crafted forward-ref batch");
            let fwd_err = runtime.commit(bad_batch, None).await.is_err();
            neg_rejected.store(oob_err && fwd_err, Ordering::SeqCst);

            let mut batch = ExtensionCommitBatch::new();
            let ref0 = batch.create_owned_conversation(
                Some(AgentPatch {
                    max_turns: FieldPatch::Set(NonZeroU32::new(11).expect("non-zero 11")),
                    ..AgentPatch::default()
                }),
                None,
            );
            let ref1 = batch.fork_conversation(
                BatchConversationTarget::Existing(root_cid),
                fork_at,
                Some(AgentPatch {
                    max_turns: FieldPatch::Set(NonZeroU32::new(22).expect("non-zero 22")),
                    ..AgentPatch::default()
                }),
                None,
            );
            let ref2 = batch.fork_conversation(
                BatchConversationTarget::Created(ref1),
                fork_at,
                Some(AgentPatch {
                    max_turns: FieldPatch::Set(NonZeroU32::new(33).expect("non-zero 33")),
                    ..AgentPatch::default()
                }),
                None,
            );
            let _ = batch.patch_agent(
                ref0,
                AgentPatch {
                    cwd: FieldPatch::Set("/patched-ref0".to_owned()),
                    ..AgentPatch::default()
                },
            );
            let _ = batch.record_usage(
                ref0,
                ModelUsage {
                    input_tokens: 100,
                    output_tokens: 25,
                    total_tokens: 125,
                    ..ModelUsage::default()
                },
                Some("ext-meter".to_owned()),
            );
            let _ = batch.request_compaction(ref1);
            let _ = batch.append_custom_entry(
                ref2,
                EntryDraft {
                    kind: "app.chained-fork-note".to_owned(),
                    model: None,
                    data: Some(json!({ "fromRef": ref1.index() })),
                    head: None,
                    edits: Vec::new(),
                    by_task_id: None,
                },
            );
            let receipt = runtime
                .commit(
                    batch,
                    Some(ExtensionTaskStep::Terminal {
                        outcome: TaskOutcome::Completed {
                            result: json!({ "ok": true }),
                        },
                    }),
                )
                .await?;
            if let Ok(mut tx_slot) = receipt_tx.lock()
                && let Some(tx) = tx_slot.take()
                && tx.send(receipt).is_err()
            {}
            Ok(ExtensionTaskStep::Terminal {
                outcome: TaskOutcome::Completed {
                    result: json!({ "ok": true }),
                },
            })
        })
    }
}

struct WriteOpsAbortTask {
    target_cid: ConversationId,
}

impl ExtensionTaskHandler for WriteOpsAbortTask {
    fn kind(&self) -> &'static str {
        "ext.write_ops.abort"
    }

    fn version(&self) -> u32 {
        1
    }

    fn initial_checkpoint(&self, _input: &JsonValue) -> Result<JsonValue, ExtensionError> {
        Ok(json!({ "phase": "abort" }))
    }

    fn run_phase<'a>(
        &'a self,
        _input: &'a JsonValue,
        _checkpoint: &'a JsonValue,
        _wake: Option<&'a WakeReason>,
        runtime: &'a dyn ExtensionTaskRuntime,
    ) -> BoxFuture<'a, Result<ExtensionTaskStep, ExtensionError>> {
        let target_cid = self.target_cid;
        Box::pin(async move {
            let mut batch = ExtensionCommitBatch::new();
            let _ = batch.request_abort(target_cid, AbortScope::ForegroundOnly);
            let _receipt = runtime
                .commit(
                    batch,
                    Some(ExtensionTaskStep::Terminal {
                        outcome: TaskOutcome::Completed {
                            result: json!({ "aborted": true }),
                        },
                    }),
                )
                .await?;
            Ok(ExtensionTaskStep::Terminal {
                outcome: TaskOutcome::Completed {
                    result: json!({ "aborted": true }),
                },
            })
        })
    }
}

struct WriteOpsExt {
    root_cid: ConversationId,
    fork_at: EntryId,
    receipt_tx: Arc<Mutex<Option<oneshot::Sender<ExtensionCommitReceipt>>>>,
    neg_rejected: Arc<AtomicBool>,
    abort_target: ConversationId,
}

impl ExtensionBundle for WriteOpsExt {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: "ext.write-ops".to_owned(),
            version: 1,
            mandatory: false,
        }
    }

    fn tasks(&self) -> Vec<Arc<dyn ExtensionTaskHandler>> {
        vec![
            Arc::new(WriteOpsTask {
                root_cid: self.root_cid,
                fork_at: self.fork_at,
                receipt_tx: Arc::clone(&self.receipt_tx),
                neg_rejected: Arc::clone(&self.neg_rejected),
            }),
            Arc::new(WriteOpsAbortTask {
                target_cid: self.abort_target,
            }),
        ]
    }
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "verifies all 5 new ExtensionWriteOp variants plus crafted LocalConvRef rollback atomicity"
)]
async fn extension_write_ops_complete_and_reject_invalid_local_conv_ref() {
    bind_matrix_case("HARNESS-L2-EXT-WRITE-OPS-COMPLETE");
    let sqlite: Arc<dyn Storage> =
        Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    let clock = Arc::new(SimClock::new(10_000));
    let provider = ScriptedProvider::new(128_000);
    let reporter = StrictReporter::strict();
    let harness = Harness::open_with_options(
        sqlite,
        clock,
        router_with(Arc::clone(&provider)),
        HarnessSettings::default(),
        HarnessHostOptions {
            on_wake: None,
            on_report: Some(reporter.callback()),
        },
    )
    .expect("open harness");

    let root_cid = harness.root().await.expect("root conv");
    provider.push_response(Ok(text_response("seed answer")));
    let seed_sub = harness
        .submit(
            root_cid,
            input_draft(
                "seed prompt",
                None,
                WhenBusy::FollowUp,
                OnAbortPolicy::Withdraw,
            ),
        )
        .await
        .expect("submit seed");
    let _seed_done = harness
        .wait_submission(seed_sub.submission_id)
        .await
        .expect("wait seed");
    harness.wait_for_idle(root_cid).await.expect("root idle");
    let fork_at = all_entries(&harness, root_cid)
        .await
        .last()
        .expect("root has seed entries")
        .id;

    let busy_cid = harness
        .create_conversation(ConversationOwnership::Ownerless, None)
        .await
        .expect("create busy conv");
    let (receipt_tx, receipt_rx) = oneshot::channel();
    let receipt_tx = Arc::new(Mutex::new(Some(receipt_tx)));
    let neg_rejected = Arc::new(AtomicBool::new(false));
    harness
        .register_extension(Arc::new(WriteOpsExt {
            root_cid,
            fork_at,
            receipt_tx: Arc::clone(&receipt_tx),
            neg_rejected: Arc::clone(&neg_rejected),
            abort_target: busy_cid,
        }))
        .expect("register write ops ext");

    let ops_tid = harness
        .session()
        .commit(CommitOptions::default(), move |tx| {
            tx.write(|w| {
                w.create_task(
                    "ext.write_ops.complete",
                    1,
                    json!({}),
                    json!({ "phase": "run" }),
                    &TaskCreateOptions {
                        ownership: TaskOwnership::Conversation,
                        conversation_id: root_cid,
                        background: false,
                        abandon_on_restart: false,
                    },
                )
            })
        })
        .await
        .expect("seed write ops task");
    let ops_outcome = harness
        .wait_for_task(ops_tid)
        .await
        .expect("wait write ops task");
    assert!(
        ops_outcome.is_completed(),
        "write ops task must complete cleanly, got: {ops_outcome:?}"
    );
    assert!(
        neg_rejected.load(Ordering::SeqCst),
        "crafted out-of-bounds and forward LocalConvRef JSON batches must be rejected"
    );

    let root_usage = harness.usage(root_cid).await.expect("read root usage");
    assert!(
        !root_usage.tools.contains_key("must-rollback"),
        "rejected batch must not leave partial RecordUsage writes on root conversation"
    );
    let rolled_back_addr = DocumentAddress::try_new(
        "app.must-rollback",
        DocumentScopeKey::Conversation(root_cid),
        None,
    )
    .expect("valid rollback address");
    assert!(
        harness
            .session()
            .snapshot_doc(&rolled_back_addr)
            .await
            .expect("read rollback doc")
            .is_none(),
        "rejected batch must not leave partial UpsertCustomDoc writes"
    );

    let receipt = tokio::time::timeout(std::time::Duration::from_secs(5), receipt_rx)
        .await
        .expect("receipt channel must resolve promptly")
        .expect("receipt recorded");
    assert_eq!(
        receipt.created_conversations.len(),
        3,
        "CreateOwnedConversation + 2 ForkConversation must yield exactly 3 conversations in order"
    );
    let (Some(&cid0), Some(&cid1), Some(&cid2)) = (
        receipt.created_conversations.first(),
        receipt.created_conversations.get(1),
        receipt.created_conversations.get(2),
    ) else {
        panic!("expected 3 created conversations");
    };

    let conv0 = harness
        .session()
        .get_conversation(cid0)
        .await
        .expect("get conv0")
        .expect("conv0 exists");
    let conv1 = harness
        .session()
        .get_conversation(cid1)
        .await
        .expect("get conv1")
        .expect("conv1 exists");
    let conv2 = harness
        .session()
        .get_conversation(cid2)
        .await
        .expect("get conv2")
        .expect("conv2 exists");
    assert!(conv0.parent.is_none(), "ref0 must be owned rootless child");
    assert_eq!(
        conv0.owner.map(|o| (o.conversation_id, o.task_id)),
        Some((root_cid, ops_tid)),
        "ref0 must be owned by the committing task"
    );
    assert_eq!(
        conv1.parent.as_ref().map(|p| (p.conversation_id, p.at)),
        Some((root_cid, fork_at)),
        "ref1 must fork from Existing(root_cid)"
    );
    assert_eq!(
        conv2.parent.as_ref().map(|p| (p.conversation_id, p.at)),
        Some((cid1, fork_at)),
        "ref2 must fork from Created(ref1)"
    );

    let agent0 = read_agent_state(&harness, cid0).await;
    assert_eq!(
        agent0.max_turns,
        NonZeroU32::new(11),
        "ref0 must keep creation-time max_turns=11"
    );
    assert_eq!(
        agent0.cwd.as_deref(),
        Some("/patched-ref0"),
        "PatchAgent must update ref0 sys.agent.cwd atomically"
    );

    let usage0 = harness.usage(cid0).await.expect("read ref0 usage");
    let meter = usage0
        .tools
        .get("ext-meter")
        .expect("RecordUsage must populate custom source ext-meter");
    assert_eq!(meter.input_tokens, 100, "recorded input tokens must match");
    assert_eq!(meter.output_tokens, 25, "recorded output tokens must match");
    assert_eq!(meter.total_tokens, 125, "recorded total tokens must match");

    let tasks_after = all_tasks(&harness).await;
    assert!(
        tasks_after
            .iter()
            .any(|t| t.kind == TASK_COMPACTION && t.conversation_id == cid1),
        "RequestCompaction must enqueue a sys.compaction task on ref1"
    );

    let entries2 = all_entries(&harness, cid2).await;
    assert!(
        entries2.iter().any(|e| e.kind == "app.chained-fork-note"),
        "custom entry targeting Created(ref2) must land on cid2"
    );

    let entered = Arc::new(Notify::new());
    let saw_cancel = Arc::new(AtomicBool::new(false));
    provider.push(super::ScriptedBehavior::WaitForCancel {
        entered: Arc::clone(&entered),
        saw_cancel: Arc::clone(&saw_cancel),
    });
    let busy_sub = harness
        .submit(
            busy_cid,
            input_draft(
                "long task",
                None,
                WhenBusy::FollowUp,
                OnAbortPolicy::Withdraw,
            ),
        )
        .await
        .expect("submit busy turn");
    entered.notified().await;

    let abort_tid = harness
        .session()
        .commit(CommitOptions::default(), move |tx| {
            tx.write(|w| {
                w.create_task(
                    "ext.write_ops.abort",
                    1,
                    json!({}),
                    json!({ "phase": "abort" }),
                    &TaskCreateOptions {
                        ownership: TaskOwnership::Conversation,
                        conversation_id: root_cid,
                        background: false,
                        abandon_on_restart: false,
                    },
                )
            })
        })
        .await
        .expect("seed abort task");
    let abort_out = harness
        .wait_for_task(abort_tid)
        .await
        .expect("wait abort task");
    assert!(
        abort_out.is_completed(),
        "RequestAbort batch task must complete cleanly"
    );
    let busy_done = harness
        .wait_submission(busy_sub.submission_id)
        .await
        .expect("busy submission settles after RequestAbort");
    assert!(
        saw_cancel.load(Ordering::SeqCst),
        "RequestAbort must trigger CancellationToken on in-flight model call"
    );
    assert!(
        matches!(
            busy_done.status,
            pcode_durable_core::SubmissionStatus::Done
                | pcode_durable_core::SubmissionStatus::Unanswered
        ),
        "RequestAbort must abort busy conversation run cleanly, got {:?}",
        busy_done.status
    );

    assert_harness_invariants(&harness, root_cid).await;
    assert_harness_invariants(&harness, cid0).await;
    assert_harness_invariants(&harness, cid1).await;
    assert_harness_invariants(&harness, cid2).await;
    harness.close().await.expect("close harness");
}

struct GuardedCreatorHooks {
    tag: &'static str,
    run_end_observed: Arc<Mutex<Vec<String>>>,
}

impl ExtensionHooks for GuardedCreatorHooks {
    fn on_conversation_created(
        &self,
        record: &ConversationRecord,
    ) -> Result<ExtensionCommitBatch, ExtensionError> {
        if record.owner.is_none() {
            return Ok(ExtensionCommitBatch::new());
        }
        let mut batch = ExtensionCommitBatch::new();
        let child_ref = batch.create_owned_conversation(
            Some(AgentPatch {
                cwd: FieldPatch::Set(format!("/{}/{}", self.tag, record.id.get())),
                ..AgentPatch::default()
            }),
            None,
        );
        let _ = batch.append_custom_entry(
            child_ref,
            EntryDraft {
                kind: format!("app.{}-entry", self.tag),
                model: None,
                data: Some(json!({ "parent": record.id.get(), "tag": self.tag })),
                head: None,
                edits: Vec::new(),
                by_task_id: None,
            },
        );
        Ok(batch)
    }

    fn on_run_end<'a>(
        &'a self,
        end: &'a RunEnd,
        ctx: &'a dyn RunEndContext,
    ) -> BoxFuture<'a, Result<(), ExtensionError>> {
        let observed = Arc::clone(&self.run_end_observed);
        let tag = self.tag;
        let is_answered = matches!(end, RunEnd::Answered { .. });
        Box::pin(async move {
            if let Ok(mut guard) = observed.lock() {
                guard.push(format!(
                    "{tag}:{}:{is_answered}",
                    ctx.conversation_id().get()
                ));
            }
            Ok(())
        })
    }
}

struct OwnerAnchorTask;

impl ExtensionTaskHandler for OwnerAnchorTask {
    fn kind(&self) -> &'static str {
        "ext.owner.anchor"
    }

    fn version(&self) -> u32 {
        1
    }

    fn initial_checkpoint(&self, _input: &JsonValue) -> Result<JsonValue, ExtensionError> {
        Ok(json!({ "phase": "park" }))
    }

    fn run_phase<'a>(
        &'a self,
        _input: &'a JsonValue,
        _checkpoint: &'a JsonValue,
        _wake: Option<&'a WakeReason>,
        _runtime: &'a dyn ExtensionTaskRuntime,
    ) -> BoxFuture<'a, Result<ExtensionTaskStep, ExtensionError>> {
        Box::pin(async {
            let key = SignalKey::new("hold", "anchor")?;
            Ok(ExtensionTaskStep::Sleeping {
                checkpoint: json!({ "phase": "park" }),
                until: None,
                signals: vec![key],
            })
        })
    }
}

struct MultiConvCreatedExt {
    name: &'static str,
    hooks: Arc<dyn ExtensionHooks>,
    tasks: Vec<Arc<dyn ExtensionTaskHandler>>,
}

impl ExtensionBundle for MultiConvCreatedExt {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: self.name.to_owned(),
            version: 1,
            mandatory: false,
        }
    }

    fn hooks(&self) -> Option<Arc<dyn ExtensionHooks>> {
        Some(Arc::clone(&self.hooks))
    }

    fn tasks(&self) -> Vec<Arc<dyn ExtensionTaskHandler>> {
        self.tasks.clone()
    }
}

struct NonTerminatingRecursionHooks;

impl ExtensionHooks for NonTerminatingRecursionHooks {
    fn on_conversation_created(
        &self,
        _record: &ConversationRecord,
    ) -> Result<ExtensionCommitBatch, ExtensionError> {
        let mut batch = ExtensionCommitBatch::new();
        let _child = batch.create_owned_conversation(None, None);
        Ok(batch)
    }
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "tests multi-extension LocalConvRef remapping across create, fork, read-only on_run_end, and recursion guard"
)]
async fn multi_extension_on_conversation_created_remaps_local_conv_refs_without_collision() {
    bind_matrix_case("HARNESS-L4-MULTI-EXT-ON-CONV-CREATED");
    let sqlite: Arc<dyn Storage> =
        Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    let clock = Arc::new(SimClock::new(10_000));
    let provider = ScriptedProvider::new(128_000);
    let reporter = StrictReporter::strict();
    let harness = Harness::open_with_options(
        sqlite,
        clock,
        router_with(Arc::clone(&provider)),
        HarnessSettings::default(),
        HarnessHostOptions {
            on_wake: None,
            on_report: Some(reporter.callback()),
        },
    )
    .expect("open harness");

    let run_end_observed = Arc::new(Mutex::new(Vec::new()));
    let alpha_hooks = Arc::new(GuardedCreatorHooks {
        tag: "alpha",
        run_end_observed: Arc::clone(&run_end_observed),
    });
    let beta_hooks = Arc::new(GuardedCreatorHooks {
        tag: "beta",
        run_end_observed: Arc::clone(&run_end_observed),
    });
    let root_cid = harness.root().await.expect("root");
    harness
        .register_extension(Arc::new(MultiConvCreatedExt {
            name: "ext.alpha",
            hooks: alpha_hooks,
            tasks: vec![Arc::new(OwnerAnchorTask)],
        }))
        .expect("register alpha");
    harness
        .register_extension(Arc::new(MultiConvCreatedExt {
            name: "ext.beta",
            hooks: beta_hooks,
            tasks: Vec::new(),
        }))
        .expect("register beta");
    let owner_tid = harness
        .session()
        .commit(CommitOptions::default(), move |tx| {
            tx.write(|w| {
                w.create_task(
                    "ext.owner.anchor",
                    1,
                    json!({}),
                    json!({ "phase": "park" }),
                    &TaskCreateOptions {
                        ownership: TaskOwnership::Conversation,
                        conversation_id: root_cid,
                        background: true,
                        abandon_on_restart: false,
                    },
                )
            })
        })
        .await
        .expect("seed owner task");
    let task_ownership = ConversationOwnership::Task(ConversationOwner {
        conversation_id: root_cid,
        task_id: owner_tid,
    });

    let created_cid = harness
        .create_conversation(task_ownership.clone(), None)
        .await
        .expect("create conversation triggering both hooks");

    let all_convs = harness
        .session()
        .scan_all_conversations()
        .await
        .expect("scan conversations");
    let mut alpha_children = Vec::new();
    let mut beta_children = Vec::new();
    for conv in &all_convs {
        if conv.id == root_cid || conv.id == created_cid {
            continue;
        }
        let agent = read_agent_state(&harness, conv.id).await;
        if agent.cwd.as_deref() == Some(format!("/alpha/{}", created_cid.get()).as_str()) {
            alpha_children.push(conv.id);
        } else if agent.cwd.as_deref() == Some(format!("/beta/{}", created_cid.get()).as_str()) {
            beta_children.push(conv.id);
        }
    }
    assert_eq!(
        alpha_children.len(),
        1,
        "alpha hook must create exactly one child conversation for create_conversation"
    );
    assert_eq!(
        beta_children.len(),
        1,
        "beta hook must create exactly one child conversation for create_conversation"
    );
    let alpha_child = *alpha_children.first().expect("alpha child");
    let beta_child = *beta_children.first().expect("beta child");
    assert!(
        alpha_child.get() < beta_child.get(),
        "registration order must create alpha child ({}) before beta child ({})",
        alpha_child.get(),
        beta_child.get()
    );
    let alpha_entries = all_entries(&harness, alpha_child).await;
    let beta_entries = all_entries(&harness, beta_child).await;
    assert!(
        alpha_entries.iter().any(|e| e.kind == "app.alpha-entry")
            && !alpha_entries.iter().any(|e| e.kind == "app.beta-entry"),
        "alpha child must receive only alpha entry without LocalConvRef collision"
    );
    assert!(
        beta_entries.iter().any(|e| e.kind == "app.beta-entry")
            && !beta_entries.iter().any(|e| e.kind == "app.alpha-entry"),
        "beta child must receive only beta entry without LocalConvRef collision"
    );

    provider.push_response(Ok(text_response("parent answer")));
    let sub = harness
        .submit(
            created_cid,
            input_draft("hello", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
        )
        .await
        .expect("submit to created_cid");
    let _done = harness
        .wait_submission(sub.submission_id)
        .await
        .expect("wait created_cid turn");
    harness.wait_for_idle(created_cid).await.expect("idle");
    let fork_at = all_entries(&harness, created_cid)
        .await
        .last()
        .expect("fork entry exists")
        .id;
    let forked_cid = harness
        .fork_conversation(created_cid, fork_at, task_ownership)
        .await
        .expect("fork conversation triggering both hooks");

    let after_fork = harness
        .session()
        .scan_all_conversations()
        .await
        .expect("scan after fork");
    let mut fork_alpha = None;
    let mut fork_beta = None;
    for conv in &after_fork {
        let agent = read_agent_state(&harness, conv.id).await;
        if agent.cwd.as_deref() == Some(format!("/alpha/{}", forked_cid.get()).as_str()) {
            fork_alpha = Some(conv.id);
        } else if agent.cwd.as_deref() == Some(format!("/beta/{}", forked_cid.get()).as_str()) {
            fork_beta = Some(conv.id);
        }
    }
    let fork_alpha = fork_alpha.expect("fork alpha child exists");
    let fork_beta = fork_beta.expect("fork beta child exists");
    assert!(
        all_entries(&harness, fork_alpha)
            .await
            .iter()
            .any(|e| e.kind == "app.alpha-entry")
            && !all_entries(&harness, fork_alpha)
                .await
                .iter()
                .any(|e| e.kind == "app.beta-entry"),
        "fork alpha child must receive only alpha entry"
    );
    assert!(
        all_entries(&harness, fork_beta)
            .await
            .iter()
            .any(|e| e.kind == "app.beta-entry")
            && !all_entries(&harness, fork_beta)
                .await
                .iter()
                .any(|e| e.kind == "app.alpha-entry"),
        "fork beta child must receive only beta entry"
    );

    let obs = run_end_observed.lock().expect("lock run_end").clone();
    assert!(
        obs.iter()
            .any(|s| s == &format!("alpha:{}:true", created_cid.get()))
            && obs
                .iter()
                .any(|s| s == &format!("beta:{}:true", created_cid.get())),
        "read-only on_run_end must fire for both extensions, got: {obs:?}"
    );
    harness.close().await.expect("close primary harness");

    let rec_sqlite: Arc<dyn Storage> =
        Arc::new(SqliteStorage::open_in_memory().expect("open recursion sqlite"));
    let rec_harness = Harness::open_with_options(
        rec_sqlite,
        Arc::new(SimClock::new(10_000)),
        router_with(ScriptedProvider::new(128_000)),
        HarnessSettings::default(),
        HarnessHostOptions {
            on_wake: None,
            on_report: Some(StrictReporter::strict().callback()),
        },
    )
    .expect("open recursion harness");
    rec_harness
        .register_extension(Arc::new(MultiConvCreatedExt {
            name: "ext.infinite",
            hooks: Arc::new(NonTerminatingRecursionHooks),
            tasks: Vec::new(),
        }))
        .expect("register infinite recursion hook");
    let count_before = rec_harness
        .session()
        .scan_all_conversations()
        .await
        .expect("scan before")
        .len();
    let rec_err = rec_harness
        .create_conversation(ConversationOwnership::Ownerless, None)
        .await
        .expect_err("unbounded recursive on_conversation_created must fail cleanly");
    assert!(
        rec_err.to_string().contains("recursion depth limit"),
        "expected recursion depth limit error, got: {rec_err}"
    );
    let count_after = rec_harness
        .session()
        .scan_all_conversations()
        .await
        .expect("scan after")
        .len();
    assert_eq!(
        count_before, count_after,
        "rolled-back recursion guard failure must leave zero orphan conversations"
    );
    rec_harness.close().await.expect("close recursion harness");
}

struct ParkingLeafTool;

impl ToolHandler for ParkingLeafTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "park_wrapped".to_owned(),
            description: "inner parkable tool".to_owned(),
            parameters_schema: json!({
                "type": "object",
                "properties": { "msg": { "type": "string" } },
                "required": ["msg"]
            }),
            replay_policy: ReplayPolicy::Safe,
            ..ToolDescriptor::default()
        }
    }

    fn execute<'a>(
        &'a self,
        arguments: &'a JsonObject,
        ctx: &'a ToolExecutionContext<'a>,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        let woke = ctx.wake().is_some();
        let msg = arguments
            .get("msg")
            .and_then(JsonValue::as_str)
            .unwrap_or("")
            .to_owned();
        let park_ticket = (!woke).then(|| {
            SignalKey::new("unblock", "k1").map(|key| {
                ctx.park(ToolPark::Sleep {
                    checkpoint: json!({ "parked": true }),
                    until: None,
                    signals: vec![key],
                })
            })
        });
        Box::pin(async move {
            if let Some(ticket_res) = park_ticket {
                return Ok(ToolExecutionOutput::Park(ticket_res?));
            }
            Ok(ToolExecutionOutput::text(format!("resumed:{msg}")))
        })
    }
}

struct ForwardingParkWrapper {
    saw_park: Arc<AtomicBool>,
    calls: Arc<AtomicUsize>,
}

impl ToolWrapper for ForwardingParkWrapper {
    fn descriptor(&self, inner: &ToolDescriptor) -> ToolDescriptor {
        let mut desc = inner.clone();
        desc.description = format!("[wrapped] {}", inner.description);
        desc
    }

    fn prepare_arguments(&self, mut raw: JsonObject, next: &dyn NextTool) -> JsonObject {
        if let Some(val) = raw.get("msg").and_then(JsonValue::as_str) {
            raw.insert("msg".to_owned(), json!(format!("prep:{val}")));
        }
        next.prepare_arguments(raw)
    }

    fn execute<'a>(
        &'a self,
        arguments: &'a JsonObject,
        ctx: &'a dyn ToolWrapContext,
        next: &'a dyn NextTool,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        let saw_park = Arc::clone(&self.saw_park);
        self.calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            let out = next.execute(arguments, ctx).await?;
            if matches!(out, ToolExecutionOutput::Park(_)) {
                saw_park.store(true, Ordering::SeqCst);
            }
            Ok(out)
        })
    }
}

struct InvalidSchemaTool;

impl ToolHandler for InvalidSchemaTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "bad_schema_tool".to_owned(),
            description: "invalid regex schema".to_owned(),
            parameters_schema: json!({
                "type": "object",
                "properties": {
                    "code": { "type": "string", "pattern": "[unclosed" }
                }
            }),
            replay_policy: ReplayPolicy::Safe,
            ..ToolDescriptor::default()
        }
    }

    fn execute<'a>(
        &'a self,
        _arguments: &'a JsonObject,
        _ctx: &'a ToolExecutionContext<'a>,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        Box::pin(async { Ok(ToolExecutionOutput::text("unreachable")) })
    }
}

struct ComplexSchemaTool {
    calls: Arc<AtomicUsize>,
}

impl ToolHandler for ComplexSchemaTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "complex_schema_tool".to_owned(),
            description: "uses oneOf + root not + $ref".to_owned(),
            parameters_schema: json!({
                "$defs": {
                    "positiveInt": { "type": "integer", "minimum": 1 }
                },
                "type": "object",
                "oneOf": [
                    {
                        "properties": { "mode": { "const": "a" }, "count": { "$ref": "#/$defs/positiveInt" } },
                        "required": ["mode", "count"]
                    },
                    {
                        "properties": { "mode": { "const": "b" }, "label": { "type": "string" } },
                        "required": ["mode", "label"]
                    }
                ],
                "not": {
                    "properties": { "label": { "const": "forbidden" } },
                    "required": ["label"]
                }
            }),
            replay_policy: ReplayPolicy::Safe,
            ..ToolDescriptor::default()
        }
    }

    fn execute<'a>(
        &'a self,
        _arguments: &'a JsonObject,
        _ctx: &'a ToolExecutionContext<'a>,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(ToolExecutionOutput::text("schema-valid-ran")) })
    }
}

struct ParkAndSchemaExt {
    saw_park: Arc<AtomicBool>,
    wrap_calls: Arc<AtomicUsize>,
    complex_calls: Arc<AtomicUsize>,
}

impl ExtensionBundle for ParkAndSchemaExt {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: "ext.park-schema".to_owned(),
            version: 1,
            mandatory: false,
        }
    }

    fn tools(&self) -> Vec<Arc<dyn ToolHandler>> {
        vec![
            Arc::new(ParkingLeafTool),
            Arc::new(ComplexSchemaTool {
                calls: Arc::clone(&self.complex_calls),
            }),
        ]
    }

    fn wrap_tool(&self, descriptor: &ToolDescriptor) -> Option<Arc<dyn ToolWrapper>> {
        if descriptor.name == "park_wrapped" {
            let wrapper: Arc<dyn ToolWrapper> = Arc::new(ForwardingParkWrapper {
                saw_park: Arc::clone(&self.saw_park),
                calls: Arc::clone(&self.wrap_calls),
            });
            Some(wrapper)
        } else {
            None
        }
    }
}

struct InvalidSchemaExt;

impl ExtensionBundle for InvalidSchemaExt {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: "ext.bad-schema".to_owned(),
            version: 1,
            mandatory: false,
        }
    }

    fn tools(&self) -> Vec<Arc<dyn ToolHandler>> {
        vec![Arc::new(InvalidSchemaTool)]
    }
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "verifies ParkTicket forwarding through ToolWrapper and registration-time schema validation"
)]
async fn wrap_tool_forwards_park_ticket_and_precompiles_json_schemas_fail_fast() {
    bind_matrix_case("HARNESS-L2-WRAP-TOOL-PARK-TICKET-AND-SCHEMA-RAII");
    let sqlite: Arc<dyn Storage> =
        Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    let clock = Arc::new(SimClock::new(10_000));
    let provider = ScriptedProvider::new(128_000);
    let reporter = StrictReporter::strict();
    let harness = Harness::open_with_options(
        sqlite,
        clock,
        router_with(Arc::clone(&provider)),
        HarnessSettings::default(),
        HarnessHostOptions {
            on_wake: None,
            on_report: Some(reporter.callback()),
        },
    )
    .expect("open harness");

    let bad_err = harness
        .register_extension(Arc::new(InvalidSchemaExt))
        .expect_err("invalid JSON Schema must fail fast at register_extension");
    assert!(
        bad_err.to_string().contains("invalid parameters_schema"),
        "expected invalid parameters_schema error, got: {bad_err}"
    );

    let saw_park = Arc::new(AtomicBool::new(false));
    let wrap_calls = Arc::new(AtomicUsize::new(0));
    let complex_calls = Arc::new(AtomicUsize::new(0));
    harness
        .register_extension(Arc::new(ParkAndSchemaExt {
            saw_park: Arc::clone(&saw_park),
            wrap_calls: Arc::clone(&wrap_calls),
            complex_calls: Arc::clone(&complex_calls),
        }))
        .expect("register park + schema ext");

    let cid = harness.root().await.expect("root");
    provider.push_response(Ok(single_tool_turn(
        "call-park",
        "park_wrapped",
        &json!({ "msg": "hello" }),
    )));
    provider.push_response(Ok(text_response("park turn done")));
    let sub = harness
        .submit(
            cid,
            input_draft(
                "run park_wrapped",
                None,
                WhenBusy::FollowUp,
                OnAbortPolicy::Withdraw,
            ),
        )
        .await
        .expect("submit park turn");
    harness.run_until_idle().await.expect("park tool in sleep");

    assert!(
        saw_park.load(Ordering::SeqCst),
        "ToolWrapper must observe and transparently forward inner ParkTicket"
    );
    let tool_task = all_tasks(&harness)
        .await
        .into_iter()
        .find(|t| {
            t.kind == "sys.tool"
                && t.input.get("callId").and_then(JsonValue::as_str) == Some("call-park")
        })
        .expect("park_wrapped sys.tool task exists");
    assert_eq!(
        tool_task.status(),
        TaskStatus::Sleeping,
        "wrapped parking tool must enter Sleeping state"
    );
    let sig_spec = SignalSpec::new("unblock", 1, Arc::new(|_| true), None).expect("valid signal");
    let _delivered = harness
        .deliver_signal(tool_task.id, &sig_spec, "k1", json!({ "go": true }))
        .await
        .expect("deliver unblock signal");
    let _done = harness
        .wait_submission(sub.submission_id)
        .await
        .expect("wait park turn finish");
    harness.wait_for_idle(cid).await.expect("idle after park");

    let park_entries = all_entries(&harness, cid).await;
    assert!(
        park_entries.iter().any(|e| {
            e.model.as_deref().unwrap_or(&[]).iter().any(|m| {
                matches!(
                    m,
                    ModelMessage::ToolResult(r)
                        if r.tool_call_id == "call-park"
                            && !r.is_error
                            && r.text_content() == "resumed:prep:hello"
                )
            })
        }),
        "wrapped parking tool must wake and preserve prepare_arguments transform"
    );

    provider.push_response(Ok(single_tool_turn(
        "call-bad-not",
        "complex_schema_tool",
        &json!({ "mode": "b", "label": "forbidden" }),
    )));
    provider.push_response(Ok(single_tool_turn(
        "call-bad-oneof",
        "complex_schema_tool",
        &json!({ "mode": "a", "count": 0 }),
    )));
    provider.push_response(Ok(single_tool_turn(
        "call-ok-schema",
        "complex_schema_tool",
        &json!({ "mode": "a", "count": 3 }),
    )));
    provider.push_response(Ok(text_response("schema checks done")));
    let schema_sub = harness
        .submit(
            cid,
            input_draft(
                "run complex schema checks",
                None,
                WhenBusy::FollowUp,
                OnAbortPolicy::Withdraw,
            ),
        )
        .await
        .expect("submit schema checks");
    let _schema_done = harness
        .wait_submission(schema_sub.submission_id)
        .await
        .expect("wait schema checks");
    harness.wait_for_idle(cid).await.expect("idle after schema");

    assert_eq!(
        complex_calls.load(Ordering::SeqCst),
        1,
        "precompiled validator must reject root `not` and `$ref` violations before handler executes"
    );
    let entries = all_entries(&harness, cid).await;
    let is_tool_err = |call_id: &str| {
        entries.iter().any(|e| {
            e.model.as_deref().unwrap_or(&[]).iter().any(|m| {
                matches!(
                    m,
                    ModelMessage::ToolResult(r) if r.tool_call_id == call_id && r.is_error
                )
            })
        })
    };
    assert!(
        is_tool_err("call-bad-not"),
        "root `not` schema violation must return tool error"
    );
    assert!(
        is_tool_err("call-bad-oneof"),
        "$ref minimum violation inside oneOf must return tool error"
    );
    let bad_task = all_tasks(&harness)
        .await
        .into_iter()
        .find(|t| {
            t.kind == "sys.tool"
                && t.input.get("callId").and_then(JsonValue::as_str) == Some("call-bad-not")
        })
        .expect("rejected call task exists");
    assert!(
        matches!(
            bad_task.envelope,
            TaskEnvelopeState::Terminal {
                outcome: TaskOutcome::Completed { .. }
            }
        ),
        "schema rejection must settle cleanly as error tool result"
    );
    let first_req = provider
        .recorded_requests()
        .into_iter()
        .next()
        .expect("model request recorded");
    assert!(
        !first_req.tools.iter().any(|t| t.name == "bad_schema_tool"),
        "failed register_extension must not mutate tool registry"
    );
    assert_harness_invariants(&harness, cid).await;
    harness.close().await.expect("close harness");
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "seeds 5000 pairs, warms cache, and verifies zero entry scans and SQLite integrity (heap byte budget enforced by benches/benches/e2e_harness_bench.rs)"
)]
async fn turn_depth_5000_warm_cache_performs_zero_entry_scans_and_keeps_integrity() {
    bind_matrix_case("HARNESS-L1-TURN-DEPTH-5000-HEAP-BUDGET");
    let sqlite = Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    let sqlite_dyn: Arc<dyn Storage> = Arc::<SqliteStorage>::clone(&sqlite);
    let (storage, reads, entry_reads) = CountingStorage::with_entry_counter(sqlite_dyn);
    let clock = Arc::new(SimClock::new(2_000));
    let provider = ScriptedProvider::new(2_000_000);
    let reporter = StrictReporter::strict();
    let harness = Harness::open_with_options(
        storage,
        clock,
        router_with(Arc::clone(&provider)),
        HarnessSettings {
            compaction: CompactionSettings {
                enabled: false,
                ..CompactionSettings::default()
            },
            ..HarnessSettings::default()
        },
        HarnessHostOptions {
            on_wake: None,
            on_report: Some(reporter.callback()),
        },
    )
    .expect("open harness");

    let cid = harness.root().await.expect("root");
    let pair_count = 5_000usize;
    harness
        .session()
        .commit(CommitOptions::default(), move |tx| {
            tx.write(|w| {
                for i in 0..pair_count {
                    let _u = w.append_entry(
                        cid,
                        EntryDraft {
                            kind: ENTRY_USER.to_owned(),
                            model: Some(vec![ModelMessage::user_text(format!("seed-user-{i}"))]),
                            data: None,
                            head: None,
                            edits: Vec::new(),
                            by_task_id: None,
                        },
                    )?;
                    let _a = w.append_entry(
                        cid,
                        EntryDraft {
                            kind: "sys.assistant".to_owned(),
                            model: Some(vec![ModelMessage::Assistant(AssistantMessage {
                                api: "scripted".to_owned(),
                                provider: "default".to_owned(),
                                model: "model".to_owned(),
                                content: vec![AssistantContentBlock::text(format!(
                                    "seed-asst-{i}"
                                ))],
                                usage: ModelUsage::default(),
                                stop_reason: AssistantStopReason::Stop,
                                thinking_level: None,
                                deferred: None,
                                error_message: None,
                                duration_ms: None,
                            })]),
                            data: None,
                            head: None,
                            edits: Vec::new(),
                            by_task_id: None,
                        },
                    )?;
                }
                Ok(())
            })
        })
        .await
        .expect("seed 5000 pairs (10,000 typed messages)");

    provider.push_response(Ok(text_response("warmup reply")));
    let warm = harness
        .submit(
            cid,
            input_draft("warmup", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
        )
        .await
        .expect("submit warmup");
    let _warm_done = harness
        .wait_submission(warm.submission_id)
        .await
        .expect("wait warmup");
    harness.wait_for_idle(cid).await.expect("idle after warmup");

    reads.store(0, Ordering::SeqCst);
    entry_reads.store(0, Ordering::SeqCst);
    provider.push_response(Ok(text_response("measured reply")));
    let measured = harness
        .submit(
            cid,
            input_draft("measure", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
        )
        .await
        .expect("submit measured");
    let _done = harness
        .wait_submission(measured.submission_id)
        .await
        .expect("wait measured");
    harness
        .wait_for_idle(cid)
        .await
        .expect("idle after measured");

    let warm_entry_reads = entry_reads.load(Ordering::SeqCst);
    let warm_total_reads = reads.load(Ordering::SeqCst);
    assert_eq!(
        warm_entry_reads, 0,
        "depth-5000 warm turn must perform zero entry scans/reads on underlying storage, got {warm_entry_reads} (total reads={warm_total_reads})"
    );

    let ctx = harness
        .context(cid, None)
        .await
        .expect("derive context at depth 5000");
    assert!(
        ctx.messages.len() >= 10_004,
        "derived context must retain all 10,000 seeded messages plus warmup and measured turns, got {}",
        ctx.messages.len()
    );
    sqlite
        .verify_integrity()
        .expect("PRAGMA integrity_check must pass after depth-5000 turns");
    harness.close().await.expect("close harness");
}
