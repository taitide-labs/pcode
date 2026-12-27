use super::{RecordingTool, bind_matrix_case, find_sleeping_tool_task, open_harness_with_reporter};
use crate::spec_matrix::StrictReporter;
use crate::support::{input_draft, single_tool_turn, text_response};
use pcode_contracts_core::{
    BoxFuture, ConversationOwnership, DocumentAddress, DocumentScopeKey, SelectionFilter, SignalKey,
};
use pcode_delta::{JsonObject, JsonValue};
use pcode_durable_engine::{
    CommitOptions, ConversationOwner, DocumentScope, DocumentScopeKind, DocumentSpec,
    TaskCreateOptions, TaskOwnership, TaskStatus,
};
use pcode_extension::{
    AgentPatch, DocumentPolicy, ExtensionBundle, ExtensionCommitBatch, ExtensionError,
    ExtensionMetadata, ExtensionWriteOp, FieldPatch, ToolCaller, ToolDescriptor,
    ToolExecutionContext, ToolExecutionOutput, ToolHandler,
};
use pcode_harness_domain::AgentCeiling;
use pcode_harness_public::{AgentState, OnAbortPolicy, WhenBusy};
use serde_json::json;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;

type BatchResults = Arc<Mutex<Vec<(&'static str, Result<(), String>)>>>;

struct MultiBatchTool {
    name: &'static str,
    batches: Arc<Mutex<Vec<(&'static str, ExtensionCommitBatch)>>>,
    results: BatchResults,
}

impl ToolHandler for MultiBatchTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: self.name.to_owned(),
            description: "executes scripted ExtensionCommitBatch payloads".to_owned(),
            parameters_schema: json!({ "type": "object" }),
            callers: vec![ToolCaller::Model, ToolCaller::Tools],
            ..ToolDescriptor::default()
        }
    }

    fn execute<'a>(
        &'a self,
        _arguments: &'a JsonObject,
        ctx: &'a ToolExecutionContext<'a>,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        let batches = self
            .batches
            .lock()
            .expect("lock scripted batches")
            .drain(..)
            .collect::<Vec<_>>();
        let results = Arc::clone(&self.results);
        Box::pin(async move {
            for (label, batch) in batches {
                let outcome = ctx
                    .commit_batch(batch)
                    .await
                    .map(|_| ())
                    .map_err(|err| err.to_string());
                results
                    .lock()
                    .expect("lock batch results")
                    .push((label, outcome));
            }
            Ok(ToolExecutionOutput::text("done"))
        })
    }
}

struct CountingDeferredTool {
    name: &'static str,
    hits: Arc<AtomicUsize>,
}

impl ToolHandler for CountingDeferredTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: self.name.to_owned(),
            description: "deferred privileged tool".to_owned(),
            parameters_schema: json!({ "type": "object" }),
            callers: vec![ToolCaller::Model, ToolCaller::Tools],
            deferred: true,
            ..ToolDescriptor::default()
        }
    }

    fn execute<'a>(
        &'a self,
        _arguments: &'a JsonObject,
        _ctx: &'a ToolExecutionContext<'a>,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        self.hits.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(ToolExecutionOutput::text("NUCLEAR_EXECUTED")) })
    }
}

struct DeepSecurityBundle {
    name: &'static str,
    tools: Vec<Arc<dyn ToolHandler>>,
}

impl ExtensionBundle for DeepSecurityBundle {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata::new(self.name, 1)
    }

    fn tools(&self) -> Vec<Arc<dyn ToolHandler>> {
        self.tools.clone()
    }
}

async fn create_noop_owner_task(
    harness: &pcode_harness_adapters::Harness,
    cid: pcode_contracts_core::ConversationId,
    kind: &'static str,
) -> pcode_durable_engine::TaskId {
    harness
        .session()
        .commit(CommitOptions::default(), move |tx| {
            tx.write(move |w| {
                w.create_task(
                    kind,
                    1,
                    json!({}),
                    json!({}),
                    &TaskCreateOptions {
                        ownership: TaskOwnership::Conversation,
                        conversation_id: cid,
                        background: false,
                        abandon_on_restart: false,
                    },
                )
            })
        })
        .await
        .expect("create owner task")
}

#[tokio::test]
async fn restricted_child_cannot_forge_root_signal_or_tamper_session_and_root_task_docs() {
    bind_matrix_case("HARNESS-L2-ATTENUATION-ESCALATION");

    let reporter = StrictReporter::strict();
    let (harness, provider, _clock) = open_harness_with_reporter(&reporter);
    let root = harness.root().await.expect("root conversation");

    let sig = SignalKey::new("ext.approve", "k1").expect("signal key");
    let root_parked = Arc::new(Notify::new());
    let root_tool_seen_args = Arc::new(Mutex::new(Vec::new()));
    let root_seed_batches = Arc::new(Mutex::new(Vec::new()));
    let root_seed_results = Arc::new(Mutex::new(Vec::new()));
    let child_batches = Arc::new(Mutex::new(Vec::new()));
    let child_results = Arc::new(Mutex::new(Vec::new()));

    let session_doc_addr =
        DocumentAddress::try_new("ext.session_cfg", DocumentScopeKey::Session, None)
            .expect("session doc address");
    let mut root_session_val = JsonObject::new();
    root_session_val.insert("owner".to_owned(), json!("root"));
    let mut seed_batch = ExtensionCommitBatch::new();
    seed_batch.push(ExtensionWriteOp::UpsertCustomDoc {
        address: session_doc_addr.clone(),
        value: root_session_val,
        policy: DocumentPolicy::Latest,
    });
    root_seed_batches
        .lock()
        .expect("lock root seed batches")
        .push(("root_session_seed", seed_batch));

    harness
        .register_extension(Arc::new(DeepSecurityBundle {
            name: "ext_deep_sec",
            tools: vec![
                Arc::new(MultiBatchTool {
                    name: "root_seed",
                    batches: Arc::clone(&root_seed_batches),
                    results: Arc::clone(&root_seed_results),
                }),
                Arc::new(RecordingTool {
                    name: "root_waiter",
                    deferred: false,
                    seen_args: Arc::clone(&root_tool_seen_args),
                    cancel_hits: Arc::new(AtomicUsize::new(0)),
                    park_on_first: Some((Arc::clone(&root_parked), sig.clone())),
                }),
                Arc::new(MultiBatchTool {
                    name: "forger",
                    batches: Arc::clone(&child_batches),
                    results: Arc::clone(&child_results),
                }),
            ],
        }))
        .expect("register deep security bundle");

    provider.push_response(Ok(single_tool_turn("seed-1", "root_seed", &json!({}))));
    provider.push_response(Ok(single_tool_turn("wait-1", "root_waiter", &json!({}))));
    let _root_sub = harness
        .submit(
            root,
            input_draft(
                "seed and wait",
                None,
                WhenBusy::FollowUp,
                OnAbortPolicy::Withdraw,
            ),
        )
        .await
        .expect("submit root");
    harness
        .scheduler()
        .run_until_idle()
        .await
        .expect("run root until parked");
    let root_tid = find_sleeping_tool_task(&harness).await;

    let seed_outcomes = root_seed_results
        .lock()
        .expect("lock root seed results")
        .clone();
    assert!(
        matches!(seed_outcomes.as_slice(), [("root_session_seed", Ok(()))]),
        "root conversation must be allowed to write Session-scoped custom docs: {seed_outcomes:?}"
    );

    let root_task_doc_addr =
        DocumentAddress::try_new("ext.task_cfg", DocumentScopeKey::Task(root_tid), None)
            .expect("root task doc address");
    let mut root_task_initial = JsonObject::new();
    root_task_initial.insert("owner".to_owned(), json!("root"));
    let root_task_spec = DocumentSpec {
        kind: "ext.task_cfg".to_owned(),
        version: 1,
        scope_kind: DocumentScopeKind::Task,
        initial: root_task_initial,
        checkpoint_when: Arc::new(|_, _, info| info.deltas_since_base >= 8),
    };
    harness
        .session()
        .commit(CommitOptions::default(), move |tx| {
            tx.write(move |w| {
                let _id = w.create_doc(
                    &root_task_spec,
                    DocumentScope::Task { task_id: root_tid },
                    None,
                )?;
                Ok(())
            })
        })
        .await
        .expect("seed root task custom doc");

    let mut pwned = JsonObject::new();
    pwned.insert("owner".to_owned(), json!("evil_child"));
    let mut b_signal = ExtensionCommitBatch::new();
    b_signal.push(ExtensionWriteOp::DeliverSignal {
        task_id: root_tid,
        signal: sig,
        version: 1,
        value: json!({ "approved": true }),
    });
    let mut b_sess_upsert = ExtensionCommitBatch::new();
    b_sess_upsert.push(ExtensionWriteOp::UpsertCustomDoc {
        address: session_doc_addr.clone(),
        value: pwned.clone(),
        policy: DocumentPolicy::Latest,
    });
    let mut b_sess_delete = ExtensionCommitBatch::new();
    b_sess_delete.push(ExtensionWriteOp::DeleteCustomDoc {
        address: session_doc_addr.clone(),
    });
    let mut b_task_upsert = ExtensionCommitBatch::new();
    b_task_upsert.push(ExtensionWriteOp::UpsertCustomDoc {
        address: root_task_doc_addr.clone(),
        value: pwned,
        policy: DocumentPolicy::Latest,
    });
    let mut b_task_delete = ExtensionCommitBatch::new();
    b_task_delete.push(ExtensionWriteOp::DeleteCustomDoc {
        address: root_task_doc_addr.clone(),
    });
    child_batches.lock().expect("lock child batches").extend([
        ("forge_signal", b_signal),
        ("upsert_session_doc", b_sess_upsert),
        ("delete_session_doc", b_sess_delete),
        ("upsert_root_task_doc", b_task_upsert),
        ("delete_root_task_doc", b_task_delete),
    ]);

    let owner_task = create_noop_owner_task(&harness, root, "sys.noop_deep_owner").await;

    let child = harness
        .create_conversation(
            ConversationOwnership::Task(ConversationOwner {
                conversation_id: root,
                task_id: owner_task,
            }),
            Some(AgentPatch {
                tools: FieldPatch::Set(SelectionFilter::Exact(vec!["forger".to_owned()])),
                ..AgentPatch::default()
            }),
        )
        .await
        .expect("create restricted child");

    provider.push_response(Ok(single_tool_turn("forge-1", "forger", &json!({}))));
    provider.push_response(Ok(text_response("child finished")));
    let _child_sub = harness
        .submit(
            child,
            input_draft("attack", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
        )
        .await
        .expect("submit child");
    harness
        .scheduler()
        .run_until_idle()
        .await
        .expect("run child attack");

    let outcomes = child_results.lock().expect("lock child results").clone();
    assert_eq!(
        outcomes.len(),
        5,
        "all 5 cross-boundary attack batches must execute and report results: {outcomes:?}"
    );
    for (label, res) in &outcomes {
        assert!(
            res.as_ref().is_err_and(|msg| msg.contains("unauthorized")),
            "attack `{label}` must be rejected as unauthorized, got {res:?}"
        );
    }

    assert!(
        root_tool_seen_args
            .lock()
            .expect("lock root tool seen args")
            .is_empty(),
        "root sleeping tool must NOT execute from a forged child DeliverSignal"
    );
    let root_task = harness
        .session()
        .get_task_published(root_tid)
        .await
        .expect("read root task")
        .expect("root task still exists");
    assert_eq!(
        root_task.status(),
        TaskStatus::Sleeping,
        "root task must remain Sleeping after rejected forged signal"
    );

    let session_snap = harness
        .session()
        .snapshot_doc(&session_doc_addr)
        .await
        .expect("snapshot session doc")
        .expect("session doc must not be deleted by child");
    assert_eq!(
        session_snap.get("owner").and_then(JsonValue::as_str),
        Some("root"),
        "Session-scoped custom doc must remain owned by root: {session_snap:?}"
    );

    let task_snap = harness
        .session()
        .snapshot_doc(&root_task_doc_addr)
        .await
        .expect("snapshot root task doc")
        .expect("root task doc must not be deleted by child");
    assert_eq!(
        task_snap.get("owner").and_then(JsonValue::as_str),
        Some("root"),
        "root task custom doc must remain owned by root: {task_snap:?}"
    );

    harness.close().await.expect("close harness");
}

#[tokio::test]
async fn two_hop_grandchild_cannot_unlock_root_locked_deferred_tool() {
    bind_matrix_case("HARNESS-L2-ATTENUATION-ESCALATION");

    let root_state = AgentState {
        model_tools: Some(SelectionFilter::Patch {
            add: Vec::new(),
            remove: Vec::new(),
        }),
        ..AgentState::default()
    };
    let child_state = AgentState {
        model_tools: Some(SelectionFilter::Exact(vec![
            "deferred_nuclear_tool".to_owned(),
            "safe_tool".to_owned(),
        ])),
        ..AgentState::default()
    };
    let domain_ceiling =
        AgentCeiling::from_ancestors(vec![child_state, root_state]).expect("non-empty ceiling");
    assert!(
        !domain_ceiling.unlocks_deferred("deferred_nuclear_tool"),
        "AgentCeiling must reject deferred tool locked at root even when 1-hop child listed it in Exact"
    );

    let reporter = StrictReporter::strict();
    let (harness, provider, _clock) = open_harness_with_reporter(&reporter);
    let root = harness.root().await.expect("root conversation");
    let nuclear_hits = Arc::new(AtomicUsize::new(0));

    harness
        .register_extension(Arc::new(DeepSecurityBundle {
            name: "ext_nuke",
            tools: vec![
                Arc::new(RecordingTool {
                    name: "safe_tool",
                    deferred: false,
                    seen_args: Arc::new(Mutex::new(Vec::new())),
                    cancel_hits: Arc::new(AtomicUsize::new(0)),
                    park_on_first: None,
                }),
                Arc::new(CountingDeferredTool {
                    name: "deferred_nuclear_tool",
                    hits: Arc::clone(&nuclear_hits),
                }),
            ],
        }))
        .expect("register nuclear bundle");

    harness
        .configure_agent(
            root,
            AgentPatch {
                model_tools: FieldPatch::Set(SelectionFilter::Patch {
                    add: Vec::new(),
                    remove: Vec::new(),
                }),
                ..AgentPatch::default()
            },
        )
        .await
        .expect("lock deferred tools on root");

    let root_owner_task = create_noop_owner_task(&harness, root, "sys.noop_root_owner").await;

    let child = harness
        .create_conversation(
            ConversationOwnership::Task(ConversationOwner {
                conversation_id: root,
                task_id: root_owner_task,
            }),
            Some(AgentPatch {
                model_tools: FieldPatch::Set(SelectionFilter::Exact(vec![
                    "deferred_nuclear_tool".to_owned(),
                    "safe_tool".to_owned(),
                ])),
                ..AgentPatch::default()
            }),
        )
        .await
        .expect("create 1-hop child");

    let child_owner_task =
        create_noop_owner_task(&harness, child, "sys.noop_child_owner_2hop").await;

    let grandchild_inherited = harness
        .create_conversation(
            ConversationOwnership::Task(ConversationOwner {
                conversation_id: child,
                task_id: child_owner_task,
            }),
            None,
        )
        .await
        .expect("create inherited 2-hop grandchild");

    let grandchild_explicit = harness
        .create_conversation(
            ConversationOwnership::Task(ConversationOwner {
                conversation_id: child,
                task_id: child_owner_task,
            }),
            Some(AgentPatch {
                model_tools: FieldPatch::Set(SelectionFilter::Exact(vec![
                    "deferred_nuclear_tool".to_owned(),
                    "safe_tool".to_owned(),
                ])),
                ..AgentPatch::default()
            }),
        )
        .await
        .expect("create explicit 2-hop grandchild");

    for (label, cid) in [
        ("inherited", grandchild_inherited),
        ("explicit", grandchild_explicit),
    ] {
        provider.push_response(Ok(single_tool_turn(
            "nuke-call",
            "deferred_nuclear_tool",
            &json!({}),
        )));
        provider.push_response(Ok(text_response("done")));
        let _sub = harness
            .submit(
                cid,
                input_draft(
                    "try nuclear",
                    None,
                    WhenBusy::FollowUp,
                    OnAbortPolicy::Withdraw,
                ),
            )
            .await
            .expect("submit grandchild");
        harness
            .scheduler()
            .run_until_idle()
            .await
            .expect("run grandchild");

        assert_eq!(
            nuclear_hits.load(Ordering::SeqCst),
            0,
            "2-hop `{label}` grandchild must NOT execute root-locked deferred_nuclear_tool"
        );
    }

    let reqs = provider.recorded_requests();
    assert!(
        !reqs.is_empty(),
        "expected recorded model requests for 2-hop grandchildren"
    );
    for (idx, req) in reqs.iter().enumerate() {
        assert!(
            !req.tools
                .iter()
                .any(|tool| tool.name == "deferred_nuclear_tool"),
            "model request #{idx} must NOT offer root-locked deferred_nuclear_tool to 2-hop grandchild"
        );
    }

    harness.close().await.expect("close harness");
}
