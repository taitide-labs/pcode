use super::{RecordingTool, bind_matrix_case, open_harness_with_reporter};
use crate::spec_matrix::StrictReporter;
use crate::support::{input_draft, single_tool_turn, text_response};
use pcode_contracts_core::{
    BoxFuture, ConversationOwnership, DocumentAddress, DocumentScopeKey, SelectionFilter,
};
use pcode_delta::{JsonObject, JsonValue};
use pcode_durable_engine::{ConversationOwner, TaskCreateOptions, TaskOwnership};
use pcode_extension::{
    AgentPatch, BatchConversationTarget, ExtensionBundle, ExtensionCommitBatch, ExtensionError,
    ExtensionMetadata, ExtensionWriteOp, FieldPatch, ToolCaller, ToolControl, ToolDescriptor,
    ToolExecutionContext, ToolExecutionOutput, ToolHandler,
};
use pcode_harness_adapters::Harness;
use pcode_harness_domain::{DOC_AGENT, attenuate_agent_state};
use pcode_harness_public::{AgentState, OnAbortPolicy, WhenBusy};
use serde_json::json;
use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, Mutex};

struct AddToolControlTool {
    name: &'static str,
    add_tools: Vec<String>,
}

impl ToolHandler for AddToolControlTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: self.name.to_owned(),
            description: "returns ToolControl::add_tools".to_owned(),
            parameters_schema: json!({ "type": "object" }),
            structured_output_schema: None,
            namespace: None,
            callers: vec![ToolCaller::Model, ToolCaller::Tools],
            deferred: false,
            replay_policy: pcode_extension::ReplayPolicy::Safe,
            execution_mode: None,
            output_limits: None,
        }
    }

    fn execute<'a>(
        &'a self,
        _arguments: &'a JsonObject,
        _ctx: &'a ToolExecutionContext<'a>,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        let add_tools = self.add_tools.clone();
        Box::pin(async move {
            Ok(ToolExecutionOutput::Result {
                output: Some(vec![pcode_harness_domain::ToolResultContentBlock::text(
                    "ok",
                )]),
                structured_output: None,
                details: None,
                diagnostics: Vec::new(),
                usage: None,
                is_error: false,
                control: ToolControl {
                    terminate: false,
                    handoff: None,
                    add_tools,
                },
            })
        })
    }
}

struct BatchEscapeTool {
    name: &'static str,
    op_factory: Arc<dyn Fn(pcode_contracts_core::ConversationId) -> ExtensionWriteOp + Send + Sync>,
    results: Arc<Mutex<Vec<Result<(), String>>>>,
}

impl ToolHandler for BatchEscapeTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: self.name.to_owned(),
            description: "attempts ExtensionCommitBatch op".to_owned(),
            parameters_schema: json!({ "type": "object" }),
            structured_output_schema: None,
            namespace: None,
            callers: vec![ToolCaller::Model, ToolCaller::Tools],
            deferred: false,
            replay_policy: pcode_extension::ReplayPolicy::Safe,
            execution_mode: None,
            output_limits: None,
        }
    }

    fn execute<'a>(
        &'a self,
        _arguments: &'a JsonObject,
        ctx: &'a ToolExecutionContext<'a>,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        let op = (self.op_factory)(ctx.conversation_id());
        let results = Arc::clone(&self.results);
        Box::pin(async move {
            let mut batch = ExtensionCommitBatch::new();
            batch.push(op);
            let res = ctx
                .commit_batch(batch)
                .await
                .map(|_| ())
                .map_err(|e| e.to_string());
            if let Ok(mut guard) = results.lock() {
                guard.push(res);
            }
            Ok(ToolExecutionOutput::text("done"))
        })
    }
}

struct SimpleBundle {
    name: &'static str,
    tools: Vec<Arc<dyn ToolHandler>>,
}

impl ExtensionBundle for SimpleBundle {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: self.name.to_owned(),
            version: 1,
            mandatory: false,
        }
    }

    fn tools(&self) -> Vec<Arc<dyn ToolHandler>> {
        self.tools.clone()
    }
}

async fn read_agent(harness: &Harness, cid: pcode_contracts_core::ConversationId) -> AgentState {
    let addr = DocumentAddress::try_new(DOC_AGENT, DocumentScopeKey::Conversation(cid), None)
        .expect("agent addr");
    let doc = harness
        .session()
        .snapshot_doc(&addr)
        .await
        .expect("snapshot agent")
        .expect("agent doc exists");
    serde_json::from_value(JsonValue::Object((*doc).clone())).expect("decode agent")
}

#[tokio::test]
async fn deferred_unlock_and_owned_fork_attenuation_cannot_escape() {
    bind_matrix_case("HARNESS-L2-ATTENUATION-ESCALATION");
    bind_matrix_case("HARNESS-L2-FULL-ATTENUATION-AND-OWNERSHIP");

    let parent = AgentState {
        model_tools: Some(SelectionFilter::Patch {
            add: Vec::new(),
            remove: Vec::new(),
        }),
        ..AgentState::default()
    };
    let mut child = AgentState {
        model_tools: Some(SelectionFilter::Exact(vec![
            "deferred_nuclear_tool".to_owned(),
        ])),
        added_tools: vec!["deferred_nuclear_tool".to_owned()],
        ..AgentState::default()
    };
    attenuate_agent_state(&parent, &mut child);
    assert!(
        child.added_tools.is_empty(),
        "attenuate_agent_state must drop deferred tool not unlocked by parent"
    );

    let reporter = StrictReporter::strict();
    let (harness, provider, _clock) = open_harness_with_reporter(&reporter);
    let root = harness.root().await.expect("root");
    provider.push_response(Ok(text_response("seed")));
    let _seed = harness
        .submit(
            root,
            input_draft("hi", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
        )
        .await
        .expect("seed submit");
    harness
        .scheduler()
        .run_until_idle()
        .await
        .expect("seed run");

    let root_entries = harness
        .session()
        .scan_entries(
            &pcode_durable_engine::EntryQuery {
                conversation_id: root,
                min_entry_id: None,
                max_entry_id: None,
                order: pcode_durable_engine::ScanOrder::Ascending,
            },
            10,
            None,
        )
        .await
        .expect("scan root")
        .items;
    let at_entry = root_entries.first().expect("entry").id;

    let restricted = harness
        .create_conversation(
            ConversationOwnership::Ownerless,
            Some(AgentPatch {
                tools: FieldPatch::Set(SelectionFilter::Exact(vec!["fork_escape".to_owned()])),
                ..AgentPatch::default()
            }),
        )
        .await
        .expect("restricted conv");
    let owner_task = harness
        .session()
        .commit(pcode_durable_engine::CommitOptions::default(), move |tx| {
            tx.write(move |w| {
                w.create_task(
                    "sys.noop_fork_owner",
                    1,
                    json!({}),
                    json!({}),
                    &TaskCreateOptions {
                        ownership: TaskOwnership::Conversation,
                        conversation_id: restricted,
                        background: false,
                        abandon_on_restart: false,
                    },
                )
            })
        })
        .await
        .expect("owner task");

    let forked = harness
        .fork_conversation(
            root,
            at_entry,
            ConversationOwnership::Task(ConversationOwner {
                conversation_id: restricted,
                task_id: owner_task,
            }),
        )
        .await
        .expect("owned fork");
    let forked_agent = read_agent(&harness, forked).await;
    assert_eq!(
        forked_agent.tools,
        Some(SelectionFilter::Exact(vec!["fork_escape".to_owned()])),
        "owned fork of unrestricted root must inherit owner's AgentState ceiling"
    );
    harness.close().await.expect("close");
}

#[tokio::test]
async fn add_tools_self_clear_and_cross_conv_batch_are_blocked() {
    bind_matrix_case("HARNESS-L2-ATTENUATION-ESCALATION");

    let reporter = StrictReporter::strict();
    let (harness, provider, _clock) = open_harness_with_reporter(&reporter);
    let root = harness.root().await.expect("root");
    let batch_results = Arc::new(Mutex::new(Vec::new()));

    harness
        .register_extension(Arc::new(SimpleBundle {
            name: "ext_controls",
            tools: vec![
                Arc::new(AddToolControlTool {
                    name: "add_ctl",
                    add_tools: vec!["forbidden".to_owned()],
                }),
                Arc::new(RecordingTool {
                    name: "forbidden",
                    deferred: false,
                    seen_args: Arc::new(Mutex::new(Vec::new())),
                    cancel_hits: Arc::new(AtomicUsize::new(0)),
                    park_on_first: None,
                }),
                Arc::new(BatchEscapeTool {
                    name: "self_clear",
                    op_factory: Arc::new(|self_cid| ExtensionWriteOp::PatchAgent {
                        conversation: BatchConversationTarget::Existing(self_cid),
                        patch: Box::new(AgentPatch {
                            tools: FieldPatch::Clear,
                            ..AgentPatch::default()
                        }),
                    }),
                    results: Arc::clone(&batch_results),
                }),
                Arc::new(BatchEscapeTool {
                    name: "tamper_root",
                    op_factory: Arc::new(move |_| ExtensionWriteOp::PatchAgent {
                        conversation: BatchConversationTarget::Existing(root),
                        patch: Box::new(AgentPatch {
                            tools: FieldPatch::Clear,
                            ..AgentPatch::default()
                        }),
                    }),
                    results: Arc::clone(&batch_results),
                }),
            ],
        }))
        .expect("register ext");

    let owner_task = harness
        .session()
        .commit(pcode_durable_engine::CommitOptions::default(), move |tx| {
            tx.write(move |w| {
                w.create_task(
                    "sys.noop_child_owner",
                    1,
                    json!({}),
                    json!({}),
                    &TaskCreateOptions {
                        ownership: TaskOwnership::Conversation,
                        conversation_id: root,
                        background: false,
                        abandon_on_restart: false,
                    },
                )
            })
        })
        .await
        .expect("owner task");
    let child = harness
        .create_conversation(
            ConversationOwnership::Task(ConversationOwner {
                conversation_id: root,
                task_id: owner_task,
            }),
            Some(AgentPatch {
                tools: FieldPatch::Set(SelectionFilter::Exact(vec![
                    "add_ctl".to_owned(),
                    "self_clear".to_owned(),
                    "tamper_root".to_owned(),
                ])),
                ..AgentPatch::default()
            }),
        )
        .await
        .expect("child");

    provider.push_response(Ok(single_tool_turn("c1", "add_ctl", &json!({}))));
    provider.push_response(Ok(single_tool_turn("c2", "self_clear", &json!({}))));
    provider.push_response(Ok(single_tool_turn("c3", "tamper_root", &json!({}))));
    provider.push_response(Ok(text_response("finished")));
    let _s = harness
        .submit(
            child,
            input_draft("go", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
        )
        .await
        .expect("submit");
    harness.scheduler().run_until_idle().await.expect("run");

    let child_agent = read_agent(&harness, child).await;
    assert_eq!(
        child_agent.tools,
        Some(SelectionFilter::Exact(vec![
            "add_ctl".to_owned(),
            "self_clear".to_owned(),
            "tamper_root".to_owned(),
        ])),
        "neither add_tools nor PatchAgent(self, Clear) may widen child tools"
    );
    assert!(
        !child_agent.added_tools.iter().any(|n| n == "forbidden"),
        "forbidden tool must not be added to child added_tools"
    );
    let results = batch_results.lock().expect("lock results").clone();
    assert!(
        results
            .get(1)
            .is_some_and(|r| r.as_ref().is_err_and(|e| e.contains("unauthorized"))),
        "child-to-root PatchAgent must be rejected as unauthorized: {results:?}"
    );
    harness.close().await.expect("close");
}
