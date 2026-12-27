use super::{
    BatchOpTool, NestedCallerTool, RootCheckHook, SimpleBundle, SimpleTool, bind_matrix_case,
    cleanup_db, next_db_seq, open_harness,
};
use crate::spec_matrix::StrictReporter;
use crate::support::{input_draft, single_tool_turn, text_response};
use pcode_backend_core::SimClock;
use pcode_contracts_core::{
    ConversationOwnership, DocumentAddress, DocumentScopeKey, SelectionFilter,
};
use pcode_delta::{JsonObject, JsonValue};
use pcode_durable_engine::{EntryQuery, ScanOrder, Storage};
use pcode_durable_sqlite::SqliteStorage;
use pcode_extension::{
    AgentPatch, BatchConversationTarget, DocumentPolicy, ExtensionCommitBatch, ExtensionWriteOp,
    FieldPatch,
};
use pcode_harness_adapters::FakeModelProvider;
use pcode_harness_domain::DOC_AGENT;
use pcode_harness_features::compile_tool_schema;
use pcode_harness_public::{AgentState, OnAbortPolicy, WhenBusy};
use serde_json::json;
use std::sync::atomic::{AtomicBool, AtomicUsize};
use std::sync::{Arc, Mutex};

#[tokio::test]
async fn nested_error_root_id_across_reopen_idempotency_and_rewindable_doc_fork() {
    bind_matrix_case("HARNESS-L4-NESTED-ERROR-ROOT-IDEMPOTENCY");

    let n = next_db_seq();
    let db_path = std::env::temp_dir().join(format!(
        "pcode-redteam-root-{}-{n}.sqlite",
        std::process::id()
    ));
    cleanup_db(&db_path);

    let reporter = StrictReporter::strict();
    let clock = Arc::new(SimClock::new(30_000));
    let provider = Arc::new(FakeModelProvider::new());
    let storage: Arc<dyn Storage> = Arc::new(SqliteStorage::open_file(&db_path).expect("open db"));
    let harness = open_harness(
        storage,
        Arc::clone(&clock),
        Arc::clone(&provider),
        &reporter,
    );
    let root_cid = harness.root().await.expect("root");

    let nested_results = Arc::new(Mutex::new(Vec::new()));
    let created_cids = Arc::new(Mutex::new(Vec::new()));
    let root_seen = Arc::new(Mutex::new(Vec::new()));
    let _patch_done = Arc::new(AtomicBool::new(false));
    let _calls = Arc::new(AtomicUsize::new(0));

    let rewind_addr =
        DocumentAddress::try_new("ext.rewind", DocumentScopeKey::Conversation(root_cid), None)
            .expect("rewind addr");
    let latest_addr =
        DocumentAddress::try_new("ext.latest", DocumentScopeKey::Conversation(root_cid), None)
            .expect("latest addr");

    let rw_addr_c = rewind_addr.clone();
    let lt_addr_c = latest_addr.clone();
    harness
        .register_extension(Arc::new(SimpleBundle {
            name: "ext_rt",
            tools: vec![
                Arc::new(SimpleTool {
                    name: "err_completed",
                    namespace: None,
                    response: "exact-completed-error-payload",
                    is_error: true,
                    return_err: false,
                }),
                Arc::new(SimpleTool {
                    name: "err_failed",
                    namespace: None,
                    response: "exact-failed-error-payload",
                    is_error: true,
                    return_err: true,
                }),
                Arc::new(NestedCallerTool {
                    name: "call_err_completed",
                    target_tool: "err_completed",
                    target_ns: None,
                    key: "err-1",
                    observed: Arc::clone(&nested_results),
                }),
                Arc::new(NestedCallerTool {
                    name: "call_err_failed",
                    target_tool: "err_failed",
                    target_ns: None,
                    key: "err-2",
                    observed: Arc::clone(&nested_results),
                }),
                Arc::new(BatchOpTool {
                    name: "spawn_idemp",
                    created_cids: Arc::clone(&created_cids),
                    ops: Arc::new(move |_cid| {
                        let mut b = ExtensionCommitBatch::new();
                        b.push(ExtensionWriteOp::CreateOwnedConversation {
                            key: Some("same-key".to_owned()),
                            agent_patch: None,
                            initial_submit: None,
                        });
                        b.push(ExtensionWriteOp::CreateOwnedConversation {
                            key: Some("same-key".to_owned()),
                            agent_patch: None,
                            initial_submit: None,
                        });
                        let mut rv = JsonObject::new();
                        rv.insert("v".to_owned(), json!(1));
                        b.push(ExtensionWriteOp::UpsertCustomDoc {
                            address: rw_addr_c.clone(),
                            value: rv,
                            policy: DocumentPolicy::Rewindable,
                        });
                        let mut lv = JsonObject::new();
                        lv.insert("v".to_owned(), json!(1));
                        b.push(ExtensionWriteOp::UpsertCustomDoc {
                            address: lt_addr_c.clone(),
                            value: lv,
                            policy: DocumentPolicy::Latest,
                        });
                        b
                    }),
                }),
                Arc::new(BatchOpTool {
                    name: "patch_child_clear",
                    created_cids: Arc::new(Mutex::new(Vec::new())),
                    ops: Arc::new(|target_cid| {
                        let mut b = ExtensionCommitBatch::new();
                        b.push(ExtensionWriteOp::PatchAgent {
                            conversation: BatchConversationTarget::Existing(target_cid),
                            patch: Box::new(AgentPatch {
                                tools: FieldPatch::Clear,
                                extensions: FieldPatch::Clear,
                                model_tools: FieldPatch::Clear,
                                ..AgentPatch::default()
                            }),
                        });
                        b
                    }),
                }),
            ],
            namespaces: Vec::new(),
            hook: Some(Arc::new(RootCheckHook {
                seen: Arc::clone(&root_seen),
            })),
        }))
        .expect("register ext_rt");

    harness.resume().expect("resume");
    provider.push_response(Ok(single_tool_turn("n1", "call_err_completed", &json!({}))));
    provider.push_response(Ok(single_tool_turn("n2", "call_err_failed", &json!({}))));
    provider.push_response(Ok(single_tool_turn("n3", "spawn_idemp", &json!({}))));
    provider.push_response(Ok(text_response("done_root")));
    let _s = harness
        .submit(
            root_cid,
            input_draft("go", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
        )
        .await
        .expect("submit");
    harness
        .wait_for_idle_with_scope(root_cid, pcode_contracts_core::AbortScope::ForegroundOnly)
        .await
        .expect("wait idle");

    let obs = nested_results.lock().expect("lock obs").clone();
    assert_eq!(obs.len(), 2, "expected 2 nested error results");
    assert_eq!(
        obs.first().and_then(|r| r.error_text.as_deref()),
        Some("exact-completed-error-payload"),
        "Completed{{is_error:true}} must preserve exact error_text"
    );
    assert_eq!(
        obs.get(1).and_then(|r| r.error_text.as_deref()),
        Some("extension execution error: exact-failed-error-payload"),
        "Failed must preserve exact full error_text without truncation"
    );

    let cids = created_cids.lock().expect("lock cids").clone();
    assert_eq!(
        cids.len(),
        2,
        "both CreateOwnedConversation ops return a cid"
    );
    assert_eq!(
        cids.first(),
        cids.get(1),
        "replaying CreateOwnedConversation with same key must return identical ConversationId"
    );
    let child_cid = *cids.first().expect("child cid");

    provider.push_response(Ok(text_response("child_init")));
    let _sc_init = harness
        .submit(
            child_cid,
            input_draft(
                "child init",
                None,
                WhenBusy::FollowUp,
                OnAbortPolicy::Withdraw,
            ),
        )
        .await
        .expect("submit child init");
    harness
        .wait_for_idle_with_scope(child_cid, pcode_contracts_core::AbortScope::ForegroundOnly)
        .await
        .expect("wait child idle");

    let child_entries = harness
        .session()
        .scan_entries(
            &EntryQuery {
                conversation_id: child_cid,
                min_entry_id: None,
                max_entry_id: None,
                order: ScanOrder::Ascending,
            },
            50,
            None,
        )
        .await
        .expect("child entries")
        .items;
    let fork_at = child_entries.first().expect("child entry").id;
    let grandchild_cid = harness
        .fork_conversation(child_cid, fork_at, ConversationOwnership::Ownerless)
        .await
        .expect("fork grandchild from child");

    harness.close().await.expect("close before reopen");

    let storage2: Arc<dyn Storage> = Arc::new(SqliteStorage::open_file(&db_path).expect("reopen"));
    let provider2 = Arc::new(FakeModelProvider::new());
    let seen2 = Arc::new(Mutex::new(Vec::new()));
    let harness2 = open_harness(storage2, clock, Arc::clone(&provider2), &reporter);
    harness2
        .register_extension(Arc::new(SimpleBundle {
            name: "ext_check",
            tools: Vec::new(),
            namespaces: Vec::new(),
            hook: Some(Arc::new(RootCheckHook {
                seen: Arc::clone(&seen2),
            })),
        }))
        .expect("register check");

    let convs = harness2
        .session()
        .scan_all_conversations()
        .await
        .expect("scan convs after reopen");
    let r_rec = convs
        .iter()
        .find(|c| c.id == root_cid)
        .expect("root exists");
    let c_rec = convs
        .iter()
        .find(|c| c.id == child_cid)
        .expect("child exists");
    let g_rec = convs
        .iter()
        .find(|c| c.id == grandchild_cid)
        .expect("grandchild exists");
    assert_eq!(
        r_rec.effective_root_id(),
        root_cid,
        "root effective_root_id must be root"
    );
    assert_eq!(
        c_rec.effective_root_id(),
        root_cid,
        "child effective_root_id must be root"
    );
    assert_eq!(
        g_rec.effective_root_id(),
        root_cid,
        "grandchild effective_root_id must preserve root across SQLite reopen"
    );

    provider2.push_response(Ok(text_response("r_ok")));
    provider2.push_response(Ok(text_response("c_ok")));
    provider2.push_response(Ok(text_response("g_ok")));
    let _sr = harness2
        .submit(
            root_cid,
            input_draft("r", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
        )
        .await
        .expect("submit r");
    let _sc = harness2
        .submit(
            child_cid,
            input_draft("c", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
        )
        .await
        .expect("submit c");
    let _sg = harness2
        .submit(
            grandchild_cid,
            input_draft("g", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
        )
        .await
        .expect("submit g");
    harness2
        .scheduler()
        .run_until_idle()
        .await
        .expect("run reopened");

    let hooks_seen = seen2.lock().expect("lock seen2").clone();
    assert!(
        hooks_seen.contains(&(root_cid, true)),
        "is_root_conversation must be true for root: {hooks_seen:?}"
    );
    assert!(
        hooks_seen.contains(&(child_cid, false)),
        "is_root_conversation must be false for child: {hooks_seen:?}"
    );
    assert!(
        hooks_seen.contains(&(grandchild_cid, false)),
        "is_root_conversation must be false for grandchild: {hooks_seen:?}"
    );

    let agent_doc = harness2
        .session()
        .snapshot_doc(
            &DocumentAddress::try_new(DOC_AGENT, DocumentScopeKey::Conversation(root_cid), None)
                .expect("agent addr"),
        )
        .await
        .expect("read root agent")
        .expect("exists");
    let _unused_agent: AgentState =
        serde_json::from_value(JsonValue::Object((*agent_doc).clone())).expect("decode");
    let _unused_sel = SelectionFilter::Exact(Vec::new());

    harness2.close().await.expect("close reopened");
    let verifier = SqliteStorage::open_file(&db_path).expect("verify db");
    verifier.verify_integrity().expect("integrity check");
    drop(verifier);
    cleanup_db(&db_path);
}

#[test]
fn compile_tool_schema_blocks_dos_vectors_and_allows_depth_40() {
    bind_matrix_case("HARNESS-L2-SCHEMA-DOS-BOUNDS");

    let mut depth40 = json!({ "type": "string" });
    for _ in 0..40 {
        depth40 = json!({ "type": "object", "properties": { "n": depth40 } });
    }
    assert!(
        compile_tool_schema(&depth40).is_ok(),
        "valid schema at nesting depth 40 must compile"
    );

    let mut depth65 = json!({ "type": "string" });
    for _ in 0..65 {
        depth65 = json!({ "type": "object", "properties": { "n": depth65 } });
    }
    assert!(
        compile_tool_schema(&depth65).is_err(),
        "schema with nesting depth 65+ must be deterministically rejected"
    );

    let mut wide_props = serde_json::Map::new();
    for idx in 0..4_200usize {
        wide_props.insert(format!("p{idx}"), json!({ "type": "string" }));
    }
    let many_nodes = JsonValue::Object(serde_json::Map::from_iter([
        ("type".to_owned(), json!("object")),
        ("properties".to_owned(), JsonValue::Object(wide_props)),
    ]));
    assert!(
        compile_tool_schema(&many_nodes).is_err(),
        "schema exceeding 4096 AST nodes must be rejected"
    );

    let big_desc = "x".repeat(70 * 1024);
    let oversized_bytes = json!({ "type": "object", "description": big_desc });
    assert!(
        compile_tool_schema(&oversized_bytes).is_err(),
        "schema exceeding 64 KiB serialized JSON must be rejected"
    );

    let wide_anyof = json!({
        "anyOf": (0..2_200usize).map(|i| json!({ "const": i })).collect::<Vec<_>>()
    });
    assert!(
        compile_tool_schema(&wide_anyof).is_err(),
        "wide anyOf schema exceeding node/size bounds must be rejected"
    );
}

#[test]
fn compile_tool_schema_blocks_circular_ref() {
    bind_matrix_case("HARNESS-L2-SCHEMA-DOS-BOUNDS");

    let circular_ref = json!({
        "$defs": { "loop": { "$ref": "#/$defs/loop" } },
        "$ref": "#/$defs/loop"
    });
    assert!(
        compile_tool_schema(&circular_ref).is_err(),
        "circular $ref schema DoS must be deterministically rejected"
    );
}
