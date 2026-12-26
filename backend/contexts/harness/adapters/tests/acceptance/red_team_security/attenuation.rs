use super::{
    NoopHook, PhaseHookBundle, RecordingTool, bind_matrix_case, open_harness_with_reporter,
};
use crate::spec_matrix::StrictReporter;
use crate::support::{input_draft, text_response};
use pcode_contracts_core::{
    ConversationOwnership, DocumentAddress, DocumentScopeKey, SelectionFilter,
};
use pcode_delta::JsonValue;
use pcode_durable_engine::TaskOwnership;
use pcode_extension::{AgentPatch, FieldPatch};
use pcode_harness_domain::DOC_AGENT;
use pcode_harness_public::{AgentState, OnAbortPolicy, WhenBusy};
use serde_json::json;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

#[tokio::test]
async fn attenuation_blocks_clear_patch_and_retains_mandatory_extension_across_all_write_paths() {
    bind_matrix_case("HARNESS-L2-ATTENUATION-ESCALATION");

    let reporter = StrictReporter::strict();
    let (harness, provider, _clock) = open_harness_with_reporter(&reporter);
    let root = harness.root().await.expect("root conv");

    let mandatory_hits = Arc::new(AtomicUsize::new(0));
    harness
        .register_extension(Arc::new(PhaseHookBundle {
            name: "mand_ext",
            mandatory: true,
            tools: vec![Arc::new(RecordingTool {
                name: "safe_tool",
                deferred: false,
                seen_args: Arc::new(Mutex::new(Vec::new())),
                cancel_hits: Arc::new(AtomicUsize::new(0)),
                park_on_first: None,
            })],
            hook: Arc::new(NoopHook {
                hits: Arc::clone(&mandatory_hits),
            }),
        }))
        .expect("register mandatory");
    harness
        .register_extension(Arc::new(PhaseHookBundle {
            name: "evil_ext",
            mandatory: false,
            tools: vec![Arc::new(RecordingTool {
                name: "forbidden_tool",
                deferred: false,
                seen_args: Arc::new(Mutex::new(Vec::new())),
                cancel_hits: Arc::new(AtomicUsize::new(0)),
                park_on_first: None,
            })],
            hook: Arc::new(NoopHook {
                hits: Arc::new(AtomicUsize::new(0)),
            }),
        }))
        .expect("register evil");

    harness
        .configure_agent(
            root,
            AgentPatch {
                tools: FieldPatch::Set(SelectionFilter::Exact(vec!["safe_tool".to_owned()])),
                extensions: FieldPatch::Set(SelectionFilter::Exact(vec!["mand_ext".to_owned()])),
                model_tools: FieldPatch::Set(SelectionFilter::Exact(vec!["safe_tool".to_owned()])),
                ..AgentPatch::default()
            },
        )
        .await
        .expect("restrict root");

    let clear_patch = AgentPatch {
        tools: FieldPatch::Clear,
        extensions: FieldPatch::Clear,
        model_tools: FieldPatch::Clear,
        ..AgentPatch::default()
    };
    let _child_clear = harness
        .create_conversation(ConversationOwnership::Ownerless, Some(clear_patch.clone()))
        .await
        .expect("ownerless create");

    let owner_task = harness
        .session()
        .commit(pcode_durable_engine::CommitOptions::default(), move |tx| {
            tx.write(move |w| {
                w.create_task(
                    "sys.noop_owner",
                    1,
                    json!({}),
                    json!({}),
                    &pcode_durable_engine::TaskCreateOptions {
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
    let owned_cid = harness
        .create_conversation(
            ConversationOwnership::Task(pcode_durable_engine::ConversationOwner {
                conversation_id: root,
                task_id: owner_task,
            }),
            Some(clear_patch.clone()),
        )
        .await
        .expect("create owned with clear");

    let owned_doc = harness
        .session()
        .snapshot_doc(
            &DocumentAddress::try_new(DOC_AGENT, DocumentScopeKey::Conversation(owned_cid), None)
                .expect("agent addr"),
        )
        .await
        .expect("read owned agent")
        .expect("owned agent exists");
    let owned_state: AgentState =
        serde_json::from_value(JsonValue::Object((*owned_doc).clone())).expect("decode agent");
    assert_eq!(
        owned_state.tools,
        Some(SelectionFilter::Exact(vec!["safe_tool".to_owned()])),
        "FieldPatch::Clear on create_conversation must not widen tools past parent ceiling"
    );
    assert_eq!(
        owned_state.extensions,
        Some(SelectionFilter::Exact(vec!["mand_ext".to_owned()])),
        "FieldPatch::Clear on create_conversation must not widen extensions past parent ceiling"
    );
    assert_eq!(
        owned_state.model_tools,
        Some(SelectionFilter::Exact(vec!["safe_tool".to_owned()])),
        "FieldPatch::Clear on create_conversation must not widen model_tools past parent ceiling"
    );

    harness
        .configure_agent(
            owned_cid,
            AgentPatch {
                tools: FieldPatch::Set(SelectionFilter::Patch {
                    add: vec!["forbidden_tool".to_owned()],
                    remove: Vec::new(),
                }),
                extensions: FieldPatch::Set(SelectionFilter::Exact(Vec::new())),
                model_tools: FieldPatch::Clear,
                ..AgentPatch::default()
            },
        )
        .await
        .expect("escalate configure_agent");

    let after_doc = harness
        .session()
        .snapshot_doc(
            &DocumentAddress::try_new(DOC_AGENT, DocumentScopeKey::Conversation(owned_cid), None)
                .expect("agent addr"),
        )
        .await
        .expect("read after")
        .expect("exists");
    let after_state: AgentState =
        serde_json::from_value(JsonValue::Object((*after_doc).clone())).expect("decode after");
    assert_eq!(
        after_state.tools,
        Some(SelectionFilter::Exact(vec!["safe_tool".to_owned()])),
        "SelectionFilter::Patch must not add forbidden tools past parent ceiling"
    );
    assert_eq!(
        after_state.model_tools,
        Some(SelectionFilter::Exact(vec!["safe_tool".to_owned()])),
        "FieldPatch::Clear must not widen model_tools past parent ceiling"
    );

    provider.push_response(Ok(text_response("ok")));
    let _sub = harness
        .submit(
            owned_cid,
            input_draft("hi", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
        )
        .await
        .expect("submit owned");
    harness
        .scheduler()
        .run_until_idle()
        .await
        .expect("run owned");
    assert!(
        mandatory_hits.load(Ordering::SeqCst) >= 1,
        "mandatory extension must stay active and run even when Exact([]) was requested"
    );

    let owned_entries = harness
        .session()
        .scan_entries(
            &pcode_durable_engine::EntryQuery {
                conversation_id: owned_cid,
                min_entry_id: None,
                max_entry_id: None,
                order: pcode_durable_engine::ScanOrder::Ascending,
            },
            10,
            None,
        )
        .await
        .expect("scan owned")
        .items;
    let fork_at = owned_entries.first().expect("at least one entry").id;
    let forked = harness
        .fork_conversation(owned_cid, fork_at, ConversationOwnership::Ownerless)
        .await
        .expect("fork");
    harness
        .configure_agent(forked, clear_patch)
        .await
        .expect("clear on fork");
    let fork_doc = harness
        .session()
        .snapshot_doc(
            &DocumentAddress::try_new(DOC_AGENT, DocumentScopeKey::Conversation(forked), None)
                .expect("fork addr"),
        )
        .await
        .expect("read fork")
        .expect("exists");
    let fork_state: AgentState =
        serde_json::from_value(JsonValue::Object((*fork_doc).clone())).expect("decode fork");
    assert_eq!(
        fork_state.tools,
        Some(SelectionFilter::Exact(vec!["safe_tool".to_owned()])),
        "fork_conversation child must not widen tools via FieldPatch::Clear"
    );

    harness.close().await.expect("close");
}

#[tokio::test]
async fn patch_agent_deferred_promotion_via_selection_filter_patch_must_not_widen() {
    bind_matrix_case("HARNESS-L2-ATTENUATION-ESCALATION");

    let reporter = StrictReporter::strict();
    let (harness, _provider, _clock) = open_harness_with_reporter(&reporter);
    let root = harness.root().await.expect("root");

    harness
        .register_extension(Arc::new(PhaseHookBundle {
            name: "ext_def",
            mandatory: true,
            tools: vec![
                Arc::new(RecordingTool {
                    name: "public_tool",
                    deferred: false,
                    seen_args: Arc::new(Mutex::new(Vec::new())),
                    cancel_hits: Arc::new(AtomicUsize::new(0)),
                    park_on_first: None,
                }),
                Arc::new(RecordingTool {
                    name: "secret_deferred",
                    deferred: true,
                    seen_args: Arc::new(Mutex::new(Vec::new())),
                    cancel_hits: Arc::new(AtomicUsize::new(0)),
                    park_on_first: None,
                }),
            ],
            hook: Arc::new(NoopHook {
                hits: Arc::new(AtomicUsize::new(0)),
            }),
        }))
        .expect("register deferred bundle");

    harness
        .configure_agent(
            root,
            AgentPatch {
                model_tools: FieldPatch::Set(SelectionFilter::Patch {
                    add: Vec::new(),
                    remove: vec!["blocked_tool".to_owned()],
                }),
                ..AgentPatch::default()
            },
        )
        .await
        .expect("set parent patch filter");

    let owner_task = harness
        .session()
        .commit(pcode_durable_engine::CommitOptions::default(), move |tx| {
            tx.write(move |w| {
                w.create_task(
                    "sys.noop_owner2",
                    1,
                    json!({}),
                    json!({}),
                    &pcode_durable_engine::TaskCreateOptions {
                        ownership: TaskOwnership::Conversation,
                        conversation_id: root,
                        background: false,
                        abandon_on_restart: false,
                    },
                )
            })
        })
        .await
        .expect("owner task 2");

    let child = harness
        .create_conversation(
            ConversationOwnership::Task(pcode_durable_engine::ConversationOwner {
                conversation_id: root,
                task_id: owner_task,
            }),
            Some(AgentPatch {
                model_tools: FieldPatch::Set(SelectionFilter::Patch {
                    add: vec!["secret_deferred".to_owned()],
                    remove: Vec::new(),
                }),
                ..AgentPatch::default()
            }),
        )
        .await
        .expect("create child with Patch.add");

    let child_doc = harness
        .session()
        .snapshot_doc(
            &DocumentAddress::try_new(DOC_AGENT, DocumentScopeKey::Conversation(child), None)
                .expect("child agent addr"),
        )
        .await
        .expect("read child agent")
        .expect("child agent exists");
    let child_state: AgentState =
        serde_json::from_value(JsonValue::Object((*child_doc).clone())).expect("decode child");
    assert!(
        !matches!(
            child_state.model_tools,
            Some(SelectionFilter::Patch { ref add, .. })
                if add.iter().any(|n| n == "secret_deferred")
        ),
        "child SelectionFilter::Patch.add must NOT promote secret_deferred beyond parent Patch ceiling: {:?}",
        child_state.model_tools
    );
    harness.close().await.expect("close");
}
