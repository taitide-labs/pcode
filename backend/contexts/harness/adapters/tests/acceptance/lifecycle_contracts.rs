use crate::support::{
    SqliteStorage, TestEnv, all_entries, assert_harness_invariants, input_draft,
    read_provider_state, text_response,
};
use pcode_backend_core::{Clock, SimClock};
use pcode_contracts_core::AbortScope;
use pcode_delta::JsonValue;
use pcode_durable_engine::{
    CommitOptions, ConversationOwnership, DocumentAddress, DocumentScopeKey, SubmissionStatus,
};
use pcode_harness_adapters::{AbortSubmissionResult, FakeModelProvider, Harness};
use pcode_harness_domain::{
    AssistantMessage, AssistantStopReason, DeferredHandle, ModelMessage, ModelUsage,
};
use pcode_harness_features::ModelResponse;
use pcode_harness_public::{
    AgentPatch, AgentState, FieldPatch, HarnessSettings, OnAbortPolicy, SubmitDraft, WhenBusy,
};
use pcode_model::ModelRef;
use serde_json::json;
use std::sync::Arc;

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "end-to-end fork session rotation and abort submission lifecycle test"
)]
async fn fork_rotates_provider_session_id_and_abort_submission_withdraws_queued() {
    TestEnv::run_multi_scenario(HarnessSettings::default(), |env| async move {
        let root_id = env.harness.root().await.expect("root");
        let sid1 = read_provider_state(&env.harness, root_id)
            .await
            .session_id
            .expect("sid1");

        env.provider.push_response(Ok(text_response("seed")));
        let _ = env
            .harness
            .submit(
                root_id,
                input_draft("seed", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
            )
            .await
            .expect("submit seed");
        env.harness.run_until_idle().await.expect("run seed");

        let entries = all_entries(&env.harness, root_id).await;
        let head = entries.last().expect("head entry").id;
        let forked = env
            .harness
            .fork_conversation(root_id, head, ConversationOwnership::Ownerless)
            .await
            .expect("fork");
        let sid2 = read_provider_state(&env.harness, forked)
            .await
            .session_id
            .expect("sid2");
        assert_ne!(sid1, sid2, "fork must mint a fresh provider sessionId");

        let idle_graph = env.harness.inspect().await.expect("inspect idle");
        assert!(idle_graph.tasks.is_empty(), "idle graph must have no tasks");

        env.provider.push_response(Ok(ModelResponse {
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
                    id: "batch-abort".to_owned(),
                    expires_at: None,
                    poll_after_ms: Some(1_000),
                    data: None,
                }),
                error_message: None,
                duration_ms: None,
            },
        }));
        let _running = env
            .harness
            .submit(
                root_id,
                input_draft("busy", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
            )
            .await
            .expect("submit busy");
        env.harness.run_until_idle().await.expect("park in poll");
        let busy_graph = env.harness.inspect().await.expect("inspect busy");
        assert!(
            !busy_graph.tasks.is_empty(),
            "parked poll must appear in task graph"
        );
        let queued = env
            .harness
            .submit(
                root_id,
                input_draft(
                    "withdraw me",
                    None,
                    WhenBusy::FollowUp,
                    OnAbortPolicy::Withdraw,
                ),
            )
            .await
            .expect("submit queued");
        assert_eq!(
            queued.status,
            SubmissionStatus::Queued,
            "follow-up while busy must queue"
        );
        assert_eq!(
            env.harness
                .abort_submission(queued.submission_id)
                .await
                .expect("abort submission"),
            AbortSubmissionResult::Withdrawn,
            "abort_submission on queued item must withdraw it"
        );
        let _aborted = env
            .harness
            .abort_conversation(root_id, AbortScope::ForegroundOnly)
            .await
            .expect("abort conv");
        env.harness.run_until_idle().await.expect("drain abort");
        assert_eq!(
            env.provider.cancelled_deferred_handles(),
            vec!["batch-abort"],
            "aborting parked poll must cancel deferred handle"
        );
        (env, vec![root_id, forked])
    })
    .await;
}

#[tokio::test]
async fn continue_drains_queued_inbox_and_read_only_mode_blocks_writes() {
    let mem = Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    let clock: Arc<dyn Clock> = Arc::new(SimClock::new(80_000));
    let provider = Arc::new(FakeModelProvider::new());
    let h = Harness::open(
        Arc::<SqliteStorage>::clone(&mem),
        Arc::clone(&clock),
        Arc::<FakeModelProvider>::clone(&provider),
        HarnessSettings::default(),
    )
    .expect("open writable");
    let cid = h
        .create_conversation(ConversationOwnership::Ownerless, None)
        .await
        .expect("create");
    provider.push_response(Ok(text_response("first")));
    let _ = h
        .submit(
            cid,
            input_draft("hello", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
        )
        .await
        .expect("submit");
    h.run_until_idle().await.expect("run");

    provider.push_response(Ok(text_response("continued")));
    let cont = h
        .submit(
            cid,
            SubmitDraft::Continue {
                request_id: Some("cont-1".to_owned()),
                notify: None,
            },
        )
        .await
        .expect("submit continue");
    assert_eq!(
        cont.status,
        SubmissionStatus::Placed,
        "continue on idle conversation must place directly"
    );
    h.run_until_idle().await.expect("run continue");
    assert_harness_invariants(&h, cid).await;
    h.close().await.expect("close writable");

    let ro = Harness::open(
        mem,
        clock,
        provider,
        HarnessSettings {
            read_only: true,
            ..HarnessSettings::default()
        },
    )
    .expect("open read-only");
    ro.reconcile_on_open()
        .await
        .expect("read-only reconcile_on_open is no-op");
    let wake = ro.wake().await.expect("read-only wake returns inactive");
    assert!(!wake.active, "read-only wake must not be active");
    assert!(ro.resume().is_err(), "read-only resume must be rejected");
    let graph = ro.inspect().await.expect("read-only inspect");
    assert!(graph.tasks.is_empty(), "task graph should be idle");
    let ro_ctx = ro.context(cid, None).await.expect("read-only context");
    assert!(
        !ro_ctx.messages.is_empty(),
        "read-only context should retain committed messages"
    );
    let write_err = ro
        .submit(
            cid,
            input_draft("blocked", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
        )
        .await;
    assert!(write_err.is_err(), "read-only submit must be rejected");
    ro.close().await.expect("close read-only");
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "verifies task-owned conversation inherits parent sys.agent once and merges patch without later propagation"
)]
async fn task_owned_conversation_copies_owner_sys_agent_once_and_merges_patch() {
    TestEnv::run_multi_scenario(HarnessSettings::default(), |env| async move {
        let parent_cid = env
            .harness
            .create_conversation(
                ConversationOwnership::Ownerless,
                Some(AgentPatch {
                    model: FieldPatch::Set(
                        ModelRef::try_new("default", "model-parent-v1").expect("valid ref"),
                    ),
                    max_turns: FieldPatch::Set(std::num::NonZeroU32::new(7).expect("non-zero")),
                    cwd: FieldPatch::Set("/workspace/root".to_owned()),
                    ..AgentPatch::default()
                }),
            )
            .await
            .expect("create parent conversation");

        let owner_tid = env
            .harness
            .session()
            .commit(CommitOptions::default(), move |tx| {
                tx.write(|w| {
                    w.create_task(
                        "ext.owner",
                        1,
                        json!({}),
                        json!({ "phase": "run" }),
                        &pcode_durable_engine::TaskCreateOptions {
                            ownership: pcode_durable_engine::TaskOwnership::Conversation,
                            conversation_id: parent_cid,
                            background: false,
                            abandon_on_restart: false,
                        },
                    )
                })
            })
            .await
            .expect("create owner task");

        let child_cid = env
            .harness
            .create_conversation(
                ConversationOwnership::Task(pcode_durable_engine::ConversationOwner {
                    conversation_id: parent_cid,
                    task_id: owner_tid,
                }),
                Some(AgentPatch {
                    cwd: FieldPatch::Set("/workspace/sub".to_owned()),
                    ..AgentPatch::default()
                }),
            )
            .await
            .expect("create task-owned child conversation");

        env.harness
            .configure_agent(
                parent_cid,
                AgentPatch {
                    model: FieldPatch::Set(
                        ModelRef::try_new("default", "model-parent-v2").expect("valid ref"),
                    ),
                    max_turns: FieldPatch::Set(std::num::NonZeroU32::new(3).expect("non-zero")),
                    ..AgentPatch::default()
                },
            )
            .await
            .expect("update parent agent");

        let child_addr = DocumentAddress::try_new(
            pcode_harness_domain::DOC_AGENT,
            DocumentScopeKey::Conversation(child_cid),
            None,
        )
        .expect("valid sys.agent address");
        let child_agent_doc = env
            .harness
            .session()
            .snapshot_doc(&child_addr)
            .await
            .expect("read child agent doc")
            .expect("child agent doc exists");
        let child_agent: AgentState =
            serde_json::from_value(JsonValue::Object((*child_agent_doc).clone()))
                .expect("decode child agent");
        assert_eq!(
            child_agent.model,
            Some(ModelRef::try_new("default", "model-parent-v1").expect("valid ref")),
            "child must inherit parent model at creation time without later propagation"
        );
        assert_eq!(
            child_agent.max_turns,
            std::num::NonZeroU32::new(7),
            "child must inherit parent max_turns"
        );
        assert_eq!(
            child_agent.cwd.as_deref(),
            Some("/workspace/sub"),
            "child patch must override only patched fields"
        );
        assert!(
            serde_json::from_value::<AgentState>(json!({ "maxTurns": 0 })).is_err(),
            "zero maxTurns must be rejected at deserialization time by NonZeroU32"
        );
        (env, vec![parent_cid, child_cid])
    })
    .await;
}

#[tokio::test]
async fn drain_inbox_with_write_returns_entry_id_and_rejects_empty_request_id() {
    TestEnv::run_scenario(HarnessSettings::default(), |env| async move {
        let cid = env
            .harness
            .create_conversation(ConversationOwnership::Ownerless, None)
            .await
            .expect("create conv");

        let bad_req = env
            .harness
            .submit(
                cid,
                input_draft("bad", Some(""), WhenBusy::Steer, OnAbortPolicy::Withdraw),
            )
            .await;
        assert!(
            matches!(
                bad_req,
                Err(pcode_harness_domain::HarnessError::InvalidRequestId { .. })
            ),
            "empty request id must be rejected with InvalidRequestId"
        );

        let _running = env
            .harness
            .submit(
                cid,
                input_draft("first", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
            )
            .await
            .expect("submit first");
        let _keep = env
            .harness
            .submit(
                cid,
                input_draft("kept", None, WhenBusy::FollowUp, OnAbortPolicy::Keep),
            )
            .await
            .expect("submit kept");
        let _abort = env
            .harness
            .abort_conversation(cid, AbortScope::ForegroundOnly)
            .await
            .expect("abort conv");
        env.harness.run_until_idle().await.expect("drain abort");

        env.provider
            .push_response(Ok(text_response("answered kept")));
        let write_outcome = env
            .harness
            .submit(
                cid,
                SubmitDraft::Write {
                    draft: pcode_durable_engine::EntryDraft {
                        kind: "app.model-note".to_owned(),
                        model: Some(vec![ModelMessage::user_text("injected")]),
                        data: None,
                        head: None,
                        edits: Vec::new(),
                        by_task_id: None,
                    },
                    request_id: Some("w-drain-1".to_owned()),
                    notify: None,
                },
            )
            .await
            .expect("submit write while idle with queued item");
        assert!(
            write_outcome.entry_id.is_some(),
            "DrainInboxWithWrite must return the settled answerEntryId in SubmitOutcome.entry_id"
        );
        env.harness
            .run_until_idle()
            .await
            .expect("drain promoted run");

        let ghost_cid = pcode_durable_engine::ConversationId::new(999_999).expect("valid id");
        let missing = env
            .harness
            .abort_conversation(ghost_cid, AbortScope::ForegroundOnly)
            .await;
        assert!(
            matches!(
                missing,
                Err(pcode_harness_domain::HarnessError::Session(
                    pcode_durable_engine::SessionError::ConversationNotFound { .. }
                ))
            ),
            "abort_conversation must return ConversationNotFound for nonexistent id"
        );

        (env, cid)
    })
    .await;
}
