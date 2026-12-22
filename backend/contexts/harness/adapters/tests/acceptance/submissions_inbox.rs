use crate::support::{TestEnv, input_draft, text_response};
use pcode_durable_engine::{
    CommitOptions, ConversationOwner, ConversationOwnership, EntryDraft, SessionError,
    SubmissionStatus, TaskId,
};
use pcode_harness_domain::HarnessError;
use pcode_harness_features::ModelProviderError;
use pcode_harness_public::{
    AfterFailedRunPolicy, AgentState, ConversationWindow, HarnessSettings, OnAbortPolicy,
    SubmitDraft, WhenBusy,
};
use serde_json::json;

#[tokio::test]
async fn idempotent_request_id_and_display_only_write_fast_path() {
    TestEnv::run_scenario(HarnessSettings::default(), |env| async move {
        env.provider.push_response(Ok(text_response("hello back")));

        let cid = env
            .harness
            .create_conversation(
                ConversationOwnership::Ownerless,
                Some(AgentState {
                    model: Some("fake/v1".to_owned()),
                    instructions: Some("be concise".to_owned()),
                    ..AgentState::default()
                }),
            )
            .await
            .expect("create conversation");

        let first = env
            .harness
            .submit(
                cid,
                input_draft(
                    "hi",
                    Some("req-1"),
                    WhenBusy::Steer,
                    OnAbortPolicy::Withdraw,
                ),
            )
            .await
            .expect("submit first");
        assert!(!first.deduplicated);
        assert_eq!(first.status, SubmissionStatus::Placed);

        let dup = env
            .harness
            .submit(
                cid,
                input_draft(
                    "hi",
                    Some("req-1"),
                    WhenBusy::Steer,
                    OnAbortPolicy::Withdraw,
                ),
            )
            .await
            .expect("submit duplicate");
        assert!(dup.deduplicated);
        assert_eq!(dup.submission_id, first.submission_id);

        let conflict = env
            .harness
            .submit(
                cid,
                SubmitDraft::Continue {
                    request_id: Some("req-1".to_owned()),
                    notify: None,
                },
            )
            .await;
        assert!(matches!(
            conflict,
            Err(HarnessError::RequestIdConflict { .. })
        ));

        let note = env
            .harness
            .submit(
                cid,
                SubmitDraft::Write {
                    draft: EntryDraft {
                        kind: "app.ui-note".to_owned(),
                        model: None,
                        data: Some(json!({ "text": "immediate note" })),
                        head: None,
                        edits: Vec::new(),
                        by_task_id: None,
                    },
                    request_id: Some("note-1".to_owned()),
                    notify: None,
                },
            )
            .await
            .expect("submit display-only write");
        assert_eq!(note.status, SubmissionStatus::Done);
        assert!(note.entry_id.is_some());

        env.harness.run_until_idle().await.expect("run until idle");
        assert_eq!(env.provider.recorded_requests().len(), 1);
        let usage = env.harness.usage(cid).await.expect("read usage");
        assert_eq!(usage.models.get("fake/v1").map(|u| u.calls), Some(1));
        (env, cid)
    })
    .await;
}

#[tokio::test]
async fn abort_withdraws_regular_inputs_but_preserves_keep_and_dead_owner_is_rejected() {
    TestEnv::run_scenario(HarnessSettings::default(), |env| async move {
        let cid = env
            .harness
            .create_conversation(ConversationOwnership::Ownerless, None)
            .await
            .expect("create conversation");

        let _running = env
            .harness
            .submit(
                cid,
                input_draft("running", None, WhenBusy::Steer, OnAbortPolicy::Withdraw),
            )
            .await
            .expect("submit running");
        let drop_sub = env
            .harness
            .submit(
                cid,
                input_draft("drop", None, WhenBusy::Steer, OnAbortPolicy::Withdraw),
            )
            .await
            .expect("submit drop");
        let keep_sub = env
            .harness
            .submit(
                cid,
                input_draft("keep", None, WhenBusy::FollowUp, OnAbortPolicy::Keep),
            )
            .await
            .expect("submit keep");

        let abort_res = env
            .harness
            .abort_conversation(cid, false)
            .await
            .expect("abort conversation");
        assert_eq!(abort_res.withdrawn.len(), 1);
        assert_eq!(
            abort_res.withdrawn.first().map(|w| w.item.submission_id()),
            Some(drop_sub.submission_id)
        );

        env.harness.run_until_idle().await.expect("run until idle");
        assert!(matches!(
            env.harness
                .session()
                .get_submission(drop_sub.submission_id)
                .await
                .expect("get drop_sub"),
            Some(ref r) if r.status == SubmissionStatus::Unanswered
        ));
        assert!(matches!(
            env.harness
                .session()
                .get_submission(keep_sub.submission_id)
                .await
                .expect("get keep_sub"),
            Some(ref r) if r.status == SubmissionStatus::Queued
        ));

        let ghost_tid = TaskId::new(9999).expect("valid task id");
        let bad_owner = env
            .harness
            .session()
            .commit(CommitOptions::default(), async move |tx| {
                tx.write(|w| {
                    w.create_conversation(ConversationOwnership::Task(ConversationOwner {
                        conversation_id: cid,
                        task_id: ghost_tid,
                    }))
                })
            })
            .await;
        assert!(matches!(bad_owner, Err(SessionError::InvalidOwner { .. })));
        (env, cid)
    })
    .await;
}

#[tokio::test]
async fn after_failed_run_withdraw_settles_queued_inputs_unanswered() {
    TestEnv::run_scenario(
        HarnessSettings {
            after_failed_run: AfterFailedRunPolicy::Withdraw,
            ..HarnessSettings::default()
        },
        |env| async move {
            env.provider.push_response(Err(ModelProviderError::Fatal {
                detail: "bad api key".to_owned(),
            }));

            let cid = env
                .harness
                .create_conversation(ConversationOwnership::Ownerless, None)
                .await
                .expect("create conversation");
            let s1 = env
                .harness
                .submit(
                    cid,
                    input_draft("first", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
                )
                .await
                .expect("submit s1");
            let s2 = env
                .harness
                .submit(
                    cid,
                    input_draft("second", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
                )
                .await
                .expect("submit s2");

            env.harness.run_until_idle().await.expect("run until idle");
            assert!(matches!(
                env.harness
                    .session()
                    .get_submission(s1.submission_id)
                    .await
                    .expect("get s1"),
                Some(ref r) if r.status == SubmissionStatus::Unanswered
            ));
            assert!(matches!(
                env.harness
                    .session()
                    .get_submission(s2.submission_id)
                    .await
                    .expect("get s2"),
                Some(ref r) if r.status == SubmissionStatus::Unanswered
            ));
            (env, cid)
        },
    )
    .await;
}

#[tokio::test]
async fn after_failed_run_continue_starts_next_queued_input() {
    TestEnv::run_scenario(
        HarnessSettings {
            after_failed_run: AfterFailedRunPolicy::Continue,
            ..HarnessSettings::default()
        },
        |cont_env| async move {
            cont_env
                .provider
                .push_response(Err(ModelProviderError::Fatal {
                    detail: "first failed".to_owned(),
                }));
            cont_env
                .provider
                .push_response(Ok(text_response("second succeeded")));

            let cid2 = cont_env
                .harness
                .create_conversation(ConversationOwnership::Ownerless, None)
                .await
                .expect("create cid2");
            let c1 = cont_env
                .harness
                .submit(
                    cid2,
                    input_draft("one", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
                )
                .await
                .expect("submit c1");
            let c2 = cont_env
                .harness
                .submit(
                    cid2,
                    input_draft("two", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
                )
                .await
                .expect("submit c2");
            cont_env
                .harness
                .run_until_idle()
                .await
                .expect("run cid2 until idle");
            assert!(matches!(
                cont_env
                    .harness
                    .session()
                    .get_submission(c1.submission_id)
                    .await
                    .expect("get c1"),
                Some(ref r) if r.status == SubmissionStatus::Unanswered
            ));
            assert!(matches!(
                cont_env
                    .harness
                    .session()
                    .get_submission(c2.submission_id)
                    .await
                    .expect("get c2"),
                Some(ref r) if r.status == SubmissionStatus::Done
            ));
            (cont_env, cid2)
        },
    )
    .await;
}

#[tokio::test]
async fn fork_inherits_prefix_and_as_of_agent_without_mutating_parent() {
    TestEnv::run_multi_scenario(HarnessSettings::default(), |env| async move {
        env.provider
            .push_response(Ok(text_response("parent reply")));
        env.provider.push_response(Ok(text_response("child reply")));

        let parent = env
            .harness
            .create_conversation(
                ConversationOwnership::Ownerless,
                Some(AgentState {
                    model: Some("m/parent".to_owned()),
                    ..AgentState::default()
                }),
            )
            .await
            .expect("create parent");
        let _ = env
            .harness
            .submit(
                parent,
                input_draft("hello", None, WhenBusy::Steer, OnAbortPolicy::Withdraw),
            )
            .await
            .expect("submit parent");
        env.harness.run_until_idle().await.expect("run parent");

        let view = env
            .harness
            .conversation_view(parent, ConversationWindow::default())
            .await
            .expect("query parent view");
        let last_eid = view
            .entries
            .last()
            .map(|e| e.id)
            .expect("at least one entry in parent");

        let child = env
            .harness
            .fork_conversation(parent, last_eid, ConversationOwnership::Ownerless)
            .await
            .expect("fork child");
        let _ = env
            .harness
            .submit(
                child,
                input_draft("branch q", None, WhenBusy::Steer, OnAbortPolicy::Withdraw),
            )
            .await
            .expect("submit child");
        env.harness.run_until_idle().await.expect("run child");

        let parent_ctx = env
            .harness
            .context(parent, None)
            .await
            .expect("parent context");
        let child_ctx = env
            .harness
            .context(child, None)
            .await
            .expect("child context");
        assert!(child_ctx.messages.len() > parent_ctx.messages.len());
        (env, vec![parent, child])
    })
    .await;
}
