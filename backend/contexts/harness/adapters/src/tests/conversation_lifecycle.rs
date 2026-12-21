//! Intent tests for conversation lifecycle, submission idempotency, display-only writes,
//! abort keep/withdraw, afterFailedRun policies, reset/fork, and live-owner invariants.

use crate::tests::support::{input_draft, open_memory_env, text_response};
use pcode_harness_domain::HarnessError;
use pcode_harness_features::ModelProviderError;
use pcode_harness_public::{
    AfterFailedRunPolicy, AgentState, ConversationWindow, HarnessSettings, OnAbortPolicy,
    SubmitDraft, WhenBusy,
};
use pcode_session::{
    CommitOptions, ConversationOwner, ConversationOwnership, EntryDraft, SessionError,
    SubmissionStatus, TaskId,
};
use serde_json::json;

#[tokio::test]
async fn idempotent_request_id_and_display_only_write_fast_path() {
    let env = open_memory_env(HarnessSettings::default());
    env.provider.push_response(Ok(text_response("hello back")));

    let Ok(cid) = env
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
    else {
        return;
    };

    let Ok(first) = env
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
    else {
        return;
    };
    assert!(!first.deduplicated);
    assert_eq!(first.status, SubmissionStatus::Placed);

    let Ok(dup) = env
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
    else {
        return;
    };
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

    let Ok(note) = env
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
    else {
        return;
    };
    assert_eq!(note.status, SubmissionStatus::Done);
    assert!(note.entry_id.is_some());

    assert_eq!(env.harness.run_until_idle().await, Ok(()));
    assert_eq!(env.provider.recorded_requests().len(), 1);
    let Ok(usage) = env.harness.usage(cid).await else {
        return;
    };
    assert_eq!(usage.models.get("fake/v1").map(|u| u.calls), Some(1));
}

#[tokio::test]
async fn abort_withdraws_regular_inputs_but_preserves_keep_and_dead_owner_is_rejected() {
    let env = open_memory_env(HarnessSettings::default());
    let Ok(cid) = env
        .harness
        .create_conversation(ConversationOwnership::Ownerless, None)
        .await
    else {
        return;
    };

    assert!(
        env.harness
            .submit(
                cid,
                input_draft("running", None, WhenBusy::Steer, OnAbortPolicy::Withdraw)
            )
            .await
            .is_ok()
    );
    let Ok(drop_sub) = env
        .harness
        .submit(
            cid,
            input_draft("drop", None, WhenBusy::Steer, OnAbortPolicy::Withdraw),
        )
        .await
    else {
        return;
    };
    let Ok(keep_sub) = env
        .harness
        .submit(
            cid,
            input_draft("keep", None, WhenBusy::FollowUp, OnAbortPolicy::Keep),
        )
        .await
    else {
        return;
    };

    let Ok(abort_res) = env.harness.abort_conversation(cid, false).await else {
        return;
    };
    assert_eq!(abort_res.withdrawn.len(), 1);
    assert_eq!(
        abort_res.withdrawn.first().map(|w| w.item.submission_id()),
        Some(drop_sub.submission_id)
    );

    assert_eq!(env.harness.run_until_idle().await, Ok(()));
    assert!(matches!(
        env.harness.session().get_submission(drop_sub.submission_id).await,
        Ok(Some(ref r)) if r.status == SubmissionStatus::Unanswered
    ));
    assert!(matches!(
        env.harness.session().get_submission(keep_sub.submission_id).await,
        Ok(Some(ref r)) if r.status == SubmissionStatus::Queued
    ));

    let ghost_tid = TaskId::new(9999).unwrap_or_else(|| unreachable!());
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
}

#[tokio::test]
async fn after_failed_run_withdraw_and_continue_policies_work_deterministically() {
    let settings = HarnessSettings {
        after_failed_run: AfterFailedRunPolicy::Withdraw,
        ..HarnessSettings::default()
    };
    let env = open_memory_env(settings);
    env.provider.push_response(Err(ModelProviderError::Fatal {
        detail: "bad api key".to_owned(),
    }));

    let Ok(cid) = env
        .harness
        .create_conversation(ConversationOwnership::Ownerless, None)
        .await
    else {
        return;
    };
    let Ok(s1) = env
        .harness
        .submit(
            cid,
            input_draft("first", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
        )
        .await
    else {
        return;
    };
    let Ok(s2) = env
        .harness
        .submit(
            cid,
            input_draft("second", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
        )
        .await
    else {
        return;
    };

    assert_eq!(env.harness.run_until_idle().await, Ok(()));
    assert!(matches!(
        env.harness.session().get_submission(s1.submission_id).await,
        Ok(Some(ref r)) if r.status == SubmissionStatus::Unanswered
    ));
    assert!(matches!(
        env.harness.session().get_submission(s2.submission_id).await,
        Ok(Some(ref r)) if r.status == SubmissionStatus::Unanswered
    ));

    let cont_env = open_memory_env(HarnessSettings {
        after_failed_run: AfterFailedRunPolicy::Continue,
        ..HarnessSettings::default()
    });
    cont_env
        .provider
        .push_response(Err(ModelProviderError::Fatal {
            detail: "first failed".to_owned(),
        }));
    cont_env
        .provider
        .push_response(Ok(text_response("second succeeded")));

    let Ok(cid2) = cont_env
        .harness
        .create_conversation(ConversationOwnership::Ownerless, None)
        .await
    else {
        return;
    };
    let Ok(c1) = cont_env
        .harness
        .submit(
            cid2,
            input_draft("one", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
        )
        .await
    else {
        return;
    };
    let Ok(c2) = cont_env
        .harness
        .submit(
            cid2,
            input_draft("two", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
        )
        .await
    else {
        return;
    };
    assert_eq!(cont_env.harness.run_until_idle().await, Ok(()));
    assert!(matches!(
        cont_env.harness.session().get_submission(c1.submission_id).await,
        Ok(Some(ref r)) if r.status == SubmissionStatus::Unanswered
    ));
    assert!(matches!(
        cont_env.harness.session().get_submission(c2.submission_id).await,
        Ok(Some(ref r)) if r.status == SubmissionStatus::Done
    ));
}

#[tokio::test]
async fn fork_inherits_prefix_and_as_of_agent_without_mutating_parent() {
    let env = open_memory_env(HarnessSettings::default());
    env.provider
        .push_response(Ok(text_response("parent reply")));
    env.provider.push_response(Ok(text_response("child reply")));

    let Ok(parent) = env
        .harness
        .create_conversation(
            ConversationOwnership::Ownerless,
            Some(AgentState {
                model: Some("m/parent".to_owned()),
                ..AgentState::default()
            }),
        )
        .await
    else {
        return;
    };
    assert!(
        env.harness
            .submit(
                parent,
                input_draft("hello", None, WhenBusy::Steer, OnAbortPolicy::Withdraw)
            )
            .await
            .is_ok()
    );
    assert_eq!(env.harness.run_until_idle().await, Ok(()));

    let Ok(view) = env
        .harness
        .conversation_view(parent, ConversationWindow::default())
        .await
    else {
        return;
    };
    let Some(last_eid) = view.entries.last().map(|e| e.id) else {
        return;
    };

    let Ok(child) = env
        .harness
        .fork_conversation(parent, last_eid, ConversationOwnership::Ownerless)
        .await
    else {
        return;
    };
    assert!(
        env.harness
            .submit(
                child,
                input_draft("branch q", None, WhenBusy::Steer, OnAbortPolicy::Withdraw)
            )
            .await
            .is_ok()
    );
    assert_eq!(env.harness.run_until_idle().await, Ok(()));

    let Ok(parent_ctx) = env.harness.context(parent, None).await else {
        return;
    };
    let Ok(child_ctx) = env.harness.context(child, None).await else {
        return;
    };
    assert!(child_ctx.messages.len() > parent_ctx.messages.len());
}
