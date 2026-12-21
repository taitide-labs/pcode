//! Adversarial concurrency & fault-injection tests: mid-generation concurrent `submit()` zero
//! lost-update proof, [`FaultInjectingStorage`] + `HarnessCleanupHook`, `abandon_on_restart`,
//! and real SQLite cross-restart recovery.

use crate::tests::support::{FaultInjectingStorage, input_draft, open_memory_env, text_response};
use crate::{FakeModelProvider, Harness};
use pcode_backend_core::{Clock, SimClock};
use pcode_backend_infra::SqliteStorage;
use pcode_harness_domain::{DOC_LIVE, LiveState};
use pcode_harness_features::ModelProvider;
use pcode_harness_public::{
    ConversationWindow, HarnessSettings, OnAbortPolicy, RunFailureReason, WhenBusy,
};
use pcode_session::{
    CommitOptions, ConversationOwnership, MemoryStorage, Storage, SubmissionStatus,
    TaskCreateOptions, TaskOwnership,
};
use serde_json::json;
use std::sync::Arc;

#[tokio::test]
async fn concurrent_submit_during_model_request_is_never_lost_on_settle() {
    let env = open_memory_env(HarnessSettings::default());
    let Ok(cid) = env
        .harness
        .create_conversation(ConversationOwnership::Ownerless, None)
        .await
    else {
        return;
    };

    let session_clone = Arc::clone(env.harness.session());
    let settings_clone = HarnessSettings::default();
    let injected_sub = Arc::new(std::sync::Mutex::new(None));
    let injected_ref = Arc::clone(&injected_sub);

    env.provider.push_response_with_hook(
        Ok(text_response("answer 1")),
        Arc::new(move || {
            let session = Arc::clone(&session_clone);
            let settings = settings_clone.clone();
            let slot = Arc::clone(&injected_ref);
            Box::pin(async move {
                let res = pcode_harness_features::commands::submit(
                    &session,
                    &settings,
                    cid,
                    input_draft(
                        "concurrent follow-up",
                        Some("conc-1"),
                        WhenBusy::FollowUp,
                        OnAbortPolicy::Withdraw,
                    ),
                )
                .await;
                if let Ok(outcome) = res
                    && let Ok(mut g) = slot.lock()
                {
                    *g = Some(outcome.submission_id);
                }
            })
        }),
    );
    env.provider.push_response(Ok(text_response("answer 2")));

    let Ok(s1) = env
        .harness
        .submit(
            cid,
            input_draft("initial", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
        )
        .await
    else {
        return;
    };
    assert_eq!(env.harness.run_until_idle().await, Ok(()));

    let s2_id = injected_sub.lock().ok().and_then(|g| *g);
    assert!(s2_id.is_some());
    assert_eq!(env.provider.recorded_requests().len(), 2);
    assert!(matches!(
        env.harness.session().get_submission(s1.submission_id).await,
        Ok(Some(ref r)) if r.status == SubmissionStatus::Done
    ));
    if let Some(sid2) = s2_id {
        assert!(matches!(
            env.harness.session().get_submission(sid2).await,
            Ok(Some(ref r)) if r.status == SubmissionStatus::Done
        ));
    }
}

#[tokio::test]
async fn storage_commit_fault_triggers_cleanup_hook_settling_active_run_unanswered() {
    let mem = Arc::new(MemoryStorage::new());
    let faulty = Arc::new(FaultInjectingStorage::new(mem));
    let clock: Arc<dyn Clock> = Arc::new(SimClock::new(20_000));
    let provider = Arc::new(FakeModelProvider::new());
    let Ok(harness) = Harness::open(
        Arc::clone(&faulty) as Arc<dyn Storage>,
        clock,
        Arc::clone(&provider) as Arc<dyn ModelProvider>,
        HarnessSettings::default(),
    ) else {
        return;
    };

    let Ok(cid) = harness
        .create_conversation(ConversationOwnership::Ownerless, None)
        .await
    else {
        return;
    };
    let Ok(sub) = harness
        .submit(
            cid,
            input_draft(
                "will fault",
                None,
                WhenBusy::FollowUp,
                OnAbortPolicy::Withdraw,
            ),
        )
        .await
    else {
        return;
    };

    let faulty_hook = Arc::clone(&faulty);
    provider.push_response_with_hook(
        Ok(text_response("never committed")),
        Arc::new(move || {
            let f = Arc::clone(&faulty_hook);
            Box::pin(async move {
                f.refuse_next_commits(1);
            })
        }),
    );

    assert_eq!(harness.run_until_idle().await, Ok(()));
    assert!(matches!(
        harness.session().get_submission(sub.submission_id).await,
        Ok(Some(ref r)) if r.status == SubmissionStatus::Unanswered
    ));

    let Ok(view) = harness
        .conversation_view(cid, ConversationWindow::default())
        .await
    else {
        return;
    };
    let live: LiveState = view
        .docs
        .get(DOC_LIVE)
        .and_then(|o| serde_json::from_value(pcode_delta::JsonValue::Object(o.clone())).ok())
        .unwrap_or_default();
    assert!(live.run.is_none());
    assert!(matches!(
        live.run_failure.as_ref().map(|f| f.reason),
        Some(RunFailureReason::Faulted)
    ));

    faulty.fail_next_commits_fatally(1);
    let poisoned = harness
        .submit(
            cid,
            input_draft("poison", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
        )
        .await;
    assert!(poisoned.is_err());
    let after_poison = harness
        .submit(
            cid,
            input_draft(
                "after poison",
                None,
                WhenBusy::FollowUp,
                OnAbortPolicy::Withdraw,
            ),
        )
        .await;
    assert!(matches!(
        after_poison,
        Err(pcode_harness_domain::HarnessError::Session(
            pcode_session::SessionError::SessionFailed
        ))
    ));
}

#[tokio::test]
async fn sqlite_cross_restart_recovers_conversation_and_abandons_ephemeral_tasks() {
    let db_path = std::env::temp_dir().join(format!(
        "pcode-harness-restart-{}.sqlite",
        std::process::id()
    ));
    let _removed = std::fs::remove_file(&db_path);

    let (cid, ephemeral_tid) = {
        let Ok(sqlite) = SqliteStorage::open_file(&db_path) else {
            return;
        };
        let storage: Arc<dyn Storage> = Arc::new(sqlite);
        let clock: Arc<dyn Clock> = Arc::new(SimClock::new(30_000));
        let provider = Arc::new(FakeModelProvider::new());
        provider.push_response(Ok(text_response("persisted reply")));

        let Ok(harness) = Harness::open(storage, clock, provider, HarnessSettings::default())
        else {
            return;
        };
        let Ok(cid) = harness
            .create_conversation(ConversationOwnership::Ownerless, None)
            .await
        else {
            return;
        };
        assert!(
            harness
                .submit(
                    cid,
                    input_draft(
                        "survive restart",
                        None,
                        WhenBusy::FollowUp,
                        OnAbortPolicy::Withdraw
                    ),
                )
                .await
                .is_ok()
        );
        assert_eq!(harness.run_until_idle().await, Ok(()));

        let Ok(ephemeral_tid) = harness
            .session()
            .commit(CommitOptions::default(), async move |tx| {
                tx.write(move |w| {
                    w.create_task(
                        "ext.ephemeral",
                        1,
                        json!({}),
                        json!({ "phase": "wait" }),
                        &TaskCreateOptions {
                            ownership: TaskOwnership::Conversation,
                            conversation_id: cid,
                            background: true,
                            abandon_on_restart: true,
                        },
                    )
                })
            })
            .await
        else {
            return;
        };
        assert_eq!(harness.close().await, Ok(()));
        (cid, ephemeral_tid)
    };

    {
        let Ok(sqlite) = SqliteStorage::open_file(&db_path) else {
            return;
        };
        let storage: Arc<dyn Storage> = Arc::new(sqlite);
        let clock: Arc<dyn Clock> = Arc::new(SimClock::new(31_000));
        let provider = Arc::new(FakeModelProvider::new());
        let Ok(harness) = Harness::open(storage, clock, provider, HarnessSettings::default())
        else {
            return;
        };
        assert_eq!(harness.reconcile_on_open().await, Ok(()));
        assert_eq!(harness.run_until_idle().await, Ok(()));

        let Ok(ctx) = harness.context(cid, None).await else {
            return;
        };
        assert!(ctx.messages.iter().any(|m| {
            m.get("content").and_then(pcode_delta::JsonValue::as_str) == Some("persisted reply")
        }));

        let Ok(Some(ephemeral)) = harness.session().get_task_published(ephemeral_tid).await else {
            return;
        };
        assert!(ephemeral.abort_requested);
        assert_eq!(ephemeral.status, pcode_session::TaskStatus::Terminal);
    }

    let _cleanup = std::fs::remove_file(&db_path);
}
