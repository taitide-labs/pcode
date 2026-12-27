use crate::support::{
    FaultInjectingStorage, SqliteStorage, TestEnv, assert_harness_invariants, input_draft,
    message_text, open_in_memory_sqlite, read_live_state, text_response,
};
use pcode_backend_core::{Clock, SimClock};
use pcode_durable_engine::{
    CommitOptions, ConversationOwnership, Storage, SubmissionStatus, TaskCreateOptions,
    TaskOutcome, TaskOwnership, WakeReason,
};
use pcode_extension::{
    BoxFuture, ExtensionBundle, ExtensionError, ExtensionMetadata, ExtensionTaskHandler,
    ExtensionTaskRuntime, ExtensionTaskStep,
};
use pcode_harness_adapters::{FakeModelProvider, Harness, ModelProvider};
use pcode_harness_public::{CompactionSettings, HarnessSettings, OnAbortPolicy, WhenBusy};
use serde_json::json;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

struct EphemeralTask {
    aborted: Arc<AtomicBool>,
}

impl ExtensionTaskHandler for EphemeralTask {
    fn kind(&self) -> &'static str {
        "ext.ephemeral"
    }

    fn version(&self) -> u32 {
        1
    }

    fn initial_checkpoint(
        &self,
        _input: &pcode_delta::JsonValue,
    ) -> Result<pcode_delta::JsonValue, ExtensionError> {
        Ok(json!({ "phase": "wait" }))
    }

    fn run_phase<'a>(
        &'a self,
        _input: &'a pcode_delta::JsonValue,
        checkpoint: &'a pcode_delta::JsonValue,
        _wake: Option<&'a WakeReason>,
        _runtime: &'a dyn ExtensionTaskRuntime,
    ) -> BoxFuture<'a, Result<ExtensionTaskStep, ExtensionError>> {
        let cp = checkpoint.clone();
        Box::pin(async move {
            Ok(ExtensionTaskStep::Sleeping {
                checkpoint: cp,
                until: Some(u64::MAX / 2),
                signals: Vec::new(),
            })
        })
    }

    fn run_abort<'a>(
        &'a self,
        _input: &'a pcode_delta::JsonValue,
        _checkpoint: &'a pcode_delta::JsonValue,
        _runtime: &'a dyn ExtensionTaskRuntime,
    ) -> BoxFuture<'a, Result<TaskOutcome, ExtensionError>> {
        self.aborted.store(true, Ordering::SeqCst);
        Box::pin(async {
            Ok(TaskOutcome::Aborted {
                reason: Some("abandoned_on_restart".to_owned()),
                result: None,
            })
        })
    }
}

struct EphemeralExt {
    aborted: Arc<AtomicBool>,
}

impl ExtensionBundle for EphemeralExt {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: "ext.ephemeral-bundle".to_owned(),
            version: 1,
            mandatory: false,
        }
    }

    fn tasks(&self) -> Vec<Arc<dyn ExtensionTaskHandler>> {
        vec![Arc::new(EphemeralTask {
            aborted: Arc::clone(&self.aborted),
        })]
    }
}

#[tokio::test]
async fn concurrent_submit_during_model_request_is_never_lost_on_settle() {
    TestEnv::run_scenario(HarnessSettings::default(), |env| async move {
        let cid = env
            .harness
            .create_conversation(ConversationOwnership::Ownerless, None)
            .await
            .expect("create conversation");

        let session_clone = env.harness.session().clone();
        let settings_clone = HarnessSettings::default();
        let injected_sub = Arc::new(std::sync::Mutex::new(None));
        let injected_ref = Arc::clone(&injected_sub);

        env.provider.push_response_with_hook(
            Ok(text_response("answer 1")),
            Arc::new(move || {
                let session = session_clone.clone();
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

        let s1 = env
            .harness
            .submit(
                cid,
                input_draft("initial", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
            )
            .await
            .expect("submit s1");
        env.harness.run_until_idle().await.expect("run until idle");

        let s2_id = injected_sub
            .lock()
            .ok()
            .and_then(|g| *g)
            .expect("concurrent submission recorded");
        assert_eq!(
            env.provider.recorded_requests().len(),
            2,
            "both initial and concurrent follow-up requests must execute"
        );
        assert!(
            matches!(
                env.harness
                    .session()
                    .get_submission(s1.submission_id)
                    .await
                    .expect("get s1"),
                Some(ref r) if r.status == SubmissionStatus::Done
            ),
            "s1 must settle Done"
        );
        assert!(
            matches!(
                env.harness
                    .session()
                    .get_submission(s2_id)
                    .await
                    .expect("get s2"),
                Some(ref r) if r.status == SubmissionStatus::Done
            ),
            "s2 must settle Done"
        );
        (env, cid)
    })
    .await;
}

#[tokio::test]
async fn storage_commit_refusal_poisons_session_and_reopen_recovers_active_run() {
    let mem = Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    let faulty = Arc::new(FaultInjectingStorage::new(Arc::<SqliteStorage>::clone(
        &mem,
    )));
    let clock: Arc<dyn Clock> = Arc::new(SimClock::new(20_000));
    let provider = Arc::new(FakeModelProvider::new());
    let harness = Harness::open(
        Arc::<FaultInjectingStorage>::clone(&faulty),
        Arc::clone(&clock),
        Arc::<FakeModelProvider>::clone(&provider),
        HarnessSettings::default(),
    )
    .expect("open harness");

    let cid = harness
        .create_conversation(ConversationOwnership::Ownerless, None)
        .await
        .expect("create conversation");
    let sub = harness
        .submit(
            cid,
            input_draft(
                "will hit refusal",
                None,
                WhenBusy::FollowUp,
                OnAbortPolicy::Withdraw,
            ),
        )
        .await
        .expect("submit");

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

    let err = harness.run_until_idle().await;
    assert!(err.is_err(), "refused commit must poison the session");
    assert!(
        harness.session().is_failed(),
        "session must enter failed state"
    );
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
    assert!(
        matches!(
            after_poison,
            Err(pcode_harness_domain::HarnessError::Session(
                pcode_durable_engine::SessionError::SessionFailed
            ))
        ),
        "writes after poison must return SessionFailed"
    );

    let recovered_provider = Arc::new(FakeModelProvider::new());
    recovered_provider.push_response(Ok(text_response("recovered answer")));
    let reopened = Harness::open(mem, clock, recovered_provider, HarnessSettings::default())
        .expect("reopen harness on surviving storage");
    reopened.reconcile_on_open().await.expect("reconcile");
    reopened
        .run_until_idle()
        .await
        .expect("complete recovered run");

    assert!(
        matches!(
            reopened
                .session()
                .get_submission(sub.submission_id)
                .await
                .expect("get sub"),
            Some(ref r) if r.status == SubmissionStatus::Done
        ),
        "submission must settle Done after recovery"
    );
    let live = read_live_state(&reopened, cid).await;
    assert!(live.run.is_none(), "live.run must clear after recovery");
    assert!(
        live.run_failure.is_none(),
        "live.run_failure must remain empty after recovery"
    );
    assert_harness_invariants(&reopened, cid).await;
    reopened.close().await.expect("close reopened");
}

#[tokio::test]
async fn sqlite_cross_restart_recovers_conversation_and_abandons_ephemeral_tasks() {
    let db_path = std::env::temp_dir().join(format!(
        "pcode-harness-restart-{}.sqlite",
        std::process::id()
    ));
    let _removed = std::fs::remove_file(&db_path);

    let (cid, ephemeral_tid) = {
        let sqlite = SqliteStorage::open_file(&db_path).expect("open sqlite file");
        let storage: Arc<dyn Storage> = Arc::new(sqlite);
        let clock: Arc<dyn Clock> = Arc::new(SimClock::new(30_000));
        let provider = Arc::new(FakeModelProvider::new());
        provider.push_response(Ok(text_response("persisted reply")));

        let harness =
            Harness::open(storage, clock, provider, HarnessSettings::default()).expect("open");
        let cid = harness
            .create_conversation(ConversationOwnership::Ownerless, None)
            .await
            .expect("create conversation");
        let _ = harness
            .submit(
                cid,
                input_draft(
                    "survive restart",
                    None,
                    WhenBusy::FollowUp,
                    OnAbortPolicy::Withdraw,
                ),
            )
            .await
            .expect("submit");
        harness.run_until_idle().await.expect("run");

        let ephemeral_tid = harness
            .session()
            .commit(CommitOptions::default(), move |tx| {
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
            .expect("create ephemeral task");
        harness.close().await.expect("close harness");
        (cid, ephemeral_tid)
    };

    {
        let sqlite = SqliteStorage::open_file(&db_path).expect("reopen sqlite file");
        let storage: Arc<dyn Storage> = Arc::new(sqlite);
        let clock: Arc<dyn Clock> = Arc::new(SimClock::new(31_000));
        let provider = Arc::new(FakeModelProvider::new());
        let harness =
            Harness::open(storage, clock, provider, HarnessSettings::default()).expect("reopen");
        let ephemeral_aborted = Arc::new(AtomicBool::new(false));
        harness
            .register_extension(Arc::new(EphemeralExt {
                aborted: Arc::clone(&ephemeral_aborted),
            }))
            .expect("register ephemeral task handler");
        harness.reconcile_on_open().await.expect("reconcile");
        harness.run_until_idle().await.expect("run after reopen");
        assert!(
            ephemeral_aborted.load(Ordering::SeqCst),
            "ephemeral task abort handler must run after restart"
        );

        let ctx = harness.context(cid, None).await.expect("derive context");
        assert!(
            ctx.messages
                .iter()
                .any(|m| message_text(m) == "persisted reply"),
            "persisted reply must survive sqlite restart"
        );

        let ephemeral = harness
            .session()
            .get_task_published(ephemeral_tid)
            .await
            .expect("get ephemeral")
            .expect("ephemeral record present");
        assert!(
            ephemeral.abort_requested,
            "ephemeral task must be marked abort_requested on restart"
        );
        assert_eq!(
            ephemeral.status(),
            pcode_durable_engine::TaskStatus::Terminal,
            "ephemeral task must settle Terminal"
        );
        assert_harness_invariants(&harness, cid).await;
        harness.close().await.expect("close reopened harness");
    }

    let _cleanup = std::fs::remove_file(&db_path);
}

#[tokio::test]
async fn fatal_storage_error_poisons_harness_and_reopen_recovers_cleanly() {
    let mem = Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    let faulty = Arc::new(FaultInjectingStorage::new(Arc::<SqliteStorage>::clone(
        &mem,
    )));
    let clock: Arc<dyn Clock> = Arc::new(SimClock::new(40_000));
    let provider: Arc<dyn ModelProvider> = Arc::new(FakeModelProvider::new());
    let harness = Harness::open(
        Arc::<FaultInjectingStorage>::clone(&faulty),
        Arc::clone(&clock),
        provider,
        HarnessSettings::default(),
    )
    .expect("open harness");

    let cid = harness
        .create_conversation(ConversationOwnership::Ownerless, None)
        .await
        .expect("create conversation");

    faulty.fail_next_commits_fatally(1);
    let err = harness
        .submit(
            cid,
            input_draft("boom", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
        )
        .await
        .expect_err("fatal storage error must reject submit");
    assert!(
        matches!(
            err,
            pcode_harness_domain::HarnessError::Session(
                pcode_durable_engine::SessionError::Storage(_)
            )
        ),
        "expected storage error, got {err:?}"
    );
    assert!(
        harness.session().is_failed(),
        "fatal storage error must permanently poison the session"
    );

    let after_poison = harness
        .submit(
            cid,
            input_draft(
                "after-poison",
                None,
                WhenBusy::FollowUp,
                OnAbortPolicy::Withdraw,
            ),
        )
        .await
        .expect_err("poisoned harness must reject subsequent writes");
    assert!(
        matches!(
            after_poison,
            pcode_harness_domain::HarnessError::Session(
                pcode_durable_engine::SessionError::SessionFailed
            )
        ),
        "expected SessionFailed after poison, got {after_poison:?}"
    );

    let provider2 = Arc::new(FakeModelProvider::new());
    provider2.push_response(Ok(text_response("recovered after fatal error")));
    let reopened = Harness::open(mem, clock, provider2, HarnessSettings::default())
        .expect("reopen healthy harness on underlying storage");
    reopened.reconcile_on_open().await.expect("reconcile");
    let _ = reopened
        .submit(
            cid,
            input_draft("retry", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
        )
        .await
        .expect("submit on reopened harness");
    reopened.run_until_idle().await.expect("run after reopen");
    let ctx = reopened.context(cid, None).await.expect("derive context");
    assert!(
        ctx.messages
            .iter()
            .any(|m| message_text(m) == "recovered after fatal error"),
        "reopened harness must complete new turns cleanly"
    );
    assert_harness_invariants(&reopened, cid).await;
    reopened.close().await.expect("close reopened");
}

fn compaction_crash_settings() -> HarnessSettings {
    HarnessSettings {
        compaction: CompactionSettings {
            keep_recent_tokens: 20,
            threshold_tokens: None,
            ..CompactionSettings::default()
        },
        ..HarnessSettings::default()
    }
}

async fn seed_two_turn_conversation(
    harness: &Harness,
    provider: &FakeModelProvider,
) -> Result<pcode_durable_engine::ConversationId, pcode_harness_domain::HarnessError> {
    provider.push_response(Ok(text_response(&"R1 ".repeat(40))));
    provider.push_response(Ok(text_response("R2 short")));
    let cid = harness
        .create_conversation(ConversationOwnership::Ownerless, None)
        .await?;
    let _ = harness
        .submit(
            cid,
            input_draft(
                &"Q1 ".repeat(40),
                None,
                WhenBusy::FollowUp,
                OnAbortPolicy::Withdraw,
            ),
        )
        .await?;
    harness.run_until_idle().await?;
    let _ = harness
        .submit(
            cid,
            input_draft("Q2", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
        )
        .await?;
    harness.run_until_idle().await?;
    Ok(cid)
}

async fn run_compaction_crash_at(
    crash_offset: usize,
) -> Result<(), pcode_harness_domain::HarnessError> {
    let mem = open_in_memory_sqlite();
    let faulty = Arc::new(FaultInjectingStorage::new(Arc::<SqliteStorage>::clone(
        &mem,
    )));
    let clock: Arc<dyn Clock> = Arc::new(SimClock::new(60_000));
    let provider1 = Arc::new(FakeModelProvider::new());
    let h1 = Harness::open(
        Arc::<FaultInjectingStorage>::clone(&faulty),
        Arc::clone(&clock),
        Arc::<FakeModelProvider>::clone(&provider1),
        compaction_crash_settings(),
    )?;
    let cid = seed_two_turn_conversation(&h1, &provider1).await?;

    provider1.push_response(Ok(text_response("deterministic summary")));
    let base_commits = faulty.total_commits();
    let comp_tid = h1
        .compact(cid, pcode_harness_public::CompactionReason::Manual, None)
        .await?;
    faulty.crash_after(base_commits.saturating_add(crash_offset));
    let _crash = h1.run_until_idle().await;

    let provider2 = Arc::new(FakeModelProvider::new());
    provider2.push_response(Ok(text_response("deterministic summary")));
    let h2 = Harness::open(mem, clock, provider2, compaction_crash_settings())?;
    h2.reconcile_on_open().await?;
    let outcome = h2.wait_for_task(comp_tid).await?;
    assert!(
        matches!(outcome, TaskOutcome::Completed { .. }),
        "compaction must converge to Completed after crash at offset {crash_offset}, got {outcome:?}"
    );
    let live = read_live_state(&h2, cid).await;
    assert!(
        live.compactions.is_empty(),
        "live.compactions must be empty after crash recovery at offset {crash_offset}"
    );
    assert_harness_invariants(&h2, cid).await;
    h2.close().await?;
    Ok(())
}

#[tokio::test]
async fn crash_after_every_commit_preserves_invariants_across_compaction_workflow() {
    let baseline_mem = Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    let baseline_fault = Arc::new(FaultInjectingStorage::new(Arc::<SqliteStorage>::clone(
        &baseline_mem,
    )));
    let compaction_commits = {
        let clock: Arc<dyn Clock> = Arc::new(SimClock::new(60_000));
        let provider = Arc::new(FakeModelProvider::new());
        let h = Harness::open(
            Arc::<FaultInjectingStorage>::clone(&baseline_fault),
            clock,
            Arc::<FakeModelProvider>::clone(&provider),
            compaction_crash_settings(),
        )
        .expect("open baseline");
        let cid = seed_two_turn_conversation(&h, &provider)
            .await
            .expect("seed baseline");
        let before = baseline_fault.total_commits();
        provider.push_response(Ok(text_response("deterministic summary")));
        let tid = h
            .compact(cid, pcode_harness_public::CompactionReason::Manual, None)
            .await
            .expect("compact");
        drop(h.wait_for_task(tid).await.expect("finish baseline"));
        h.close().await.expect("close baseline");
        baseline_fault.total_commits().saturating_sub(before)
    };
    assert!(
        compaction_commits >= 3,
        "compaction workflow must span at least 3 commits"
    );
    for offset in 1..=compaction_commits {
        run_compaction_crash_at(offset)
            .await
            .expect("compaction crash point recovered");
    }
}

async fn run_generation_retry_crash_at(
    crash_offset: usize,
) -> Result<(), pcode_harness_domain::HarnessError> {
    let settings = HarnessSettings {
        retry: pcode_harness_public::RetrySettings {
            max_retries: 2,
            base_delay_ms: 1_000,
            max_delay_ms: 5_000,
        },
        ..HarnessSettings::default()
    };
    let mem = open_in_memory_sqlite();
    let faulty = Arc::new(FaultInjectingStorage::new(Arc::<SqliteStorage>::clone(
        &mem,
    )));
    let sim_clock = Arc::new(SimClock::new(70_000));
    let provider1 = Arc::new(FakeModelProvider::new());
    provider1.push_response(Err(pcode_harness_features::ModelProviderError::Retryable {
        detail: "429 rate limited".to_owned(),
    }));
    provider1.push_response(Ok(text_response("recovered retry answer")));

    let h1 = Harness::open(
        Arc::<FaultInjectingStorage>::clone(&faulty),
        Arc::<SimClock>::clone(&sim_clock),
        provider1,
        settings.clone(),
    )?;
    let cid = h1
        .create_conversation(ConversationOwnership::Ownerless, None)
        .await?;
    let base_commits = faulty.total_commits();
    let sub = h1
        .submit(
            cid,
            input_draft(
                "retry me",
                None,
                WhenBusy::FollowUp,
                OnAbortPolicy::Withdraw,
            ),
        )
        .await?;
    faulty.crash_after(base_commits.saturating_add(crash_offset));
    let _first = h1.run_until_idle().await;
    sim_clock.advance_ms(2_000);
    let _second = h1.run_until_idle().await;

    let provider2 = Arc::new(FakeModelProvider::new());
    provider2.push_response(Ok(text_response("recovered retry answer")));
    let h2 = Harness::open(mem, Arc::<SimClock>::clone(&sim_clock), provider2, settings)?;
    h2.reconcile_on_open().await?;
    sim_clock.advance_ms(5_000);
    h2.run_until_idle().await?;

    let rec = h2.session().get_submission(sub.submission_id).await?;
    assert!(
        matches!(rec, Some(ref r) if r.status == SubmissionStatus::Done),
        "retryable generation must converge to Done after crash at offset {crash_offset}, got {rec:?}"
    );
    assert_harness_invariants(&h2, cid).await;
    h2.close().await?;
    Ok(())
}

#[tokio::test]
async fn crash_after_every_commit_preserves_invariants_across_generation_retry_workflow() {
    for offset in 1..=6 {
        run_generation_retry_crash_at(offset)
            .await
            .expect("generation retry crash point recovered");
    }
}
