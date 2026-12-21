//! End-to-end TaskScheduler, Effect Sandwich, Memo, Structured Concurrency, Signals,
//! and Deterministic Crash Simulation (DST) tests (`spec.md §5`).

use pcode_backend_core::SimClock;
use pcode_backend_infra::SqliteStorage;
use pcode_delta::{JsonObject, JsonValue};
use pcode_session::{
    AbortTaskResult, BoxFuture, CommitOptions, ConversationId, ConversationOwnership,
    DocumentAddress, DocumentScope, DocumentScopeKey, DocumentScopeKind, DocumentSpec, JoinPolicy,
    MemoryStorage, NextTaskState, SchedulerOptions, Session, SessionError, SessionOptions,
    SignalDeliveryResult, SignalSpec, SignalState, Storage, TaskCleanupHook, TaskCreateOptions,
    TaskHandler, TaskId, TaskOutcome, TaskOutcomeError, TaskOwnership, TaskRecord, TaskRegistry,
    TaskRuntime, TaskScheduler, Wake, WakeReason, WriteTx,
};
use serde_json::json;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

fn session_opts(clock: Arc<SimClock>) -> SessionOptions {
    SessionOptions {
        clock,
        read_only: false,
        document_retention_ms: 600_000,
        default_persist_within_ms: 1_000,
    }
}

fn task_doc_spec() -> DocumentSpec {
    DocumentSpec {
        kind: "test.scratch".to_owned(),
        version: 1,
        scope_kind: DocumentScopeKind::Task,
        initial: JsonObject::new(),
        checkpoint_when: Arc::new(|_, _, _| true),
    }
}

fn answer_signal_spec(version: u32) -> SignalSpec {
    let migrate = if version > 1 {
        Some(Arc::new(|val: JsonValue, _from: u32| {
            let text = val
                .get("msg")
                .and_then(JsonValue::as_str)
                .unwrap_or("")
                .to_owned();
            Ok(json!({ "text": text }))
        }) as pcode_session::SignalMigrateFn)
    } else {
        None
    };
    SignalSpec::new(
        "app.answer",
        version,
        Arc::new(|val| val.get("text").and_then(JsonValue::as_str).is_some()),
        migrate,
    )
    .unwrap_or_else(|_| unreachable!())
}

struct SandwichHandler {
    effects_run: Arc<AtomicUsize>,
    memo_winners: Arc<Mutex<Vec<String>>>,
}

impl TaskHandler for SandwichHandler {
    fn kind(&self) -> &str {
        "app.sandwich"
    }

    fn version(&self) -> u32 {
        1
    }

    fn initial_checkpoint(&self, _input: &JsonValue) -> Result<JsonValue, SessionError> {
        Ok(json!({"phase": "prepare"}))
    }

    fn run_phase<'a>(
        &'a self,
        task: &'a TaskRecord,
        checkpoint: &'a JsonValue,
        _wake: Option<&'a WakeReason>,
        runtime: &'a TaskRuntime,
    ) -> BoxFuture<'a, Result<(), SessionError>> {
        let effects = Arc::clone(&self.effects_run);
        let winners = Arc::clone(&self.memo_winners);
        let phase = checkpoint
            .get("phase")
            .and_then(JsonValue::as_str)
            .unwrap_or("")
            .to_owned();
        let tid = task.id;
        Box::pin(async move {
            match phase.as_str() {
                "prepare" => {
                    let w1 = runtime.memo_put("idem", json!("key-1")).await?;
                    let w2 = runtime.memo_put("idem", json!("key-2")).await?;
                    if let (Some(a), Some(b), Ok(mut log)) =
                        (w1.as_str(), w2.as_str(), winners.lock())
                    {
                        log.push(a.to_owned());
                        log.push(b.to_owned());
                    }
                    let spec = task_doc_spec();
                    runtime
                        .commit(CommitOptions::default(), move |tx, _cur| {
                            let _did =
                                tx.create_doc(&spec, DocumentScope::Task { task_id: tid }, None)?;
                            Ok(Some(NextTaskState::Running {
                                checkpoint: json!({"phase": "charge"}),
                            }))
                        })
                        .await
                }
                "charge" => {
                    effects.fetch_add(1, Ordering::SeqCst);
                    let memo_val = runtime.memo_get("idem").await?;
                    runtime
                        .commit(CommitOptions::default(), move |_tx, _cur| {
                            Ok(Some(NextTaskState::Terminal {
                                outcome: TaskOutcome::Completed {
                                    result: json!({"memo": memo_val}),
                                },
                            }))
                        })
                        .await
                }
                _ => Ok(()),
            }
        })
    }

    fn run_abort<'a>(
        &'a self,
        _task: &'a TaskRecord,
        _checkpoint: &'a JsonValue,
        runtime: &'a TaskRuntime,
    ) -> BoxFuture<'a, Result<(), SessionError>> {
        Box::pin(async move {
            runtime
                .commit(CommitOptions::default(), |_tx, _cur| {
                    Ok(Some(NextTaskState::Terminal {
                        outcome: TaskOutcome::Aborted {
                            reason: Some("aborted".to_owned()),
                            result: None,
                        },
                    }))
                })
                .await
        })
    }
}

#[tokio::test]
async fn effect_sandwich_memo_first_writer_wins_and_task_doc_retires_on_terminal() {
    let storage = Arc::new(MemoryStorage::new());
    let clock = Arc::new(SimClock::new(10_000));
    let opened = Session::open(storage, session_opts(Arc::clone(&clock)));
    assert!(opened.is_ok());
    if let Ok(session) = opened {
        let session = Arc::new(session);
        let effects = Arc::new(AtomicUsize::new(0));
        let winners = Arc::new(Mutex::new(Vec::new()));
        let registry = TaskRegistry::new();
        registry.register(Arc::new(SandwichHandler {
            effects_run: Arc::clone(&effects),
            memo_winners: Arc::clone(&winners),
        }));
        let scheduler =
            TaskScheduler::new(Arc::clone(&session), registry, SchedulerOptions::default());

        let created = session
            .commit(CommitOptions::default(), async move |tx| {
                tx.write(|w| {
                    let cid = w.create_conversation(ConversationOwnership::Ownerless)?;
                    let tid = w.create_task(
                        "app.sandwich",
                        1,
                        json!({}),
                        json!({"phase": "prepare"}),
                        &TaskCreateOptions {
                            ownership: TaskOwnership::Conversation,
                            conversation_id: cid,
                            background: false,
                            abandon_on_restart: false,
                        },
                    )?;
                    Ok(tid)
                })
            })
            .await;
        assert!(created.is_ok());
        if let Ok(tid) = created {
            let outcome = scheduler.wait_for_task(tid).await;
            assert_eq!(
                outcome,
                Ok(TaskOutcome::Completed {
                    result: json!({"memo": "key-1"}),
                })
            );
            assert_eq!(effects.load(Ordering::SeqCst), 1);
            if let Ok(log) = winners.lock() {
                assert_eq!(*log, vec!["key-1".to_owned(), "key-1".to_owned()]);
            }
            let doc_after = session
                .snapshot_doc(&DocumentAddress {
                    kind: "test.scratch".to_owned(),
                    scope: DocumentScopeKey::Task(tid),
                    key: None,
                })
                .await;
            assert_eq!(doc_after, Ok(None));
        }
    }
}

struct PaymentHandler {
    abort_order: Arc<Mutex<Vec<String>>>,
}

impl TaskHandler for PaymentHandler {
    fn kind(&self) -> &str {
        "app.payment"
    }

    fn version(&self) -> u32 {
        1
    }

    fn initial_checkpoint(&self, _input: &JsonValue) -> Result<JsonValue, SessionError> {
        Ok(json!({"phase": "pay"}))
    }

    fn run_phase<'a>(
        &'a self,
        task: &'a TaskRecord,
        _checkpoint: &'a JsonValue,
        _wake: Option<&'a WakeReason>,
        runtime: &'a TaskRuntime,
    ) -> BoxFuture<'a, Result<(), SessionError>> {
        let mode = task
            .input
            .get("mode")
            .and_then(JsonValue::as_str)
            .unwrap_or("ok")
            .to_owned();
        Box::pin(async move {
            match mode.as_str() {
                "fail" => {
                    runtime
                        .commit(CommitOptions::default(), |_tx, _cur| {
                            Ok(Some(NextTaskState::Terminal {
                                outcome: TaskOutcome::Failed {
                                    error: TaskOutcomeError {
                                        message: "card expired".to_owned(),
                                        detail: None,
                                    },
                                    result: None,
                                },
                            }))
                        })
                        .await
                }
                "sleep" => {
                    runtime
                        .sleep_until(
                            runtime.now_ms().saturating_add(60_000),
                            json!({"phase": "done"}),
                        )
                        .await
                }
                _ => {
                    runtime
                        .commit(CommitOptions::default(), |_tx, _cur| {
                            Ok(Some(NextTaskState::Terminal {
                                outcome: TaskOutcome::Completed {
                                    result: json!("paid"),
                                },
                            }))
                        })
                        .await
                }
            }
        })
    }

    fn run_abort<'a>(
        &'a self,
        task: &'a TaskRecord,
        _checkpoint: &'a JsonValue,
        runtime: &'a TaskRuntime,
    ) -> BoxFuture<'a, Result<(), SessionError>> {
        let order = Arc::clone(&self.abort_order);
        let label = task
            .input
            .get("label")
            .and_then(JsonValue::as_str)
            .unwrap_or("child")
            .to_owned();
        Box::pin(async move {
            if let Ok(mut log) = order.lock() {
                log.push(label);
            }
            runtime
                .commit(CommitOptions::default(), |_tx, _cur| {
                    Ok(Some(NextTaskState::Terminal {
                        outcome: TaskOutcome::Aborted {
                            reason: Some("refunded".to_owned()),
                            result: None,
                        },
                    }))
                })
                .await
        })
    }
}

struct CheckoutHandler {
    abort_order: Arc<Mutex<Vec<String>>>,
}

impl TaskHandler for CheckoutHandler {
    fn kind(&self) -> &str {
        "app.checkout"
    }

    fn version(&self) -> u32 {
        1
    }

    fn initial_checkpoint(&self, _input: &JsonValue) -> Result<JsonValue, SessionError> {
        Ok(json!({"phase": "spawn"}))
    }

    fn run_phase<'a>(
        &'a self,
        task: &'a TaskRecord,
        checkpoint: &'a JsonValue,
        _wake: Option<&'a WakeReason>,
        runtime: &'a TaskRuntime,
    ) -> BoxFuture<'a, Result<(), SessionError>> {
        let phase = checkpoint
            .get("phase")
            .and_then(JsonValue::as_str)
            .unwrap_or("")
            .to_owned();
        let mode_a = task
            .input
            .get("modeA")
            .and_then(JsonValue::as_str)
            .unwrap_or("fail")
            .to_owned();
        let mode_b = task
            .input
            .get("modeB")
            .and_then(JsonValue::as_str)
            .unwrap_or("sleep")
            .to_owned();
        let tid = task.id;
        let cid = task.conversation_id;
        let join_ids: Vec<TaskId> = checkpoint
            .get("children")
            .and_then(JsonValue::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| v.as_u64().and_then(TaskId::new))
                    .collect()
            })
            .unwrap_or_default();
        Box::pin(async move {
            match phase.as_str() {
                "spawn" => {
                    runtime
                        .commit(CommitOptions::default(), move |tx, _cur| {
                            let c1 = tx.create_task(
                                "app.payment",
                                1,
                                json!({"mode": mode_a, "label": "pay-1"}),
                                json!({"phase": "pay"}),
                                &TaskCreateOptions {
                                    ownership: TaskOwnership::Task(tid),
                                    conversation_id: cid,
                                    background: false,
                                    abandon_on_restart: false,
                                },
                            )?;
                            let c2 = tx.create_task(
                                "app.payment",
                                1,
                                json!({"mode": mode_b, "label": "pay-2"}),
                                json!({"phase": "pay"}),
                                &TaskCreateOptions {
                                    ownership: TaskOwnership::Task(tid),
                                    conversation_id: cid,
                                    background: false,
                                    abandon_on_restart: false,
                                },
                            )?;
                            Ok(Some(NextTaskState::Waiting {
                                checkpoint: json!({"phase": "collect", "children": [c1.get(), c2.get()]}),
                                on: vec![c1, c2],
                                policy: JoinPolicy::FailFast,
                            }))
                        })
                        .await
                }
                "collect" => {
                    let outcomes = runtime.outcomes(&join_ids).await?;
                    let statuses: Vec<&str> = outcomes
                        .iter()
                        .map(|o| match o {
                            TaskOutcome::Completed { .. } => "completed",
                            TaskOutcome::Failed { .. } => "failed",
                            TaskOutcome::Aborted { .. } => "aborted",
                            TaskOutcome::Orphaned { .. } => "orphaned",
                            TaskOutcome::Faulted { .. } => "faulted",
                        })
                        .collect();
                    runtime
                        .commit(CommitOptions::default(), move |_tx, _cur| {
                            Ok(Some(NextTaskState::Terminal {
                                outcome: TaskOutcome::Completed {
                                    result: json!({"statuses": statuses}),
                                },
                            }))
                        })
                        .await
                }
                _ => Ok(()),
            }
        })
    }

    fn run_abort<'a>(
        &'a self,
        _task: &'a TaskRecord,
        _checkpoint: &'a JsonValue,
        runtime: &'a TaskRuntime,
    ) -> BoxFuture<'a, Result<(), SessionError>> {
        let order = Arc::clone(&self.abort_order);
        Box::pin(async move {
            if let Ok(mut log) = order.lock() {
                log.push("checkout".to_owned());
            }
            runtime
                .commit(CommitOptions::default(), |_tx, _cur| {
                    Ok(Some(NextTaskState::Terminal {
                        outcome: TaskOutcome::Aborted {
                            reason: Some("checkout_cancelled".to_owned()),
                            result: None,
                        },
                    }))
                })
                .await
        })
    }
}

#[tokio::test]
async fn structured_concurrency_fail_fast_and_bottom_up_abort_order() {
    let storage = Arc::new(MemoryStorage::new());
    let clock = Arc::new(SimClock::new(1_000));
    let opened = Session::open(storage, session_opts(clock));
    assert!(opened.is_ok());
    if let Ok(session) = opened {
        let session = Arc::new(session);
        let abort_order = Arc::new(Mutex::new(Vec::new()));
        let registry = TaskRegistry::new();
        registry.register(Arc::new(PaymentHandler {
            abort_order: Arc::clone(&abort_order),
        }));
        registry.register(Arc::new(CheckoutHandler {
            abort_order: Arc::clone(&abort_order),
        }));
        let scheduler =
            TaskScheduler::new(Arc::clone(&session), registry, SchedulerOptions::default());

        let ids = session
            .commit(CommitOptions::default(), async move |tx| {
                tx.write(|w| {
                    let cid = w.create_conversation(ConversationOwnership::Ownerless)?;
                    let t_ff = w.create_task(
                        "app.checkout",
                        1,
                        json!({"modeA": "fail", "modeB": "sleep"}),
                        json!({"phase": "spawn"}),
                        &TaskCreateOptions {
                            ownership: TaskOwnership::Conversation,
                            conversation_id: cid,
                            background: false,
                            abandon_on_restart: false,
                        },
                    )?;
                    let t_cancel = w.create_task(
                        "app.checkout",
                        1,
                        json!({"modeA": "sleep", "modeB": "sleep"}),
                        json!({"phase": "spawn"}),
                        &TaskCreateOptions {
                            ownership: TaskOwnership::Conversation,
                            conversation_id: cid,
                            background: false,
                            abandon_on_restart: false,
                        },
                    )?;
                    Ok((t_ff, t_cancel))
                })
            })
            .await;
        assert!(ids.is_ok());
        if let Ok((t_ff, t_cancel)) = ids {
            let ff_outcome = scheduler.wait_for_task(t_ff).await;
            assert_eq!(
                ff_outcome,
                Ok(TaskOutcome::Completed {
                    result: json!({"statuses": ["failed", "aborted"]}),
                })
            );

            if let Ok(mut log) = abort_order.lock() {
                log.clear();
            }
            assert_eq!(scheduler.run_until_idle().await, Ok(()));
            assert_eq!(
                scheduler.abort_task(t_cancel).await,
                Ok(AbortTaskResult::Marked)
            );
            let cancel_outcome = scheduler.wait_for_task(t_cancel).await;
            assert!(matches!(cancel_outcome, Ok(TaskOutcome::Aborted { .. })));
            if let Ok(log) = abort_order.lock() {
                assert_eq!(log.last().map(String::as_str), Some("checkout"));
                assert_eq!(log.len(), 3);
            }
        }
    }
}

struct AskPersonHandler {
    sig_version: u32,
}

impl TaskHandler for AskPersonHandler {
    fn kind(&self) -> &str {
        "app.ask-person"
    }

    fn version(&self) -> u32 {
        1
    }

    fn initial_checkpoint(&self, _input: &JsonValue) -> Result<JsonValue, SessionError> {
        Ok(json!({"phase": "ask"}))
    }

    fn run_phase<'a>(
        &'a self,
        task: &'a TaskRecord,
        checkpoint: &'a JsonValue,
        wake: Option<&'a WakeReason>,
        runtime: &'a TaskRuntime,
    ) -> BoxFuture<'a, Result<(), SessionError>> {
        let phase = checkpoint
            .get("phase")
            .and_then(JsonValue::as_str)
            .unwrap_or("")
            .to_owned();
        let key = task
            .input
            .get("key")
            .and_then(JsonValue::as_str)
            .unwrap_or("answer")
            .to_owned();
        let deadline_delta = task.input.get("deadlineMs").and_then(JsonValue::as_u64);
        let sig_ver = self.sig_version;
        let wake_clone = wake.cloned();
        Box::pin(async move {
            let spec = answer_signal_spec(sig_ver);
            match phase.as_str() {
                "ask" => {
                    let sig_key = spec.key(key)?;
                    let until = deadline_delta.map(|d| runtime.now_ms().saturating_add(d));
                    runtime
                        .commit(CommitOptions::default(), move |_tx, _cur| {
                            Ok(Some(NextTaskState::Sleeping {
                                checkpoint: json!({"phase": "answered"}),
                                until,
                                signals: vec![sig_key],
                            }))
                        })
                        .await
                }
                "answered" => {
                    let state = runtime.read_signal(&spec, &key).await?;
                    let res = match state {
                        Some(SignalState::Value { value }) => {
                            json!({"state": "value", "value": value, "wake": wake_clone})
                        }
                        Some(SignalState::Expired) => {
                            json!({"state": "expired", "wake": wake_clone})
                        }
                        None => json!({"state": "none"}),
                    };
                    runtime
                        .commit(CommitOptions::default(), move |_tx, _cur| {
                            Ok(Some(NextTaskState::Terminal {
                                outcome: TaskOutcome::Completed { result: res },
                            }))
                        })
                        .await
                }
                _ => Ok(()),
            }
        })
    }

    fn run_abort<'a>(
        &'a self,
        _task: &'a TaskRecord,
        _checkpoint: &'a JsonValue,
        runtime: &'a TaskRuntime,
    ) -> BoxFuture<'a, Result<(), SessionError>> {
        Box::pin(async move {
            runtime
                .commit(CommitOptions::default(), |_tx, _cur| {
                    Ok(Some(NextTaskState::Terminal {
                        outcome: TaskOutcome::Aborted {
                            reason: None,
                            result: None,
                        },
                    }))
                })
                .await
        })
    }
}

async fn spawn_ask_tasks(session: &Session) -> Result<(TaskId, TaskId, TaskId), SessionError> {
    session
        .commit(CommitOptions::default(), async move |tx| {
            tx.write(|w| {
                let cid = w.create_conversation(ConversationOwnership::Ownerless)?;
                let opts = TaskCreateOptions {
                    ownership: TaskOwnership::Conversation,
                    conversation_id: cid,
                    background: false,
                    abandon_on_restart: false,
                };
                let t1 = w.create_task(
                    "app.ask-person",
                    1,
                    json!({"key": "q1", "deadlineMs": 4_000}),
                    json!({"phase": "ask"}),
                    &opts,
                )?;
                let t2 = w.create_task(
                    "app.ask-person",
                    1,
                    json!({"key": "q2", "deadlineMs": 4_000}),
                    json!({"phase": "ask"}),
                    &opts,
                )?;
                let t3 = w.create_task(
                    "app.ask-person",
                    1,
                    json!({"key": "q3", "deadlineMs": 2_000}),
                    json!({"phase": "ask"}),
                    &opts,
                )?;
                Ok((t1, t2, t3))
            })
        })
        .await
}

#[tokio::test]
async fn signals_early_delivery_expiry_migration_and_wake_liveness() {
    let storage = Arc::new(MemoryStorage::new());
    let clock = Arc::new(SimClock::new(1_000));
    let Ok(opened) = Session::open(storage, session_opts(Arc::clone(&clock))) else {
        panic!("open failed");
    };
    let session = Arc::new(opened);
    let registry = TaskRegistry::new();
    registry.register(Arc::new(AskPersonHandler { sig_version: 2 }));
    let scheduler = TaskScheduler::new(Arc::clone(&session), registry, SchedulerOptions::default());

    let Ok(spec_v1) = SignalSpec::new(
        "app.answer",
        1,
        Arc::new(|v| v.get("msg").and_then(JsonValue::as_str).is_some()),
        None,
    ) else {
        return;
    };
    let spec_v2 = answer_signal_spec(2);

    let setup = spawn_ask_tasks(&session).await;
    assert!(setup.is_ok());
    let Ok((t_normal, t_early, t_expire)) = setup else {
        return;
    };

    assert_eq!(
        scheduler
            .deliver_signal(t_early, &spec_v1, "q2", json!({"msg": "early-migrated"}))
            .await,
        Ok(SignalDeliveryResult::Delivered)
    );
    assert_eq!(scheduler.run_until_idle().await, Ok(()));
    assert!(matches!(
        scheduler.wait_for_task(t_early).await,
        Ok(TaskOutcome::Completed { ref result })
            if result.get("value") == Some(&json!({"text": "early-migrated"}))
    ));
    assert_eq!(
        scheduler.wake().await,
        Ok(Wake {
            active: false,
            at: Some(3_000),
        })
    );

    assert_eq!(
        scheduler
            .deliver_signal(t_normal, &spec_v2, "q1", json!({"bad": 1}))
            .await,
        Ok(SignalDeliveryResult::Invalid)
    );
    assert_eq!(
        scheduler
            .deliver_signal(t_normal, &spec_v2, "q1", json!({"text": "approved"}))
            .await,
        Ok(SignalDeliveryResult::Delivered)
    );
    assert_eq!(
        scheduler
            .deliver_signal(t_normal, &spec_v2, "q1", json!({"text": "retry"}))
            .await,
        Ok(SignalDeliveryResult::Duplicate)
    );
    assert_eq!(scheduler.wake().await.map(|w| w.active), Ok(true));
    assert!(matches!(
        scheduler.wait_for_task(t_normal).await,
        Ok(TaskOutcome::Completed { ref result })
            if result.get("value") == Some(&json!({"text": "approved"}))
    ));

    clock.advance_ms(2_000);
    assert!(matches!(
        scheduler.wait_for_task(t_expire).await,
        Ok(TaskOutcome::Completed { ref result })
            if result.get("state") == Some(&json!("expired"))
    ));
    assert_eq!(
        scheduler
            .deliver_signal(t_expire, &spec_v2, "q3", json!({"text": "too-late"}))
            .await,
        Ok(SignalDeliveryResult::Closed)
    );
}

struct RecordingCleanup {
    cleaned: Arc<Mutex<Vec<(TaskId, String)>>>,
}

impl TaskCleanupHook for RecordingCleanup {
    fn on_scheduler_terminal(
        &self,
        _tx: &mut WriteTx<'_>,
        task: &TaskRecord,
        outcome: &TaskOutcome,
    ) -> Result<(), SessionError> {
        let tag = match outcome {
            TaskOutcome::Faulted { .. } => "faulted",
            TaskOutcome::Orphaned { .. } => "orphaned",
            TaskOutcome::Completed { .. }
            | TaskOutcome::Failed { .. }
            | TaskOutcome::Aborted { .. } => "other",
        };
        if let Ok(mut log) = self.cleaned.lock() {
            log.push((task.id, tag.to_owned()));
        }
        Ok(())
    }
}

struct CrashLoopHandler {
    crash_counter: Arc<AtomicUsize>,
}

impl TaskHandler for CrashLoopHandler {
    fn kind(&self) -> &str {
        "app.crashy"
    }

    fn version(&self) -> u32 {
        1
    }

    fn initial_checkpoint(&self, _input: &JsonValue) -> Result<JsonValue, SessionError> {
        Ok(json!({"phase": "stuck"}))
    }

    fn run_phase<'a>(
        &'a self,
        _task: &'a TaskRecord,
        _checkpoint: &'a JsonValue,
        _wake: Option<&'a WakeReason>,
        _runtime: &'a TaskRuntime,
    ) -> BoxFuture<'a, Result<(), SessionError>> {
        let counter = Arc::clone(&self.crash_counter);
        Box::pin(async move {
            counter.fetch_add(1, Ordering::SeqCst);
            Ok(())
        })
    }

    fn run_abort<'a>(
        &'a self,
        _task: &'a TaskRecord,
        _checkpoint: &'a JsonValue,
        runtime: &'a TaskRuntime,
    ) -> BoxFuture<'a, Result<(), SessionError>> {
        Box::pin(async move {
            runtime
                .commit(CommitOptions::default(), |_tx, _cur| {
                    Ok(Some(NextTaskState::Terminal {
                        outcome: TaskOutcome::Aborted {
                            reason: None,
                            result: None,
                        },
                    }))
                })
                .await
        })
    }
}

async fn simulate_one_crash_round(
    storage: &Arc<dyn Storage>,
    clock: &Arc<SimClock>,
    t_crash: TaskId,
    hook: &Arc<dyn TaskCleanupHook>,
) {
    if let Ok(sess) = Session::open(Arc::clone(storage), session_opts(Arc::clone(clock))) {
        let sess = Arc::new(sess);
        let marked = sess
            .commit(CommitOptions::default(), async move |tx| {
                let rec = tx.task(t_crash).await?;
                tx.write(move |w| {
                    if let Some(mut r) = rec {
                        let mut env = pcode_session::TaskEnvelopeData::from_record(&r)?;
                        if matches!(env.state, pcode_session::TaskEnvelopeState::Pending { .. }) {
                            env.state = pcode_session::TaskEnvelopeState::Running {
                                checkpoint: json!({"phase": "stuck"}),
                                wake: None,
                            };
                            env.write_into(&mut r)?;
                            w.upsert_task(r)?;
                        }
                    }
                    Ok(())
                })
            })
            .await;
        assert_eq!(marked, Ok(()));
        assert_eq!(sess.close().await, Ok(()));
    }

    if let Ok(sess_rec) = Session::open(Arc::clone(storage), session_opts(Arc::clone(clock))) {
        let sess_rec = Arc::new(sess_rec);
        let reg = TaskRegistry::new();
        reg.register(Arc::new(CrashLoopHandler {
            crash_counter: Arc::new(AtomicUsize::new(0)),
        }));
        let sched = TaskScheduler::new(
            Arc::clone(&sess_rec),
            reg,
            SchedulerOptions {
                restart_limit: Some(3),
                on_wake: None,
                cleanup_hook: Some(Arc::clone(hook)),
            },
        );
        assert_eq!(sched.reconcile_on_open().await, Ok(()));
        assert_eq!(sched.close().await, Ok(()));
        assert_eq!(sess_rec.close().await, Ok(()));
    }
}

#[tokio::test]
async fn dst_crash_restarts_hit_limit_and_blocked_abort_orphans_with_cleanup() {
    let Ok(db) = SqliteStorage::open_in_memory() else {
        return;
    };
    let storage: Arc<dyn Storage> = Arc::new(db);
    let clock = Arc::new(SimClock::new(50_000));
    let cleaned = Arc::new(Mutex::new(Vec::new()));
    let hook: Arc<dyn TaskCleanupHook> = Arc::new(RecordingCleanup {
        cleaned: Arc::clone(&cleaned),
    });

    let Ok(s1) = Session::open(Arc::clone(&storage), session_opts(Arc::clone(&clock))) else {
        return;
    };
    let s1 = Arc::new(s1);
    let created = s1
        .commit(CommitOptions::default(), async move |tx| {
            tx.write(|w| {
                let cid = w.create_conversation(ConversationOwnership::Ownerless)?;
                let opts = TaskCreateOptions {
                    ownership: TaskOwnership::Conversation,
                    conversation_id: cid,
                    background: false,
                    abandon_on_restart: false,
                };
                let t_crash =
                    w.create_task("app.crashy", 1, json!({}), json!({"phase": "stuck"}), &opts)?;
                let t_missing = w.create_task(
                    "app.uninstalled",
                    1,
                    json!({}),
                    json!({"phase": "init"}),
                    &opts,
                )?;
                Ok((t_crash, t_missing))
            })
        })
        .await;
    assert!(created.is_ok());
    let Ok((t_crash, t_missing)) = created else {
        return;
    };

    let sched0 = TaskScheduler::new(
        Arc::clone(&s1),
        TaskRegistry::new(),
        SchedulerOptions {
            restart_limit: Some(3),
            on_wake: None,
            cleanup_hook: Some(Arc::clone(&hook)),
        },
    );
    assert_eq!(sched0.wake().await.map(|w| w.active), Ok(false));
    assert_eq!(
        sched0.abort_task(t_missing).await,
        Ok(AbortTaskResult::Orphaned)
    );
    assert_eq!(sched0.close().await, Ok(()));
    assert_eq!(s1.close().await, Ok(()));

    for _round in 0..3 {
        simulate_one_crash_round(&storage, &clock, t_crash, &hook).await;
    }

    if let Ok(sess) = Session::open(Arc::clone(&storage), session_opts(clock)) {
        let sess = Arc::new(sess);
        let reg = TaskRegistry::new();
        reg.register(Arc::new(CrashLoopHandler {
            crash_counter: Arc::new(AtomicUsize::new(0)),
        }));
        let sched = TaskScheduler::new(
            Arc::clone(&sess),
            reg,
            SchedulerOptions {
                restart_limit: Some(3),
                on_wake: None,
                cleanup_hook: Some(hook),
            },
        );
        let out = sched.wait_for_task(t_crash).await;
        assert!(matches!(
            out,
            Ok(TaskOutcome::Faulted { ref error })
                if error.detail == Some(json!({"reason": "restart_limit"}))
        ));
        if let Ok(log) = cleaned.lock() {
            assert!(log.contains(&(t_missing, "orphaned".to_owned())));
            assert!(log.contains(&(t_crash, "faulted".to_owned())));
        }
    }
}

const _: Option<ConversationId> = None;
