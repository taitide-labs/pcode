use super::{ScriptedBehavior, ScriptedProvider, StrictReporter, bind_matrix_case, router_with};
use crate::support::{SqliteStorage, input_draft, single_tool_turn, text_response};
use pcode_backend_core::SimClock;
use pcode_contracts_core::BoxFuture;
use pcode_delta::JsonObject;
use pcode_durable_core::{
    DocumentAddress, DocumentScopeKey, Storage, SubmissionStatus, TaskStatus,
};
use pcode_extension::{
    BeforeToolDecision, ExtensionBundle, ExtensionError, ExtensionHooks, ExtensionMetadata,
    HookContext, ReplayPolicy, ReportKind, RunCut, RunEnd, RunEndContext,
    SignalKey as ExtSignalKey, ToolDescriptor, ToolExecutionContext, ToolExecutionOutput,
    ToolHandler, ToolHookCall,
};
use pcode_harness_adapters::{Harness, HarnessHostOptions};
use pcode_harness_domain::DOC_LIVE;
use pcode_harness_public::{HarnessSettings, OnAbortPolicy, WhenBusy};
use pcode_model::ModelProviderError;
use serde_json::json;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Notify;

struct AsyncRunEndExt {
    events: Arc<Mutex<Vec<String>>>,
    error_once: Arc<AtomicBool>,
    drain_started: Arc<Notify>,
    drain_release: Arc<Notify>,
    drain_finished: Arc<AtomicBool>,
    block_next: Arc<AtomicBool>,
}

struct AsyncRunEndHooks {
    events: Arc<Mutex<Vec<String>>>,
    error_once: Arc<AtomicBool>,
    drain_started: Arc<Notify>,
    drain_release: Arc<Notify>,
    drain_finished: Arc<AtomicBool>,
    block_next: Arc<AtomicBool>,
}

impl ExtensionHooks for AsyncRunEndHooks {
    fn on_run_end<'a>(
        &'a self,
        end: &'a RunEnd,
        ctx: &'a dyn RunEndContext,
    ) -> BoxFuture<'a, Result<(), ExtensionError>> {
        let events = Arc::clone(&self.events);
        let error_once = Arc::clone(&self.error_once);
        let drain_started = Arc::clone(&self.drain_started);
        let drain_release = Arc::clone(&self.drain_release);
        let drain_finished = Arc::clone(&self.drain_finished);
        let block_next = Arc::clone(&self.block_next);
        let end_cloned = end.clone();
        Box::pin(async move {
            let live_doc = ctx
                .snapshot_doc(
                    &DocumentAddress::try_new(
                        DOC_LIVE,
                        DocumentScopeKey::Conversation(ctx.conversation_id()),
                        None,
                    )
                    .expect("valid sys.live address"),
                )
                .await?;
            assert!(
                live_doc.is_some(),
                "async on_run_end must be able to await ctx.snapshot_doc"
            );

            let label = match &end_cloned {
                RunEnd::Answered { summary, cut, .. } => {
                    let entry = ctx.get_entry(summary.answer).await?;
                    assert!(
                        entry.is_some(),
                        "async on_run_end must be able to await ctx.get_entry"
                    );
                    let cut_tag = match cut {
                        Some(RunCut::Aborted) => "aborted",
                        Some(RunCut::Faulted) => "faulted",
                        Some(RunCut::Orphaned) => "orphaned",
                        Some(RunCut::RestartLimit) => "restart_limit",
                        None => "none",
                        _ => "other",
                    };
                    format!("Answered:{cut_tag}")
                }
                RunEnd::Unanswered { reason, .. } => format!("Unanswered:{reason}"),
                _ => "Other".to_owned(),
            };
            if let Ok(mut g) = events.lock() {
                g.push(label);
            }

            if block_next.swap(false, Ordering::SeqCst) {
                drain_started.notify_waiters();
                drain_release.notified().await;
                drain_finished.store(true, Ordering::SeqCst);
            }

            if error_once.swap(false, Ordering::SeqCst) {
                return Err(ExtensionError::execution("on_run_end injected failure"));
            }
            Ok(())
        })
    }
}

impl ExtensionBundle for AsyncRunEndExt {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: "ext.async-run-end".to_owned(),
            version: 1,
            mandatory: false,
        }
    }

    fn hooks(&self) -> Option<Arc<dyn ExtensionHooks>> {
        Some(Arc::new(AsyncRunEndHooks {
            events: Arc::clone(&self.events),
            error_once: Arc::clone(&self.error_once),
            drain_started: Arc::clone(&self.drain_started),
            drain_release: Arc::clone(&self.drain_release),
            drain_finished: Arc::clone(&self.drain_finished),
            block_next: Arc::clone(&self.block_next),
        }))
    }
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "verifies async on_run_end across Answered, Unanswered, Faulted, Reporter error routing, and close drain"
)]
async fn async_on_run_end_fires_for_all_terminals_routes_errors_and_drains_on_close() {
    bind_matrix_case("HARNESS-L4-ON-RUN-END-ALL-TERMINALS");
    let storage: Arc<dyn Storage> =
        Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    let clock = Arc::new(SimClock::new(6_000));
    let provider = ScriptedProvider::new(128_000);
    let reporter = StrictReporter::allowing(|r| {
        matches!(r.kind, ReportKind::ExtensionError | ReportKind::TaskFaulted)
    });
    let harness = Harness::open_with_options(
        storage,
        clock,
        router_with(Arc::clone(&provider)),
        HarnessSettings::default(),
        HarnessHostOptions {
            on_wake: None,
            on_report: Some(reporter.callback()),
        },
    )
    .expect("open harness");

    let events = Arc::new(Mutex::new(Vec::new()));
    let error_once = Arc::new(AtomicBool::new(false));
    let drain_started = Arc::new(Notify::new());
    let drain_release = Arc::new(Notify::new());
    let drain_finished = Arc::new(AtomicBool::new(false));
    let block_next = Arc::new(AtomicBool::new(false));
    harness
        .register_extension(Arc::new(AsyncRunEndExt {
            events: Arc::clone(&events),
            error_once: Arc::clone(&error_once),
            drain_started: Arc::clone(&drain_started),
            drain_release: Arc::clone(&drain_release),
            drain_finished: Arc::clone(&drain_finished),
            block_next: Arc::clone(&block_next),
        }))
        .expect("register async run end ext");

    let cid = harness.root().await.expect("root");

    provider.push_response(Ok(text_response("ok answer")));
    let s1 = harness
        .submit(
            cid,
            input_draft("hi", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
        )
        .await
        .expect("submit s1");
    let _d1 = harness
        .wait_submission(s1.submission_id)
        .await
        .expect("wait s1");
    harness.wait_for_idle(cid).await.expect("idle s1");

    error_once.store(true, Ordering::SeqCst);
    provider.push_response(Err(ModelProviderError::Fatal {
        detail: "fatal error".to_owned(),
    }));
    let s2 = harness
        .submit(
            cid,
            input_draft("fail", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
        )
        .await
        .expect("submit s2");
    let _d2 = harness
        .wait_submission(s2.submission_id)
        .await
        .expect("wait s2");
    harness.wait_for_idle(cid).await.expect("idle s2");

    let entered = Arc::new(Notify::new());
    let gate = Arc::new(Notify::new());
    provider.push(ScriptedBehavior::PanicAfterGate {
        entered: Arc::clone(&entered),
        gate: Arc::clone(&gate),
        message: "injected scheduler fault panic",
    });
    harness.resume().expect("resume scheduler");
    let s3 = harness
        .submit(
            cid,
            input_draft(
                "panic run",
                None,
                WhenBusy::FollowUp,
                OnAbortPolicy::Withdraw,
            ),
        )
        .await
        .expect("submit s3");
    tokio::time::timeout(Duration::from_secs(5), entered.notified())
        .await
        .expect("provider entered timeout");
    gate.notify_waiters();
    let d3 = tokio::time::timeout(
        Duration::from_secs(5),
        harness.wait_submission(s3.submission_id),
    )
    .await
    .expect("faulted submission must resolve promptly")
    .expect("wait s3");
    assert_eq!(d3.status, SubmissionStatus::Unanswered);
    harness.wait_for_idle(cid).await.expect("idle s3");

    let captured = events.lock().expect("lock events").clone();
    assert!(
        captured.iter().any(|e| e == "Answered:none"),
        "expected Answered:none in {captured:?}"
    );
    assert!(
        captured.iter().any(|e| e == "Unanswered:model_error"),
        "expected Unanswered:model_error in {captured:?}"
    );
    assert!(
        captured.iter().any(|e| e == "Unanswered:faulted"),
        "expected Unanswered:faulted in {captured:?}"
    );
    assert!(
        reporter
            .snapshot()
            .iter()
            .any(|r| r.kind == ReportKind::ExtensionError
                && r.message.contains("on_run_end injected failure")),
        "on_run_end error must be routed to Reporter::ExtensionError"
    );

    block_next.store(true, Ordering::SeqCst);
    provider.push_response(Ok(text_response("close drain answer")));
    let s4 = harness
        .submit(
            cid,
            input_draft(
                "drain on close",
                None,
                WhenBusy::FollowUp,
                OnAbortPolicy::Withdraw,
            ),
        )
        .await
        .expect("submit s4");
    let _d4 = harness
        .wait_submission(s4.submission_id)
        .await
        .expect("wait s4");
    tokio::time::timeout(Duration::from_secs(5), drain_started.notified())
        .await
        .expect("drain started");
    let releaser = Arc::clone(&drain_release);
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(50)).await;
        releaser.notify_waiters();
    });
    harness
        .close()
        .await
        .expect("close drains async on_run_end");
    assert!(
        drain_finished.load(Ordering::SeqCst),
        "close() must cleanly drain in-flight async on_run_end"
    );
}

struct ParkedGateHooks {
    unlocked: Arc<AtomicBool>,
    gate_calls: Arc<AtomicUsize>,
}

impl ExtensionHooks for ParkedGateHooks {
    fn before_tool<'a>(
        &'a self,
        call: &'a ToolHookCall,
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<BeforeToolDecision, ExtensionError>> {
        if call.name != "guarded_echo" {
            return Box::pin(async { Ok(BeforeToolDecision::Allow { arguments: None }) });
        }
        let attempt = self.gate_calls.fetch_add(1, Ordering::SeqCst);
        let ready = self.unlocked.load(Ordering::SeqCst);
        Box::pin(async move {
            if !ready && attempt == 0 {
                let sig = ExtSignalKey::new("gate.cap", "main")?;
                return Ok(BeforeToolDecision::Sleep {
                    until: None,
                    signals: vec![sig],
                    batch: None,
                });
            }
            Ok(BeforeToolDecision::Allow { arguments: None })
        })
    }
}

struct GuardedEchoTool;

impl ToolHandler for GuardedEchoTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "guarded_echo".to_owned(),
            description: "echo behind parked before_tool gate".to_owned(),
            replay_policy: ReplayPolicy::Safe,
            ..ToolDescriptor::default()
        }
    }

    fn execute<'a>(
        &'a self,
        _arguments: &'a JsonObject,
        _ctx: &'a ToolExecutionContext<'a>,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        Box::pin(async { Ok(ToolExecutionOutput::text("guarded-ok")) })
    }
}

struct GuardedExt {
    unlocked: Arc<AtomicBool>,
    gate_calls: Arc<AtomicUsize>,
}

impl ExtensionBundle for GuardedExt {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: "ext.guarded".to_owned(),
            version: 1,
            mandatory: false,
        }
    }

    fn tools(&self) -> Vec<Arc<dyn ToolHandler>> {
        vec![Arc::new(GuardedEchoTool)]
    }

    fn hooks(&self) -> Option<Arc<dyn ExtensionHooks>> {
        Some(Arc::new(ParkedGateHooks {
            unlocked: Arc::clone(&self.unlocked),
            gate_calls: Arc::clone(&self.gate_calls),
        }))
    }
}

struct DynamicCapExt;

impl ExtensionBundle for DynamicCapExt {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: "ext.new-cap".to_owned(),
            version: 1,
            mandatory: false,
        }
    }
}

#[tokio::test]
async fn register_extension_wakes_parked_before_tool_gate() {
    bind_matrix_case("HARNESS-L4-REGISTER-EXT-WAKES-PARKED-TOOL");
    let storage: Arc<dyn Storage> =
        Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    let clock = Arc::new(SimClock::new(8_000));
    let provider = ScriptedProvider::new(128_000);
    let reporter = StrictReporter::strict();
    let harness = Harness::open_with_options(
        storage,
        clock,
        router_with(Arc::clone(&provider)),
        HarnessSettings::default(),
        HarnessHostOptions {
            on_wake: None,
            on_report: Some(reporter.callback()),
        },
    )
    .expect("open harness");

    let unlocked = Arc::new(AtomicBool::new(false));
    let gate_calls = Arc::new(AtomicUsize::new(0));
    harness
        .register_extension(Arc::new(GuardedExt {
            unlocked: Arc::clone(&unlocked),
            gate_calls: Arc::clone(&gate_calls),
        }))
        .expect("register guarded ext");

    let cid = harness.root().await.expect("root");
    provider.push_response(Ok(single_tool_turn("c-park", "guarded_echo", &json!({}))));
    provider.push_response(Ok(text_response("completed after register_extension")));

    let sub = harness
        .submit(
            cid,
            input_draft(
                "run guarded",
                None,
                WhenBusy::FollowUp,
                OnAbortPolicy::Withdraw,
            ),
        )
        .await
        .expect("submit");
    harness.run_until_idle().await.expect("park at gate");

    let tasks = harness
        .session()
        .scan_all_tasks()
        .await
        .expect("scan tasks");
    assert!(
        tasks
            .iter()
            .any(|t| t.kind == "sys.tool" && t.status() == TaskStatus::Sleeping),
        "sys.tool task must be parked Sleeping at before_tool gate"
    );

    unlocked.store(true, Ordering::SeqCst);
    harness
        .register_extension(Arc::new(DynamicCapExt))
        .expect("register new extension must wake parked tool gate");

    harness
        .run_until_idle()
        .await
        .expect("drain after register_extension wake");
    let settled = tokio::time::timeout(
        Duration::from_secs(5),
        harness.wait_submission(sub.submission_id),
    )
    .await
    .expect("submission must resume after register_extension")
    .expect("wait submission");
    assert_eq!(settled.status, SubmissionStatus::Done);
    assert!(
        gate_calls.load(Ordering::SeqCst) >= 2,
        "before_tool gate chain must re-run after register_extension wakes parked tool"
    );

    harness.close().await.expect("close");
}
