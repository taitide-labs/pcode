use super::{ScriptedBehavior, ScriptedProvider, StrictReporter, bind_matrix_case, router_with};
use crate::support::{
    SqliteStorage, assert_harness_invariants, input_draft, read_live_state, single_tool_turn,
    text_response,
};
use pcode_backend_core::SimClock;
use pcode_contracts_core::{AbortScope, BoxFuture};
use pcode_delta::{JsonObject, JsonValue};
use pcode_durable_core::{EntryDraft, Storage, SubmissionStatus};
use pcode_extension::{
    BeforeCompactDecision, BeforeCompactInput, ExtensionBundle, ExtensionError, ExtensionHooks,
    ExtensionMetadata, HookContext, NestedToolOutcome, NestedToolRequest, ReplayPolicy, ReportKind,
    ToolDescriptor, ToolExecutionContext, ToolExecutionOutput, ToolHandler, ToolPark,
};
use pcode_harness_adapters::{Harness, HarnessHostOptions};
use pcode_harness_public::{
    AfterFailedRunPolicy, CompactionReason, HarnessSettings, OnAbortPolicy, SubmitDraft, WhenBusy,
};
use serde_json::json;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Notify;

#[tokio::test]
async fn scheduler_cleanup_runs_after_failed_run_for_withdraw_and_continue() {
    bind_matrix_case("HARNESS-L4-SCHEDULER-CLEANUP-AFTER-FAILED-RUN");
    for policy in [
        AfterFailedRunPolicy::Withdraw,
        AfterFailedRunPolicy::Continue,
    ] {
        let storage: Arc<dyn Storage> =
            Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
        let clock = Arc::new(SimClock::new(7_000));
        let provider = ScriptedProvider::new(128_000);
        let reporter = StrictReporter::allowing(|r| r.kind == ReportKind::TaskFaulted);
        let harness = Harness::open_with_options(
            storage,
            clock,
            router_with(Arc::clone(&provider)),
            HarnessSettings {
                after_failed_run: policy,
                ..HarnessSettings::default()
            },
            HarnessHostOptions {
                on_wake: None,
                on_report: Some(reporter.callback()),
            },
        )
        .expect("open harness");

        let cid = harness.root().await.expect("root");
        let entered = Arc::new(Notify::new());
        let gate = Arc::new(Notify::new());
        provider.push(ScriptedBehavior::PanicAfterGate {
            entered: Arc::clone(&entered),
            gate: Arc::clone(&gate),
            message: "cleanup panic",
        });
        if policy == AfterFailedRunPolicy::Continue {
            provider.push_response(Ok(text_response("continued after fault")));
        }

        harness.resume().expect("resume scheduler");
        let s1 = harness
            .submit(
                cid,
                input_draft("first", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
            )
            .await
            .expect("submit s1");
        tokio::time::timeout(Duration::from_secs(5), entered.notified())
            .await
            .expect("entered panic provider");

        let s2 = harness
            .submit(
                cid,
                input_draft("second", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
            )
            .await
            .expect("submit s2 while busy");
        assert_eq!(s2.status, SubmissionStatus::Queued);

        gate.notify_waiters();
        let d1 = tokio::time::timeout(
            Duration::from_secs(5),
            harness.wait_submission(s1.submission_id),
        )
        .await
        .expect("s1 timeout")
        .expect("wait s1");
        assert_eq!(d1.status, SubmissionStatus::Unanswered);

        let d2 = tokio::time::timeout(
            Duration::from_secs(5),
            harness.wait_submission(s2.submission_id),
        )
        .await
        .expect("queued s2 must not be stranded after scheduler fault")
        .expect("wait s2");
        match policy {
            AfterFailedRunPolicy::Withdraw => {
                assert_eq!(
                    d2.status,
                    SubmissionStatus::Unanswered,
                    "Withdraw policy must settle queued input as Unanswered after Faulted"
                );
            }
            AfterFailedRunPolicy::Continue => {
                assert_eq!(
                    d2.status,
                    SubmissionStatus::Done,
                    "Continue policy must promote and complete queued input after Faulted"
                );
            }
            AfterFailedRunPolicy::Keep | _ => unreachable!(),
        }

        let live = read_live_state(&harness, cid).await;
        assert!(live.run.is_none(), "live.run must be cleared after cleanup");
        harness.close().await.expect("close");
    }
}

struct DstUnifiedLcg(u64);

impl DstUnifiedLcg {
    const fn new(seed: u64) -> Self {
        Self(seed)
    }

    const fn next_u64(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        self.0
    }

    const fn next_range(&mut self, upper: u64) -> u64 {
        self.next_u64() % upper
    }
}

struct UnifiedDstTool;

impl ToolHandler for UnifiedDstTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "u_echo".to_owned(),
            description: "unified dst echo".to_owned(),
            replay_policy: ReplayPolicy::Safe,
            ..ToolDescriptor::default()
        }
    }

    fn execute<'a>(
        &'a self,
        arguments: &'a JsonObject,
        _ctx: &'a ToolExecutionContext<'a>,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        let tag = arguments
            .get("t")
            .and_then(JsonValue::as_str)
            .unwrap_or("ok")
            .to_owned();
        Box::pin(async move { Ok(ToolExecutionOutput::text(format!("u:{tag}"))) })
    }
}

struct UnifiedDstNested;

impl ToolHandler for UnifiedDstNested {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "u_nested".to_owned(),
            description: "unified dst nested".to_owned(),
            replay_policy: ReplayPolicy::Safe,
            ..ToolDescriptor::default()
        }
    }

    fn execute<'a>(
        &'a self,
        arguments: &'a JsonObject,
        ctx: &'a ToolExecutionContext<'a>,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        let args = arguments.clone();
        Box::pin(async move {
            let out = ctx
                .execute_tool(NestedToolRequest {
                    key: Some("n".to_owned()),
                    tool_name: "u_echo".to_owned(),
                    arguments: args,
                    namespace: None,
                    wait: true,
                    progress: Some(false),
                })
                .await?;
            match out {
                NestedToolOutcome::Completed(res) => {
                    Ok(ToolExecutionOutput::text(format!("nest:{}", res.is_error)))
                }
                NestedToolOutcome::Handle { task_id } => {
                    Ok(ToolExecutionOutput::text(format!("h:{}", task_id.get())))
                }
            }
        })
    }
}

struct UnifiedDstPark;

impl ToolHandler for UnifiedDstPark {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "u_park".to_owned(),
            description: "unified dst park".to_owned(),
            replay_policy: ReplayPolicy::Safe,
            ..ToolDescriptor::default()
        }
    }

    fn execute<'a>(
        &'a self,
        _arguments: &'a JsonObject,
        ctx: &'a ToolExecutionContext<'a>,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        let woke = ctx.wake().is_some();
        let until = ctx.now_ms().saturating_add(100);
        let ticket = (!woke).then(|| {
            ctx.park(ToolPark::Sleep {
                checkpoint: json!({ "p": true }),
                until: Some(until),
                signals: Vec::new(),
            })
        });
        Box::pin(async move {
            if let Some(park_ticket) = ticket {
                return Ok(ToolExecutionOutput::Park(park_ticket));
            }
            Ok(ToolExecutionOutput::text("parked-done"))
        })
    }
}

struct UnifiedDstExt;

impl ExtensionBundle for UnifiedDstExt {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: "ext.unified-dst".to_owned(),
            version: 1,
            mandatory: false,
        }
    }

    fn tools(&self) -> Vec<Arc<dyn ToolHandler>> {
        vec![
            Arc::new(UnifiedDstTool),
            Arc::new(UnifiedDstNested),
            Arc::new(UnifiedDstPark),
        ]
    }
}

struct UnifiedDstCompactHooks;

impl ExtensionHooks for UnifiedDstCompactHooks {
    fn before_compact<'a>(
        &'a self,
        _input: &'a BeforeCompactInput,
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<Option<BeforeCompactDecision>, ExtensionError>> {
        Box::pin(async {
            Ok(Some(BeforeCompactDecision::Summary {
                summary: "dst summary".to_owned(),
            }))
        })
    }
}

struct UnifiedDstCompactExt;

impl ExtensionBundle for UnifiedDstCompactExt {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: "ext.unified-dst-compact".to_owned(),
            version: 1,
            mandatory: false,
        }
    }

    fn hooks(&self) -> Option<Arc<dyn ExtensionHooks>> {
        Some(Arc::new(UnifiedDstCompactHooks))
    }
}

fn open_unified_dst(
    path: &Path,
    clock: Arc<SimClock>,
    reporter: &StrictReporter,
) -> (Harness, Arc<ScriptedProvider>) {
    let sqlite = SqliteStorage::open_file(path).expect("open dst sqlite");
    let storage: Arc<dyn Storage> = Arc::new(sqlite);
    let provider = ScriptedProvider::new(128_000);
    let harness = Harness::open_with_options(
        storage,
        clock,
        router_with(Arc::clone(&provider)),
        HarnessSettings {
            after_failed_run: AfterFailedRunPolicy::Withdraw,
            ..HarnessSettings::default()
        },
        HarnessHostOptions {
            on_wake: None,
            on_report: Some(reporter.callback()),
        },
    )
    .expect("open unified dst harness");
    harness
        .register_extension(Arc::new(UnifiedDstExt))
        .expect("register unified dst ext");
    harness
        .register_extension(Arc::new(UnifiedDstCompactExt))
        .expect("register unified dst compact ext");
    (harness, provider)
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "multi-seed unified DST loop with crash reopen, strict Reporter, and physical integrity checks"
)]
async fn seeded_dst_unified_fault_holds_invariants_with_strict_reporter() {
    bind_matrix_case("HARNESS-L4-SEEDED-DST-UNIFIED-FAULT");
    for seed in [0xA1B2_C3D4_u64, 0x55AA_1234, 0x9E37_79B9] {
        let mut rng = DstUnifiedLcg::new(seed);
        let db_path = std::env::temp_dir().join(format!(
            "pcode-unified-dst-{}-{seed:x}.sqlite",
            std::process::id()
        ));
        let _removed = std::fs::remove_file(&db_path);
        let reporter = StrictReporter::allowing(|r| {
            matches!(
                r.kind,
                ReportKind::TaskFaulted | ReportKind::TaskInterrupted
            )
        });
        let clock = Arc::new(SimClock::new(20_000));
        let (mut harness, mut provider) = open_unified_dst(&db_path, Arc::clone(&clock), &reporter);
        let cid = harness.root().await.expect("root");

        for step in 0..32usize {
            match rng.next_range(8) {
                0 | 1 => {
                    provider.push_response(Ok(text_response(&format!("r-{seed}-{step}"))));
                    let _ignored = harness
                        .submit(
                            cid,
                            input_draft(
                                &format!("m-{step}"),
                                None,
                                WhenBusy::FollowUp,
                                OnAbortPolicy::Withdraw,
                            ),
                        )
                        .await;
                }
                2 => {
                    provider.push_response(Ok(single_tool_turn(
                        &format!("u-{step}"),
                        "u_nested",
                        &json!({ "t": format!("t{step}") }),
                    )));
                    provider.push_response(Ok(text_response("after nested")));
                    let _ignored = harness
                        .submit(
                            cid,
                            input_draft(
                                &format!("nested-{step}"),
                                None,
                                WhenBusy::Steer,
                                OnAbortPolicy::Withdraw,
                            ),
                        )
                        .await;
                }
                3 => {
                    provider.push_response(Ok(single_tool_turn(
                        &format!("p-{step}"),
                        "u_park",
                        &json!({}),
                    )));
                    provider.push_response(Ok(text_response("after park")));
                    let _ignored = harness
                        .submit(
                            cid,
                            input_draft(
                                &format!("park-{step}"),
                                None,
                                WhenBusy::FollowUp,
                                OnAbortPolicy::Keep,
                            ),
                        )
                        .await;
                }
                4 => {
                    let _ignored = harness
                        .abort_conversation(cid, AbortScope::ForegroundOnly)
                        .await;
                }
                5 => {
                    let _ignored = harness.compact(cid, CompactionReason::Manual, None).await;
                }
                6 => {
                    let _ignored = harness
                        .submit(
                            cid,
                            SubmitDraft::Write {
                                draft: EntryDraft {
                                    kind: "app.dst-note".to_owned(),
                                    model: None,
                                    data: Some(json!({ "step": step })),
                                    head: None,
                                    edits: Vec::new(),
                                    by_task_id: None,
                                },
                                request_id: None,
                                notify: None,
                            },
                        )
                        .await;
                }
                _ => {
                    clock.advance_ms(150);
                    harness.run_until_idle().await.expect("run until idle");
                }
            }

            if step == 16 {
                drop(harness);
                let (reopened, next_provider) =
                    open_unified_dst(&db_path, Arc::clone(&clock), &reporter);
                reopened.reconcile_on_open().await.expect("reconcile");
                harness = reopened;
                provider = next_provider;
            }
            assert_harness_invariants(&harness, cid).await;
        }

        clock.advance_ms(2_000);
        harness.run_until_idle().await.expect("final drain");
        assert_harness_invariants(&harness, cid).await;
        harness.close().await.expect("close");

        let check = SqliteStorage::open_file(&db_path).expect("reopen for integrity");
        check.verify_integrity().expect("integrity check");
        let _cleanup = std::fs::remove_file(&db_path);
    }
}
