#![expect(
    clippy::expect_used,
    reason = "seeded DST harness fails loudly on unexpected runtime errors"
)]

use crate::support::{
    SqliteStorage, all_entries, assert_harness_invariants, input_draft, single_tool_turn,
    text_response,
};
use pcode_backend_core::SimClock;
use pcode_contracts_core::AbortScope;
use pcode_delta::{JsonObject, JsonValue};
use pcode_durable_engine::{ConversationId, ConversationOwnership, EntryDraft, Storage};
use pcode_extension::{
    BoxFuture, ExtensionBundle, ExtensionError, ExtensionMetadata, HookContext, NestedToolOutcome,
    NestedToolRequest, ReplayPolicy, ToolDescriptor, ToolExecutionContext, ToolExecutionOutput,
    ToolHandler, ToolPark, ToolWrapContext,
};
use pcode_harness_adapters::{FakeModelProvider, Harness};
use pcode_harness_public::{
    AgentPatch, CompactionReason, FieldPatch, HarnessSettings, OnAbortPolicy, SubmitDraft, WhenBusy,
};
use pcode_model::ModelRef;
use serde_json::json;
use std::path::Path;
use std::sync::Arc;

struct Lcg(u64);

impl Lcg {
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

struct DstEchoTool;

impl ToolHandler for DstEchoTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "dst_echo".to_owned(),
            description: "deterministic dst echo".to_owned(),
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
            .get("tag")
            .and_then(JsonValue::as_str)
            .unwrap_or("ok")
            .to_owned();
        Box::pin(async move { Ok(ToolExecutionOutput::text(format!("dst-echo:{tag}"))) })
    }
}

struct DstParkTool;

impl ToolHandler for DstParkTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "dst_park".to_owned(),
            description: "deterministic dst timer park".to_owned(),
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
        let until = ctx.now_ms().saturating_add(150);
        let ticket = (!woke).then(|| {
            ctx.park(ToolPark::Sleep {
                checkpoint: json!({ "parked": true }),
                until: Some(until),
                signals: Vec::new(),
            })
        });
        Box::pin(async move {
            if let Some(park_ticket) = ticket {
                return Ok(ToolExecutionOutput::Park(park_ticket));
            }
            Ok(ToolExecutionOutput::text("dst-park-resumed"))
        })
    }
}

struct DstNestedTool;

impl ToolHandler for DstNestedTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "dst_nested".to_owned(),
            description: "invokes dst_echo via unified nested sys.tool".to_owned(),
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
            let outcome = ctx
                .execute_tool(NestedToolRequest {
                    key: Some("sub-echo".to_owned()),
                    tool_name: "dst_echo".to_owned(),
                    arguments: args,
                    namespace: None,
                    wait: true,
                    progress: Some(true),
                })
                .await?;
            match outcome {
                NestedToolOutcome::Completed(res) => Ok(ToolExecutionOutput::text(format!(
                    "nested-done:is_error={}",
                    res.is_error
                ))),
                NestedToolOutcome::Handle { task_id } => Ok(ToolExecutionOutput::text(format!(
                    "handle:{}",
                    task_id.get()
                ))),
            }
        })
    }
}

struct DstExtension {
    version: u32,
}

impl ExtensionBundle for DstExtension {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: "dst.ext".to_owned(),
            version: self.version,
        }
    }

    fn tools(&self) -> Vec<Arc<dyn ToolHandler>> {
        vec![
            Arc::new(DstEchoTool),
            Arc::new(DstParkTool),
            Arc::new(DstNestedTool),
        ]
    }
}

fn open_disk_harness(
    db_path: &Path,
    clock: Arc<SimClock>,
    version: u32,
) -> (Harness, Arc<FakeModelProvider>) {
    let sqlite = SqliteStorage::open_file(db_path).expect("open disk sqlite for DST");
    let storage: Arc<dyn Storage> = Arc::new(sqlite);
    let provider = Arc::new(FakeModelProvider::new());
    let harness = Harness::open(
        storage,
        clock,
        Arc::<FakeModelProvider>::clone(&provider),
        HarnessSettings::default(),
    )
    .expect("open disk harness");
    harness
        .register_extension(Arc::new(DstExtension { version }))
        .expect("register DST extension");
    (harness, provider)
}

struct DstStepCtx<'a> {
    rng: &'a mut Lcg,
    harness: &'a Harness,
    provider: &'a FakeModelProvider,
    clock: &'a SimClock,
    convs: &'a mut Vec<ConversationId>,
}

async fn apply_dst_submit_step(
    ctx: &mut DstStepCtx<'_>,
    cid: ConversationId,
    seed: u64,
    step: usize,
) {
    match ctx.rng.next_range(4) {
        0 => {
            ctx.provider
                .push_response(Ok(text_response(&format!("reply-{seed}-{step}"))));
        }
        1 => {
            ctx.provider.push_response(Ok(single_tool_turn(
                &format!("c-echo-{step}"),
                "dst_echo",
                &json!({ "tag": format!("s{step}") }),
            )));
            ctx.provider
                .push_response(Ok(text_response(&format!("after-echo-{step}"))));
        }
        2 => {
            ctx.provider.push_response(Ok(single_tool_turn(
                &format!("c-park-{step}"),
                "dst_park",
                &json!({}),
            )));
            ctx.provider
                .push_response(Ok(text_response(&format!("after-park-{step}"))));
        }
        _ => {
            ctx.provider.push_response(Ok(single_tool_turn(
                &format!("c-nested-{step}"),
                "dst_nested",
                &json!({ "tag": format!("n{step}") }),
            )));
            ctx.provider
                .push_response(Ok(text_response(&format!("after-nested-{step}"))));
        }
    }
    let when_busy = if ctx.rng.next_range(2) == 0 {
        WhenBusy::Steer
    } else {
        WhenBusy::FollowUp
    };
    let on_abort = if ctx.rng.next_range(2) == 0 {
        OnAbortPolicy::Withdraw
    } else {
        OnAbortPolicy::Keep
    };
    let _ignored = ctx
        .harness
        .submit(
            cid,
            input_draft(&format!("msg-{step}"), None, when_busy, on_abort),
        )
        .await;
}

async fn apply_dst_step(ctx: &mut DstStepCtx<'_>, cid: ConversationId, seed: u64, step: usize) {
    match ctx.rng.next_range(10) {
        0 | 1 => apply_dst_submit_step(ctx, cid, seed, step).await,
        2 => {
            let _ignored = ctx
                .harness
                .submit(
                    cid,
                    SubmitDraft::Write {
                        draft: EntryDraft {
                            kind: "app.note".to_owned(),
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
        3 => ctx.harness.run_until_idle().await.expect("run until idle"),
        4 => {
            let _ignored = ctx
                .harness
                .abort_conversation(cid, AbortScope::ForegroundOnly)
                .await;
        }
        5 => {
            let _ignored = ctx
                .harness
                .configure_agent(
                    cid,
                    AgentPatch {
                        model: FieldPatch::Set(
                            ModelRef::try_new("default", format!("model-{}", step % 3))
                                .expect("valid ref"),
                        ),
                        ..AgentPatch::default()
                    },
                )
                .await;
        }
        6 => {
            ctx.provider
                .push_response(Ok(text_response(&format!("summary-{step}"))));
            let _ignored = ctx
                .harness
                .compact(cid, CompactionReason::Manual, None)
                .await;
        }
        7 => {
            if ctx.convs.len() < 4 {
                let entries = all_entries(ctx.harness, cid).await;
                if let Some(last) = entries.last()
                    && let Ok(forked) = ctx
                        .harness
                        .fork_conversation(cid, last.id, ConversationOwnership::Ownerless)
                        .await
                {
                    ctx.convs.push(forked);
                }
            }
        }
        8 => {
            let ver = u32::try_from(step % 100).unwrap_or(1).saturating_add(1);
            let _woken = ctx
                .harness
                .reload_extension(Arc::new(DstExtension { version: ver }))
                .await
                .expect("reload DST extension");
        }
        _ => {
            ctx.clock.advance_ms(200 + ctx.rng.next_range(1_000));
            ctx.harness.run_until_idle().await.expect("run after clock");
        }
    }
}

async fn run_seeded_harness_dst(seed: u64, steps: usize) {
    let mut rng = Lcg::new(seed);
    let db_path = std::env::temp_dir().join(format!(
        "pcode-seeded-dst-{}-{seed:x}.sqlite",
        std::process::id()
    ));
    let _removed = std::fs::remove_file(&db_path);

    let clock = Arc::new(SimClock::new(10_000));
    let (mut harness, mut provider) = open_disk_harness(&db_path, Arc::clone(&clock), 1);
    let mut convs = vec![
        harness
            .create_conversation(ConversationOwnership::Ownerless, None)
            .await
            .expect("create root conv"),
    ];

    for step in 0..steps {
        let idx =
            usize::try_from(rng.next_range(u64::try_from(convs.len()).unwrap_or(1))).unwrap_or(0);
        let cid = convs.get(idx).copied().expect("non-empty conv list");
        let mut step_ctx = DstStepCtx {
            rng: &mut rng,
            harness: &harness,
            provider: &provider,
            clock: &clock,
            convs: &mut convs,
        };
        apply_dst_step(&mut step_ctx, cid, seed, step).await;

        if step == 14 {
            harness.close().await.expect("graceful close mid-DST");
            let (reopened, next_provider) = open_disk_harness(&db_path, Arc::clone(&clock), 2);
            reopened
                .reconcile_on_open()
                .await
                .expect("reconcile after graceful close");
            harness = reopened;
            provider = next_provider;
        } else if step == 28 {
            drop(harness);
            let (reopened, next_provider) = open_disk_harness(&db_path, Arc::clone(&clock), 3);
            reopened
                .reconcile_on_open()
                .await
                .expect("reconcile after simulated kill -9");
            harness = reopened;
            provider = next_provider;
        }

        for &c in &convs {
            assert_harness_invariants(&harness, c).await;
        }
    }

    clock.advance_ms(5_000);
    harness.run_until_idle().await.expect("final drain");
    for &c in &convs {
        assert_harness_invariants(&harness, c).await;
    }
    harness.close().await.expect("close harness");

    let check = SqliteStorage::open_file(&db_path).expect("reopen sqlite for integrity");
    check
        .verify_integrity()
        .expect("sqlite physical integrity must hold after seeded DST");
    let _cleanup = std::fs::remove_file(&db_path);
}

#[tokio::test]
async fn seeded_dst_preserves_harness_and_sqlite_invariants_across_multiple_seeds() {
    for seed in [0xDEAD_BEEF, 0xCAFE_BABE, 0x1337_C0DE] {
        run_seeded_harness_dst(seed, 40).await;
    }
}
