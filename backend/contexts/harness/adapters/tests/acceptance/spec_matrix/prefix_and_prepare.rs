use super::{CountingStorage, ScriptedProvider, StrictReporter, bind_matrix_case, router_with};
use crate::support::{SqliteStorage, input_draft, single_tool_turn, text_response};
use pcode_backend_core::SimClock;
use pcode_contracts_core::BoxFuture;
use pcode_delta::JsonObject;
use pcode_durable_core::{EntryDraft, Storage, SubmissionStatus};
use pcode_extension::{
    ExtensionBundle, ExtensionError, ExtensionMetadata, HookContext, PromptInput,
    PromptSectionHandler, ReplayPolicy, ToolControl, ToolDescriptor, ToolExecutionContext,
    ToolExecutionOutput, ToolHandler,
};
use pcode_harness_adapters::{Harness, HarnessHostOptions};
use pcode_harness_domain::{
    AssistantContentBlock, AssistantMessage, AssistantStopReason, ENTRY_USER, ModelMessage,
    ModelUsage,
};
use pcode_harness_public::{CompactionSettings, HarnessSettings, OnAbortPolicy, WhenBusy};
use serde_json::json;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[expect(
    clippy::too_many_lines,
    reason = "seeds history entries via single commit and measures warm-turn storage reads"
)]
async fn seed_and_measure_turn_reads(pair_count: usize) -> usize {
    let sqlite: Arc<dyn Storage> =
        Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    let (storage, reads) = CountingStorage::new(sqlite);
    let clock = Arc::new(SimClock::new(2_000));
    let provider = ScriptedProvider::new(1_000_000);
    let reporter = StrictReporter::strict();
    let harness = Harness::open_with_options(
        storage,
        clock,
        router_with(Arc::clone(&provider)),
        HarnessSettings {
            compaction: CompactionSettings {
                enabled: false,
                ..CompactionSettings::default()
            },
            ..HarnessSettings::default()
        },
        HarnessHostOptions {
            on_wake: None,
            on_report: Some(reporter.callback()),
        },
    )
    .expect("open harness");

    let cid = harness.root().await.expect("root");
    harness
        .session()
        .commit(pcode_durable_engine::CommitOptions::default(), move |tx| {
            tx.write(|w| {
                for i in 0..pair_count {
                    let _u = w.append_entry(
                        cid,
                        EntryDraft {
                            kind: ENTRY_USER.to_owned(),
                            model: Some(vec![
                                ModelMessage::user_text(format!("seed-user-{i}"))
                                    .to_json()
                                    .expect("encode user"),
                            ]),
                            data: None,
                            head: None,
                            edits: Vec::new(),
                            by_task_id: None,
                        },
                    )?;
                    let _a = w.append_entry(
                        cid,
                        EntryDraft {
                            kind: "sys.assistant".to_owned(),
                            model: Some(vec![
                                ModelMessage::Assistant(AssistantMessage {
                                    api: "scripted".to_owned(),
                                    provider: "default".to_owned(),
                                    model: "model".to_owned(),
                                    content: vec![AssistantContentBlock::text(format!(
                                        "seed-asst-{i}"
                                    ))],
                                    usage: ModelUsage::default(),
                                    stop_reason: AssistantStopReason::Stop,
                                    thinking_level: None,
                                    deferred: None,
                                    error_message: None,
                                    duration_ms: None,
                                })
                                .to_json()
                                .expect("encode assistant"),
                            ]),
                            data: None,
                            head: None,
                            edits: Vec::new(),
                            by_task_id: None,
                        },
                    )?;
                }
                Ok(())
            })
        })
        .await
        .expect("seed history entries");

    provider.push_response(Ok(text_response("warmup reply")));
    let warm = harness
        .submit(
            cid,
            input_draft("warmup", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
        )
        .await
        .expect("submit warmup");
    let _warm_done = harness
        .wait_submission(warm.submission_id)
        .await
        .expect("wait warmup");
    harness.wait_for_idle(cid).await.expect("idle after warmup");

    reads.store(0, Ordering::SeqCst);
    provider.push_response(Ok(text_response("measured reply")));
    let measured = harness
        .submit(
            cid,
            input_draft("measure", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
        )
        .await
        .expect("submit measured");
    let _done = harness
        .wait_submission(measured.submission_id)
        .await
        .expect("wait measured");
    harness
        .wait_for_idle(cid)
        .await
        .expect("idle after measured");
    let count = reads.load(Ordering::SeqCst);
    harness.close().await.expect("close");
    count
}

#[tokio::test]
async fn context_preparation_storage_reads_stay_o1_between_depth_100_and_2000() {
    bind_matrix_case("HARNESS-L1-COMPLEXITY-O1-SLOPE");
    let reads_100 = seed_and_measure_turn_reads(100).await;
    let reads_2000 = seed_and_measure_turn_reads(2_000).await;
    let baseline = reads_100.max(1);
    assert!(
        reads_2000.saturating_mul(4) <= baseline.saturating_mul(5),
        "O(1) read slope violated: reads_100={reads_100}, reads_2000={reads_2000}"
    );
}

struct ZzzBaseUnlockTool;

impl ToolHandler for ZzzBaseUnlockTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "zzz_base".to_owned(),
            description: "base tool placed before deferred".to_owned(),
            replay_policy: ReplayPolicy::Safe,
            deferred: false,
            ..ToolDescriptor::default()
        }
    }

    fn execute<'a>(
        &'a self,
        _arguments: &'a JsonObject,
        _ctx: &'a dyn ToolExecutionContext,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        Box::pin(async {
            Ok(ToolExecutionOutput::Result {
                output: Some(vec![pcode_model::ToolResultContentBlock::text("unlocked")]),
                structured_output: None,
                details: None,
                diagnostics: Vec::new(),
                usage: None,
                is_error: false,
                control: ToolControl {
                    add_tools: vec!["aaa_deferred".to_owned()],
                    ..ToolControl::default()
                },
            })
        })
    }
}

struct AaaDeferredTool;

impl ToolHandler for AaaDeferredTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "aaa_deferred".to_owned(),
            description: "lexicographically earlier deferred tool".to_owned(),
            replay_policy: ReplayPolicy::Safe,
            deferred: true,
            ..ToolDescriptor::default()
        }
    }

    fn execute<'a>(
        &'a self,
        _arguments: &'a JsonObject,
        _ctx: &'a dyn ToolExecutionContext,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        Box::pin(async { Ok(ToolExecutionOutput::text("deferred-ran")) })
    }
}

struct PrefixOrderExt;

impl ExtensionBundle for PrefixOrderExt {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: "ext.prefix-order".to_owned(),
            version: 1,
        }
    }

    fn tools(&self) -> Vec<Arc<dyn ToolHandler>> {
        vec![Arc::new(ZzzBaseUnlockTool), Arc::new(AaaDeferredTool)]
    }
}

#[tokio::test]
async fn unlocking_lexicographically_earlier_deferred_tool_preserves_prefix_order() {
    bind_matrix_case("HARNESS-L2-TOOL-PREFIX-ORDER-PRESERVED");
    let storage: Arc<dyn Storage> =
        Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    let clock = Arc::new(SimClock::new(3_000));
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
    harness
        .register_extension(Arc::new(PrefixOrderExt))
        .expect("register prefix order ext");

    let cid = harness.root().await.expect("root");
    provider.push_response(Ok(single_tool_turn("c-unlock", "zzz_base", &json!({}))));
    provider.push_response(Ok(text_response("done after unlock")));

    let sub = harness
        .submit(
            cid,
            input_draft(
                "unlock aaa_deferred",
                None,
                WhenBusy::FollowUp,
                OnAbortPolicy::Withdraw,
            ),
        )
        .await
        .expect("submit");
    let settled = tokio::time::timeout(
        Duration::from_secs(5),
        harness.wait_submission(sub.submission_id),
    )
    .await
    .expect("wait timeout")
    .expect("wait submission");
    assert_eq!(settled.status, SubmissionStatus::Done);

    let reqs = provider.recorded_requests();
    assert_eq!(reqs.len(), 2, "expected turn 1 and turn 2 requests");
    let turn1_names: Vec<String> = reqs
        .first()
        .expect("turn 1")
        .tools
        .iter()
        .map(|t| t.name.clone())
        .collect();
    let turn2_names: Vec<String> = reqs
        .get(1)
        .expect("turn 2")
        .tools
        .iter()
        .map(|t| t.name.clone())
        .collect();
    assert_eq!(
        turn1_names,
        vec!["zzz_base".to_owned()],
        "turn 1 must only expose non-deferred zzz_base"
    );
    assert!(
        turn2_names.len() == turn1_names.len() + 1,
        "turn 2 must append unlocked tool: {turn2_names:?}"
    );
    assert_eq!(
        turn2_names.get(..turn1_names.len()),
        Some(turn1_names.as_slice()),
        "existing tool prefix slice must stay identical to preserve KV cache"
    );
    assert_eq!(
        turn2_names.last().map(String::as_str),
        Some("aaa_deferred"),
        "unlocked deferred tool must be appended at the end"
    );

    harness.close().await.expect("close");
}

struct DeferredNamedTool {
    name: &'static str,
}

impl ToolHandler for DeferredNamedTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: self.name.to_owned(),
            description: format!("deferred tool {}", self.name),
            replay_policy: ReplayPolicy::Safe,
            deferred: true,
            ..ToolDescriptor::default()
        }
    }

    fn execute<'a>(
        &'a self,
        _arguments: &'a JsonObject,
        _ctx: &'a dyn ToolExecutionContext,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        Box::pin(async { Ok(ToolExecutionOutput::text("ok")) })
    }
}

struct DeferredCatalogSection {
    observed_snapshots: Arc<Mutex<Vec<Vec<String>>>>,
}

impl PromptSectionHandler for DeferredCatalogSection {
    fn key(&self) -> &'static str {
        "deferred_catalog"
    }

    fn render<'a>(
        &'a self,
        input: &'a PromptInput,
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Option<String>> {
        let names: Vec<String> = input
            .agent
            .deferred_tools
            .iter()
            .map(|d| d.name.clone())
            .collect();
        let observed = Arc::clone(&self.observed_snapshots);
        Box::pin(async move {
            let rendered = names.join(",");
            if let Ok(mut guard) = observed.lock() {
                guard.push(names);
            }
            Some(rendered)
        })
    }
}

struct InitialDeferredExt {
    observed_snapshots: Arc<Mutex<Vec<Vec<String>>>>,
}

impl ExtensionBundle for InitialDeferredExt {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: "ext.deferred-initial".to_owned(),
            version: 1,
        }
    }

    fn tools(&self) -> Vec<Arc<dyn ToolHandler>> {
        vec![Arc::new(DeferredNamedTool {
            name: "zzz_initial_deferred",
        })]
    }

    fn sections(&self) -> Vec<Arc<dyn PromptSectionHandler>> {
        vec![Arc::new(DeferredCatalogSection {
            observed_snapshots: Arc::clone(&self.observed_snapshots),
        })]
    }
}

struct LaterDeferredExt;

impl ExtensionBundle for LaterDeferredExt {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: "ext.deferred-later".to_owned(),
            version: 1,
        }
    }

    fn tools(&self) -> Vec<Arc<dyn ToolHandler>> {
        vec![Arc::new(DeferredNamedTool {
            name: "aaa_later_deferred",
        })]
    }
}

#[tokio::test]
async fn hot_registering_extension_with_earlier_deferred_tool_preserves_catalog_prefix() {
    bind_matrix_case("HARNESS-L2-DEFERRED-CATALOG-HOT-RELOAD-PREFIX");
    let storage: Arc<dyn Storage> =
        Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    let clock = Arc::new(SimClock::new(3_500));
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

    let observed_snapshots = Arc::new(Mutex::new(Vec::new()));
    harness
        .register_extension(Arc::new(InitialDeferredExt {
            observed_snapshots: Arc::clone(&observed_snapshots),
        }))
        .expect("register initial deferred ext");

    let cid = harness.root().await.expect("root");
    provider.push_response(Ok(text_response("turn 1 done")));
    let s1 = harness
        .submit(
            cid,
            input_draft("turn 1", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
        )
        .await
        .expect("submit s1");
    let _d1 = harness
        .wait_submission(s1.submission_id)
        .await
        .expect("wait s1");
    harness.wait_for_idle(cid).await.expect("idle s1");

    harness
        .register_extension(Arc::new(LaterDeferredExt))
        .expect("register later deferred ext");

    provider.push_response(Ok(text_response("turn 2 done")));
    let s2 = harness
        .submit(
            cid,
            input_draft("turn 2", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
        )
        .await
        .expect("submit s2");
    let _d2 = harness
        .wait_submission(s2.submission_id)
        .await
        .expect("wait s2");
    harness.wait_for_idle(cid).await.expect("idle s2");

    let snapshots = observed_snapshots.lock().expect("lock snapshots").clone();
    assert_eq!(
        snapshots,
        vec![
            vec!["zzz_initial_deferred".to_owned()],
            vec![
                "zzz_initial_deferred".to_owned(),
                "aaa_later_deferred".to_owned(),
            ],
        ],
        "AgentSnapshot.deferred_tools must preserve registration append order"
    );

    let reqs = provider.recorded_requests();
    assert_eq!(reqs.len(), 2, "expected 2 model requests");
    let latest_section = |req_idx: usize| -> Option<String> {
        reqs.get(req_idx)?
            .messages
            .iter()
            .filter_map(|msg| match msg {
                ModelMessage::System(sys) => sys
                    .sections
                    .iter()
                    .find(|(k, _)| k == "deferred_catalog")
                    .and_then(|(_, v)| v.clone()),
                ModelMessage::User(_)
                | ModelMessage::Assistant(_)
                | ModelMessage::ToolResult(_)
                | _ => None,
            })
            .next_back()
    };
    assert_eq!(
        latest_section(0).as_deref(),
        Some("<deferred_catalog>\nzzz_initial_deferred\n</deferred_catalog>"),
        "turn 1 rendered prompt section must list initial deferred tool"
    );
    assert_eq!(
        latest_section(1).as_deref(),
        Some("<deferred_catalog>\nzzz_initial_deferred,aaa_later_deferred\n</deferred_catalog>"),
        "turn 2 rendered prompt section must preserve append order instead of sorting lexicographically"
    );

    harness.close().await.expect("close");
}
