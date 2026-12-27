#![expect(
    clippy::expect_used,
    reason = "benchmark setup fails loudly on invalid fixture"
)]

#[path = "e2e_harness_bench/providers.rs"]
mod providers;

use self::providers::{
    BenchToolExtension, DirectBenchProvider, RealCadenceBenchProvider, StreamingToolsBenchProvider,
    TempSqliteDb,
};
use pcode_backend_core::SimClock;
use pcode_delta::JsonValue;
use pcode_durable_engine::{
    BoxFuture, CommitOptions, ConversationId, ConversationRecord, EntryDraft, NextTaskState,
    ROOT_CONVERSATION_ID, SchedulerOptions, Session, SessionError, SessionOptions, Storage,
    StorageWrite, TaskCreateOptions, TaskEnvelopeState, TaskHandler, TaskId, TaskOutcome,
    TaskOwnership, TaskRecord, TaskRegistry, TaskRuntime, TaskScheduler, WakeReason,
};
use pcode_durable_sqlite::SqliteStorage;
use pcode_harness_adapters::{FakeModelProvider, Harness};
use pcode_harness_domain::{
    AssistantContentBlock, AssistantMessage, AssistantStopReason, ENTRY_ASSISTANT, ENTRY_USER,
    ModelMessage, ModelUsage, UserContentBlock,
};
use pcode_harness_public::{HarnessSettings, OnAbortPolicy, SubmitDraft, WhenBusy, WhenIdle};
use pcode_model::{ModelProvider, ModelResponse};
use serde_json::json;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use tokio::runtime::{Builder, Runtime};

#[global_allocator]
static ALLOC: divan::AllocProfiler = divan::AllocProfiler::system();

fn main() {
    divan::main();
}

struct InstantCompleteHandler;

impl TaskHandler for InstantCompleteHandler {
    fn kind(&self) -> &'static str {
        "bench.instant"
    }

    fn version(&self) -> u32 {
        1
    }

    fn initial_checkpoint(&self, _input: &JsonValue) -> Result<JsonValue, SessionError> {
        Ok(json!({}))
    }

    fn run_phase<'a>(
        &'a self,
        _task: &'a TaskRecord,
        _checkpoint: &'a JsonValue,
        _wake: Option<&'a WakeReason>,
        runtime: &'a TaskRuntime,
    ) -> BoxFuture<'a, Result<(), SessionError>> {
        Box::pin(async move {
            runtime
                .commit(CommitOptions::default(), |_tx, _cur| {
                    Ok(Some(NextTaskState::Terminal {
                        outcome: TaskOutcome::Completed {
                            result: json!({ "ok": true }),
                        },
                    }))
                })
                .await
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

fn build_runtime() -> Runtime {
    Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("build tokio runtime")
}

fn text_response(content: &str) -> ModelResponse {
    ModelResponse {
        message: AssistantMessage {
            api: String::new(),
            provider: String::new(),
            model: String::new(),
            content: vec![AssistantContentBlock::text(content)],
            usage: ModelUsage {
                input_tokens: 12,
                output_tokens: 6,
                total_tokens: 18,
                ..ModelUsage::default()
            },
            stop_reason: AssistantStopReason::Stop,
            thinking_level: None,
            deferred: None,
            error_message: None,
            duration_ms: None,
        },
    }
}

fn input_draft(content: &str) -> SubmitDraft {
    SubmitDraft::Input {
        content: vec![UserContentBlock::text(content)],
        request_id: None,
        when_busy: WhenBusy::FollowUp,
        when_idle: WhenIdle::Start,
        on_abort: OnAbortPolicy::Keep,
        entry_kind: None,
        entry_data: None,
        notify: None,
    }
}

fn seed_history_pairs(
    rt: &Runtime,
    harness: &Harness,
    cid: ConversationId,
    settings: &HarnessSettings,
    pair_count: usize,
) {
    let provider = settings.default_model.provider().to_owned();
    let model = settings.default_model.model_id().to_owned();
    let mut drafts = Vec::with_capacity(pair_count.saturating_mul(2));
    for i in 0..pair_count {
        let user_msg = ModelMessage::user_text(format!("user turn {i}"));
        drafts.push(EntryDraft {
            kind: ENTRY_USER.to_owned(),
            model: Some(vec![user_msg]),
            data: None,
            head: None,
            edits: Vec::new(),
            by_task_id: None,
        });
        let assistant_msg = ModelMessage::assistant(AssistantMessage {
            api: "fake-api".to_owned(),
            provider: provider.clone(),
            model: model.clone(),
            content: vec![AssistantContentBlock::text(format!("assistant turn {i}"))],
            stop_reason: AssistantStopReason::Stop,
            ..AssistantMessage::default()
        });
        drafts.push(EntryDraft {
            kind: ENTRY_ASSISTANT.to_owned(),
            model: Some(vec![assistant_msg]),
            data: None,
            head: None,
            edits: Vec::new(),
            by_task_id: None,
        });
    }
    rt.block_on(async {
        harness
            .session()
            .commit(CommitOptions::default(), move |tx| {
                tx.write(move |w| {
                    for draft in drafts {
                        let _eid = w.append_entry(cid, draft)?;
                    }
                    Ok(())
                })
            })
            .await
            .expect("seed conversation history");
    });
}

fn setup_harness_with_depth(pair_count: usize, warmup: bool) -> (Runtime, Harness, ConversationId) {
    let rt = build_runtime();
    let storage: Arc<dyn Storage> =
        Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    let clock = Arc::new(SimClock::new(10_000));
    let provider = Arc::new(FakeModelProvider::new());
    provider.set_default_context_window(10_000_000);
    let settings = HarnessSettings::default();
    let harness = Harness::open(
        storage,
        clock,
        Arc::<FakeModelProvider>::clone(&provider),
        settings.clone(),
    )
    .expect("open harness");
    let cid = rt.block_on(harness.root()).expect("ensure root");
    seed_history_pairs(&rt, &harness, cid, &settings, pair_count);
    if warmup {
        provider.push_response(Ok(text_response("warmup reply")));
        rt.block_on(async {
            let _outcome = harness
                .submit(cid, input_draft("warmup prompt"))
                .await
                .expect("warmup submit");
            harness.run_until_idle().await.expect("warmup idle");
        });
    }
    provider.push_response(Ok(text_response("bench reply")));
    (rt, harness, cid)
}

fn setup_harness_direct_with_depth(pair_count: usize) -> (Runtime, Harness, ConversationId) {
    let rt = build_runtime();
    let storage: Arc<dyn Storage> =
        Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    let clock = Arc::new(SimClock::new(10_000));
    let provider: Arc<dyn ModelProvider> = Arc::new(DirectBenchProvider);
    let settings = HarnessSettings::default();
    let harness = Harness::open(storage, clock, provider, settings.clone()).expect("open harness");
    let cid = rt.block_on(harness.root()).expect("ensure root");
    seed_history_pairs(&rt, &harness, cid, &settings, pair_count);
    rt.block_on(async {
        let _outcome = harness
            .submit(cid, input_draft("warmup prompt"))
            .await
            .expect("warmup submit");
        harness.run_until_idle().await.expect("warmup idle");
    });
    (rt, harness, cid)
}

#[divan::bench(args = [100, 1000, 5000], sample_count = 10, sample_size = 1)]
fn e2e_harness_turn_at_depth_hot_path(bencher: divan::Bencher<'_, '_>, pair_count: usize) {
    bencher
        .with_inputs(|| setup_harness_direct_with_depth(pair_count))
        .bench_values(|(rt, harness, cid)| {
            rt.block_on(async {
                let _outcome = harness
                    .submit(cid, input_draft("bench prompt"))
                    .await
                    .expect("submit");
                harness.run_until_idle().await.expect("run until idle");
            });
            (rt, harness)
        });
}

#[divan::bench(args = [100, 1000, 5000], sample_count = 10, sample_size = 1)]
fn e2e_harness_turn_at_depth(bencher: divan::Bencher<'_, '_>, pair_count: usize) {
    bencher
        .with_inputs(|| setup_harness_with_depth(pair_count, true))
        .bench_values(|(rt, harness, cid)| {
            rt.block_on(async {
                let _outcome = harness
                    .submit(cid, input_draft("bench prompt"))
                    .await
                    .expect("submit");
                harness.run_until_idle().await.expect("run until idle");
            });
            (rt, harness)
        });
}

#[divan::bench(args = [100, 1000, 5000], sample_count = 10, sample_size = 1)]
fn e2e_harness_cold_turn_at_depth(bencher: divan::Bencher<'_, '_>, pair_count: usize) {
    bencher
        .with_inputs(|| setup_harness_with_depth(pair_count, false))
        .bench_values(|(rt, harness, cid)| {
            rt.block_on(async {
                let _outcome = harness
                    .submit(cid, input_draft("bench prompt"))
                    .await
                    .expect("submit");
                harness.run_until_idle().await.expect("run until idle");
            });
            (rt, harness)
        });
}

#[divan::bench(sample_count = 10, sample_size = 1)]
fn e2e_harness_streaming_400_chunks(bencher: divan::Bencher<'_, '_>) {
    bencher
        .with_inputs(|| {
            let rt = build_runtime();
            let storage: Arc<dyn Storage> =
                Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
            let clock = Arc::new(SimClock::new(10_000));
            let provider = Arc::new(FakeModelProvider::new());
            let settings = HarnessSettings::default();
            let harness = Harness::open(
                storage,
                clock,
                Arc::<FakeModelProvider>::clone(&provider),
                settings,
            )
            .expect("open harness");
            let cid = rt.block_on(harness.root()).expect("ensure root");
            let chunks: Vec<String> = (0..400).map(|_| "tok ".to_owned()).collect();
            let full_text = "tok ".repeat(400);
            provider.push_streaming_response(chunks, text_response(&full_text));
            (rt, harness, cid)
        })
        .bench_values(|(rt, harness, cid)| {
            rt.block_on(async {
                let _outcome = harness
                    .submit(cid, input_draft("stream prompt"))
                    .await
                    .expect("submit stream");
                harness.run_until_idle().await.expect("run stream idle");
            });
            (rt, harness)
        });
}

#[divan::bench(sample_count = 10, sample_size = 1)]
fn e2e_harness_streaming_1000_chunks_with_tools(bencher: divan::Bencher<'_, '_>) {
    bencher
        .with_inputs(|| {
            let rt = build_runtime();
            let storage: Arc<dyn Storage> =
                Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
            let clock = Arc::new(SimClock::new(10_000));
            let provider: Arc<dyn ModelProvider> = Arc::new(StreamingToolsBenchProvider::new());
            let harness = Harness::open(storage, clock, provider, HarnessSettings::default())
                .expect("open harness");
            let (ext, tool_execs, before_tool_calls) = BenchToolExtension::new();
            harness
                .register_extension(Arc::new(ext))
                .expect("register bench tool extension");
            let cid = rt.block_on(harness.root()).expect("ensure root");
            (rt, harness, cid, tool_execs, before_tool_calls)
        })
        .bench_values(|(rt, harness, cid, tool_execs, before_tool_calls)| {
            rt.block_on(async {
                let _outcome = harness
                    .submit(cid, input_draft("stream tools prompt"))
                    .await
                    .expect("submit stream tools");
                harness.run_until_idle().await.expect("run stream idle");
            });
            assert!(
                tool_execs.load(Ordering::SeqCst) >= 1,
                "expected real sys.tool execution in streaming tools bench"
            );
            assert!(
                before_tool_calls.load(Ordering::SeqCst) >= 1,
                "expected before_tool hook execution in streaming tools bench"
            );
            (rt, harness)
        });
}

#[divan::bench(args = [200, 800, 1_600], sample_count = 10, sample_size = 1)]
fn e2e_harness_streaming_real_cadence_disk_wal(
    bencher: divan::Bencher<'_, '_>,
    chunk_count: usize,
) {
    bencher
        .with_inputs(|| {
            let rt = build_runtime();
            let temp = TempSqliteDb::new("real-cadence");
            let storage: Arc<dyn Storage> =
                Arc::new(SqliteStorage::open_file(temp.path()).expect("open disk wal sqlite"));
            let clock = Arc::new(SimClock::new(10_000));
            let provider: Arc<dyn ModelProvider> = Arc::new(RealCadenceBenchProvider::new(
                Arc::clone(&clock),
                chunk_count,
            ));
            let settings = HarnessSettings {
                stream_persist_within_ms: 250,
                ..HarnessSettings::default()
            };
            let harness = Harness::open(storage, clock, provider, settings).expect("open harness");
            let cid = rt.block_on(harness.root()).expect("ensure root");
            (rt, harness, cid, temp)
        })
        .bench_values(|(rt, harness, cid, temp)| {
            rt.block_on(async {
                let _outcome = harness
                    .submit(cid, input_draft("real cadence stream prompt"))
                    .await
                    .expect("submit real cadence");
                harness.run_until_idle().await.expect("run cadence idle");
                harness.close().await.expect("close harness");
            });
            drop(harness);
            drop(rt);
            drop(temp);
        });
}

fn setup_terminal_tasks_session(terminal_count: usize) -> (Runtime, Session, TaskScheduler) {
    let rt = build_runtime();
    let sqlite = SqliteStorage::open_in_memory().expect("open in-memory sqlite");
    let cid = ROOT_CONVERSATION_ID;
    let mut writes = Vec::with_capacity(terminal_count.saturating_add(1));
    writes.push(StorageWrite::Conversation {
        value: ConversationRecord {
            id: cid,
            parent: None,
            owner: None,
            root_conversation_id: None,
        },
    });
    for i in 0..terminal_count {
        let tid = TaskId::new(u64::try_from(i.saturating_add(2)).expect("u64")).expect("tid");
        let envelope = TaskEnvelopeState::Terminal {
            outcome: TaskOutcome::Completed {
                result: json!({ "i": i }),
            },
        };
        let record = TaskRecord {
            id: tid,
            conversation_id: cid,
            kind: "bench.instant".to_owned(),
            version: 1,
            input: json!({}),
            envelope,
            memos: Arc::new(BTreeMap::new()),
            abort_reason: None,
            abandon_on_restart: false,
            owner_task_id: None,
            background: false,
            abort_requested: false,
            restarts: 0,
            started_at: Some(1_000),
            ended_at: Some(1_001),
        };
        writes.push(StorageWrite::Task { value: record });
    }
    let _outcome = sqlite
        .commit(&[writes.as_slice()], &mut |_, _| {})
        .expect("seed terminal tasks");

    let storage: Arc<dyn Storage> = Arc::new(sqlite);
    let clock = Arc::new(SimClock::new(10_000));
    let session = Session::open(
        storage,
        SessionOptions {
            clock,
            read_only: false,
            document_retention_ms: 0,
            default_persist_within_ms: 500,
        },
    )
    .expect("open session");
    let registry = TaskRegistry::new();
    let _gen = registry
        .register(Arc::new(InstantCompleteHandler))
        .expect("register handler");
    let scheduler = TaskScheduler::new(session.clone(), registry, SchedulerOptions::default());
    rt.block_on(async {
        scheduler.reconcile_on_open().await.expect("reconcile");
        let _tid = session
            .commit(CommitOptions::default(), move |tx| {
                tx.write(move |w| {
                    w.create_task(
                        "bench.instant",
                        1,
                        json!({}),
                        json!({}),
                        &TaskCreateOptions {
                            ownership: TaskOwnership::Conversation,
                            conversation_id: cid,
                            background: false,
                            abandon_on_restart: false,
                        },
                    )
                })
            })
            .await
            .expect("enqueue active task");
    });
    (rt, session, scheduler)
}

#[divan::bench(args = [1000], sample_count = 10, sample_size = 1)]
fn e2e_durable_terminal_tasks_bounded_step(bencher: divan::Bencher<'_, '_>, terminal_count: usize) {
    bencher
        .with_inputs(|| setup_terminal_tasks_session(terminal_count))
        .bench_values(|(rt, session, scheduler)| {
            rt.block_on(async {
                scheduler.run_until_idle().await.expect("step active task");
            });
            (rt, session, scheduler)
        });
}
