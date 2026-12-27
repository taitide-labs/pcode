use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use pcode_backend_core::SimClock;
use pcode_delta::JsonObject;
use pcode_durable_engine::BoxFuture;
use pcode_extension::{
    BeforeToolDecision, ExtensionBundle, ExtensionError, ExtensionHooks, ExtensionMetadata,
    HookContext, ReplayPolicy, ToolControl, ToolDescriptor, ToolExecutionContext,
    ToolExecutionOutput, ToolHandler, ToolHookCall, ToolResultContentBlock,
};
use pcode_harness_domain::{
    AssistantContentBlock, AssistantMessage, AssistantStopReason, ModelUsage, ToolCallBlock,
};
use pcode_model::{
    ModelCallOptions, ModelInfo, ModelInputModality, ModelProvider, ModelProviderError,
    ModelRequest, ModelResponse, ModelStreamEvent, ModelStreamSink,
};
use serde_json::json;

const CHUNK_50_BYTES: &str = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLM\n";

static HARNESS_TEMP_DB_SEQ: AtomicU64 = AtomicU64::new(0);

pub(super) struct TempSqliteDb {
    path: PathBuf,
}

impl TempSqliteDb {
    pub(super) fn new(label: &str) -> Self {
        let seq = HARNESS_TEMP_DB_SEQ.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        let path =
            std::env::temp_dir().join(format!("pcode-harness-bench-{label}-{pid}-{seq}.sqlite"));
        let guard = Self { path };
        guard.remove_files();
        guard
    }

    pub(super) fn path(&self) -> &Path {
        &self.path
    }

    fn sidecar_path(&self, suffix: &str) -> PathBuf {
        let mut raw: OsString = self.path.as_os_str().to_owned();
        raw.push(suffix);
        PathBuf::from(raw)
    }

    fn remove_files(&self) {
        let candidates = [
            self.path.clone(),
            self.sidecar_path("-wal"),
            self.sidecar_path("-shm"),
        ];
        for candidate in candidates {
            let _res = std::fs::remove_file(candidate);
        }
    }
}

impl Drop for TempSqliteDb {
    fn drop(&mut self) {
        self.remove_files();
    }
}

pub(super) struct DirectBenchProvider;

impl ModelProvider for DirectBenchProvider {
    fn model_info(&self, model_id: &str) -> Option<ModelInfo> {
        Some(ModelInfo {
            api: "bench-api".to_owned(),
            provider: "fake".to_owned(),
            model_id: model_id.to_owned(),
            context_window: 10_000_000,
            max_output_tokens: 4_096,
            supports_reasoning: true,
            input_modalities: vec![ModelInputModality::Text],
        })
    }

    fn complete<'a>(
        &'a self,
        request: &'a ModelRequest,
        _options: &'a ModelCallOptions,
    ) -> BoxFuture<'a, Result<ModelResponse, ModelProviderError>> {
        let count = request.messages.len();
        let provider = request.model.provider().to_owned();
        let model = request.model.model_id().to_owned();
        Box::pin(async move {
            Ok(ModelResponse {
                message: AssistantMessage {
                    api: "bench-api".to_owned(),
                    provider,
                    model,
                    content: vec![AssistantContentBlock::text("bench reply")],
                    usage: ModelUsage {
                        input_tokens: u64::try_from(count).unwrap_or(0),
                        output_tokens: 6,
                        total_tokens: 18,
                        ..ModelUsage::default()
                    },
                    stop_reason: AssistantStopReason::Stop,
                    ..AssistantMessage::default()
                },
            })
        })
    }

    fn complete_streaming<'a>(
        &'a self,
        request: &'a ModelRequest,
        _options: &'a ModelCallOptions,
        sink: ModelStreamSink,
    ) -> BoxFuture<'a, Result<ModelResponse, ModelProviderError>> {
        let count = request.messages.len();
        let provider = request.model.provider().to_owned();
        let model = request.model.model_id().to_owned();
        Box::pin(async move {
            sink(ModelStreamEvent::TextDelta {
                content_index: 0,
                delta: "bench reply".to_owned(),
            })
            .await;
            sink(ModelStreamEvent::TextEnd { content_index: 0 }).await;
            Ok(ModelResponse {
                message: AssistantMessage {
                    api: "bench-api".to_owned(),
                    provider,
                    model,
                    content: vec![AssistantContentBlock::text("bench reply")],
                    usage: ModelUsage {
                        input_tokens: u64::try_from(count).unwrap_or(0),
                        output_tokens: 6,
                        total_tokens: 18,
                        ..ModelUsage::default()
                    },
                    stop_reason: AssistantStopReason::Stop,
                    ..AssistantMessage::default()
                },
            })
        })
    }
}

pub(super) struct StreamingToolsBenchProvider {
    turns: AtomicUsize,
}

impl StreamingToolsBenchProvider {
    pub(super) const fn new() -> Self {
        Self {
            turns: AtomicUsize::new(0),
        }
    }
}

impl ModelProvider for StreamingToolsBenchProvider {
    fn model_info(&self, model_id: &str) -> Option<ModelInfo> {
        Some(ModelInfo {
            api: "bench-api".to_owned(),
            provider: "fake".to_owned(),
            model_id: model_id.to_owned(),
            context_window: 10_000_000,
            max_output_tokens: 4_096,
            supports_reasoning: true,
            input_modalities: vec![ModelInputModality::Text],
        })
    }

    fn complete<'a>(
        &'a self,
        _request: &'a ModelRequest,
        _options: &'a ModelCallOptions,
    ) -> BoxFuture<'a, Result<ModelResponse, ModelProviderError>> {
        Box::pin(async move {
            Ok(ModelResponse {
                message: AssistantMessage {
                    content: vec![AssistantContentBlock::text("ok")],
                    stop_reason: AssistantStopReason::Stop,
                    ..AssistantMessage::default()
                },
            })
        })
    }

    fn complete_streaming<'a>(
        &'a self,
        request: &'a ModelRequest,
        _options: &'a ModelCallOptions,
        sink: ModelStreamSink,
    ) -> BoxFuture<'a, Result<ModelResponse, ModelProviderError>> {
        let turn = self.turns.fetch_add(1, Ordering::SeqCst);
        let provider = request.model.provider().to_owned();
        let model = request.model.model_id().to_owned();
        Box::pin(async move {
            if turn == 0 {
                stream_turn_with_tool_call(&sink, provider, model).await
            } else {
                sink(ModelStreamEvent::TextDelta {
                    content_index: 0,
                    delta: "tool completed".to_owned(),
                })
                .await;
                sink(ModelStreamEvent::TextEnd { content_index: 0 }).await;
                Ok(ModelResponse {
                    message: AssistantMessage {
                        api: "bench-api".to_owned(),
                        provider,
                        model,
                        content: vec![AssistantContentBlock::text("tool completed")],
                        usage: ModelUsage {
                            input_tokens: 20,
                            output_tokens: 4,
                            total_tokens: 24,
                            ..ModelUsage::default()
                        },
                        stop_reason: AssistantStopReason::Stop,
                        ..AssistantMessage::default()
                    },
                })
            }
        })
    }
}

async fn stream_turn_with_tool_call(
    sink: &ModelStreamSink,
    provider: String,
    model: String,
) -> Result<ModelResponse, ModelProviderError> {
    for _ in 0..1_000 {
        sink(ModelStreamEvent::TextDelta {
            content_index: 0,
            delta: "tok ".to_owned(),
        })
        .await;
    }
    sink(ModelStreamEvent::TextEnd { content_index: 0 }).await;
    sink(ModelStreamEvent::ToolCallStart {
        content_index: 1,
        id: "call_1".to_owned(),
        name: "write_file".to_owned(),
    })
    .await;
    let tool_chunks = [
        "{\"path\":\"src/",
        "main.rs\",\"me",
        "ta\":{\"lang\":",
        "\"rust\",\"nest",
        "ed\":{\"a\":1,\"",
        "b\":2,\"c\":\"he",
        "llo world\"}}}",
    ];
    for chunk in tool_chunks {
        sink(ModelStreamEvent::ToolCallDelta {
            content_index: 1,
            id: "call_1".to_owned(),
            arguments_delta: chunk.to_owned(),
        })
        .await;
    }
    sink(ModelStreamEvent::ToolCallEnd {
        content_index: 1,
        id: "call_1".to_owned(),
    })
    .await;
    let args_val = json!({
        "path": "src/main.rs",
        "meta": {
            "lang": "rust",
            "nested": { "a": 1, "b": 2, "c": "hello world" }
        }
    });
    let arguments: JsonObject = args_val
        .as_object()
        .cloned()
        .ok_or_else(|| ModelProviderError::fatal("expected object arguments"))?;
    Ok(ModelResponse {
        message: AssistantMessage {
            api: "bench-api".to_owned(),
            provider,
            model,
            content: vec![
                AssistantContentBlock::text("tok ".repeat(1_000)),
                AssistantContentBlock::ToolCall(ToolCallBlock {
                    id: "call_1".to_owned(),
                    name: "write_file".to_owned(),
                    arguments,
                    arguments_error: None,
                    thought_signature: None,
                    namespace: None,
                }),
            ],
            usage: ModelUsage {
                input_tokens: 12,
                output_tokens: 6,
                total_tokens: 18,
                ..ModelUsage::default()
            },
            stop_reason: AssistantStopReason::ToolUse,
            ..AssistantMessage::default()
        },
    })
}

pub(super) struct BenchToolExtension {
    tool_execs: Arc<AtomicUsize>,
    before_tool_calls: Arc<AtomicUsize>,
}

impl BenchToolExtension {
    pub(super) fn new() -> (Self, Arc<AtomicUsize>, Arc<AtomicUsize>) {
        let tool_execs = Arc::new(AtomicUsize::new(0));
        let before_tool_calls = Arc::new(AtomicUsize::new(0));
        (
            Self {
                tool_execs: Arc::clone(&tool_execs),
                before_tool_calls: Arc::clone(&before_tool_calls),
            },
            tool_execs,
            before_tool_calls,
        )
    }
}

struct BenchWriteFileTool {
    tool_execs: Arc<AtomicUsize>,
}

impl ToolHandler for BenchWriteFileTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "write_file".to_owned(),
            description: "Bench write_file tool with schema validation".to_owned(),
            parameters_schema: json!({
                "type": "object",
                "required": ["path", "meta"],
                "properties": {
                    "path": { "type": "string" },
                    "meta": {
                        "type": "object",
                        "required": ["lang", "nested"],
                        "properties": {
                            "lang": { "type": "string" },
                            "nested": {
                                "type": "object",
                                "required": ["a", "b", "c"],
                                "properties": {
                                    "a": { "type": "integer" },
                                    "b": { "type": "integer" },
                                    "c": { "type": "string" }
                                }
                            }
                        }
                    }
                }
            }),
            replay_policy: ReplayPolicy::Safe,
            ..ToolDescriptor::default()
        }
    }

    fn execute<'a>(
        &'a self,
        arguments: &'a JsonObject,
        _ctx: &'a ToolExecutionContext<'a>,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        let execs = Arc::clone(&self.tool_execs);
        let path = arguments
            .get("path")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("")
            .to_owned();
        Box::pin(async move {
            let _prev = execs.fetch_add(1, Ordering::SeqCst);
            Ok(ToolExecutionOutput::Result {
                output: Some(vec![ToolResultContentBlock::text(format!("wrote {path}"))]),
                structured_output: None,
                details: None,
                diagnostics: Vec::new(),
                usage: None,
                is_error: false,
                control: ToolControl::default(),
            })
        })
    }
}

struct BenchBeforeToolHook {
    before_tool_calls: Arc<AtomicUsize>,
}

impl ExtensionHooks for BenchBeforeToolHook {
    fn before_tool<'a>(
        &'a self,
        _call: &'a ToolHookCall,
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<BeforeToolDecision, ExtensionError>> {
        let calls = Arc::clone(&self.before_tool_calls);
        Box::pin(async move {
            let _prev = calls.fetch_add(1, Ordering::SeqCst);
            Ok(BeforeToolDecision::Allow { arguments: None })
        })
    }
}

impl ExtensionBundle for BenchToolExtension {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: "bench-tools".to_owned(),
            version: 1,
            mandatory: false,
        }
    }

    fn tools(&self) -> Vec<Arc<dyn ToolHandler>> {
        vec![Arc::new(BenchWriteFileTool {
            tool_execs: Arc::clone(&self.tool_execs),
        })]
    }

    fn hooks(&self) -> Option<Arc<dyn ExtensionHooks>> {
        Some(Arc::new(BenchBeforeToolHook {
            before_tool_calls: Arc::clone(&self.before_tool_calls),
        }))
    }
}

pub(super) struct RealCadenceBenchProvider {
    clock: Arc<SimClock>,
    chunk_count: usize,
}

impl RealCadenceBenchProvider {
    pub(super) const fn new(clock: Arc<SimClock>, chunk_count: usize) -> Self {
        Self { clock, chunk_count }
    }
}

impl ModelProvider for RealCadenceBenchProvider {
    fn model_info(&self, model_id: &str) -> Option<ModelInfo> {
        Some(ModelInfo {
            api: "bench-api".to_owned(),
            provider: "fake".to_owned(),
            model_id: model_id.to_owned(),
            context_window: 10_000_000,
            max_output_tokens: 4_096,
            supports_reasoning: true,
            input_modalities: vec![ModelInputModality::Text],
        })
    }

    fn complete<'a>(
        &'a self,
        _request: &'a ModelRequest,
        _options: &'a ModelCallOptions,
    ) -> BoxFuture<'a, Result<ModelResponse, ModelProviderError>> {
        Box::pin(async move {
            Ok(ModelResponse {
                message: AssistantMessage {
                    content: vec![AssistantContentBlock::text("ok")],
                    stop_reason: AssistantStopReason::Stop,
                    ..AssistantMessage::default()
                },
            })
        })
    }

    fn complete_streaming<'a>(
        &'a self,
        request: &'a ModelRequest,
        _options: &'a ModelCallOptions,
        sink: ModelStreamSink,
    ) -> BoxFuture<'a, Result<ModelResponse, ModelProviderError>> {
        let clock = Arc::clone(&self.clock);
        let chunk_count = self.chunk_count;
        let provider = request.model.provider().to_owned();
        let model = request.model.model_id().to_owned();
        Box::pin(async move {
            for idx in 0..chunk_count {
                let _now = clock.advance_ms(2);
                sink(ModelStreamEvent::TextDelta {
                    content_index: 0,
                    delta: CHUNK_50_BYTES.to_owned(),
                })
                .await;
                if idx % 16 == 15 {
                    tokio::task::yield_now().await;
                }
            }
            let _now = clock.advance_ms(2);
            sink(ModelStreamEvent::TextEnd { content_index: 0 }).await;
            Ok(ModelResponse {
                message: AssistantMessage {
                    api: "bench-api".to_owned(),
                    provider,
                    model,
                    content: vec![AssistantContentBlock::text(
                        CHUNK_50_BYTES.repeat(chunk_count),
                    )],
                    usage: ModelUsage {
                        input_tokens: 16,
                        output_tokens: u64::try_from(chunk_count).unwrap_or(0),
                        total_tokens: 16_u64
                            .saturating_add(u64::try_from(chunk_count).unwrap_or(0)),
                        ..ModelUsage::default()
                    },
                    stop_reason: AssistantStopReason::Stop,
                    ..AssistantMessage::default()
                },
            })
        })
    }
}
