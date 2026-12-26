use pcode_durable_engine::BoxFuture;
use pcode_harness_domain::{
    AssistantContentBlock, AssistantMessage, AssistantStopReason, ModelUsage,
};
use pcode_model::{
    ModelCallOptions, ModelInfo, ModelInputModality, ModelProvider, ModelProviderError,
    ModelRequest, ModelResponse, ModelStreamEvent, ModelStreamSink,
};

pub(super) struct StreamingToolsBenchProvider;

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
        let provider = request.model.provider().to_owned();
        let model = request.model.model_id().to_owned();
        Box::pin(async move {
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
            Ok(ModelResponse {
                message: AssistantMessage {
                    api: "bench-api".to_owned(),
                    provider,
                    model,
                    content: vec![AssistantContentBlock::text("tok ".repeat(1_000))],
                    usage: ModelUsage {
                        input_tokens: 12,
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
