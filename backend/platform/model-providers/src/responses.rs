mod parse;
mod request;
mod stream;

use std::sync::Arc;

use pcode_model::{
    BoxFuture, ModelCallOptions, ModelInfo, ModelProvider, ModelProviderError, ModelRequest,
    ModelResponse, ModelStreamSink,
};
use reqwest::Client;

use self::request::build_responses_payload;
use self::stream::ResponsesAccumulator;
use crate::config::{DEFAULT_OPENAI_RESPONSES_API, OpenAiConfig, OpenAiConfigError};
use crate::error::{classify_stream_error, classify_transport_error, extract_error_message};
use crate::http::{
    MAX_ERROR_BODY_BYTES, build_http_client, build_model_info, is_json_content_type,
    read_bounded_body, read_http_error, send_streaming_request,
};
use crate::sse::SseParser;

#[derive(Debug, Clone)]
pub struct OpenAiResponsesProvider {
    config: OpenAiConfig,
    client: Client,
}

impl OpenAiResponsesProvider {
    pub fn new(config: OpenAiConfig) -> Result<Self, OpenAiConfigError> {
        let client = build_http_client(&config)?;
        Ok(Self { config, client })
    }

    pub fn from_env() -> Result<Self, OpenAiConfigError> {
        let config = OpenAiConfig::from_env()?;
        Self::new(config)
    }

    #[must_use]
    pub const fn config(&self) -> &OpenAiConfig {
        &self.config
    }

    fn info_for(&self, model_id: &str) -> ModelInfo {
        build_model_info(&self.config, DEFAULT_OPENAI_RESPONSES_API, model_id)
    }

    async fn execute_streaming(
        &self,
        request: &ModelRequest,
        options: &ModelCallOptions,
        sink: ModelStreamSink,
    ) -> Result<ModelResponse, ModelProviderError> {
        if options.cancel.is_cancelled() {
            return Err(ModelProviderError::Cancelled);
        }

        let info = self.info_for(request.model.model_id());
        let compat = self.config.effective_compat(&info.model_id);
        let pricing = self.config.effective_pricing(&info.model_id);
        let initial_payload = build_responses_payload(request, &info, compat)?;

        let mut response = send_streaming_request(
            &self.client,
            &self.config,
            self.config.responses_url(),
            &info,
            request,
            options,
            initial_payload,
        )
        .await?;

        if !response.status().is_success() {
            return Err(read_http_error(&mut response, &info, "/responses", options).await?);
        }

        if is_json_content_type(response.headers()) {
            let body = read_bounded_body(&mut response, options, MAX_ERROR_BODY_BYTES).await?;
            let message = extract_error_message(&body);
            return Err(classify_stream_error(&message, None));
        }

        let mut parser = SseParser::default();
        let mut accumulator = ResponsesAccumulator::new(&info, pricing);

        loop {
            let next_chunk = tokio::select! {
                biased;
                () = options.cancel.cancelled() => return Err(ModelProviderError::Cancelled),
                res = response.chunk() => res.map_err(|err| classify_transport_error(&err))?,
            };
            let Some(chunk) = next_chunk else {
                break;
            };
            if chunk.is_empty() {
                continue;
            }
            let events = parser
                .push(&chunk)
                .map_err(|err| ModelProviderError::fatal(err.to_string()))?;
            for event in events {
                if event.is_done() {
                    return accumulator.finalize();
                }
                accumulator.ingest_event(&event, &sink).await?;
            }
        }

        if let Some(event) = parser
            .finish()
            .map_err(|err| ModelProviderError::fatal(err.to_string()))?
            && !event.is_done()
        {
            accumulator.ingest_event(&event, &sink).await?;
        }

        accumulator.finalize()
    }
}

impl ModelProvider for OpenAiResponsesProvider {
    fn model_info(&self, model_id: &str) -> Option<ModelInfo> {
        if model_id.trim().is_empty() {
            return None;
        }
        Some(self.info_for(model_id))
    }

    fn complete<'a>(
        &'a self,
        request: &'a ModelRequest,
        options: &'a ModelCallOptions,
    ) -> BoxFuture<'a, Result<ModelResponse, ModelProviderError>> {
        let noop_sink: ModelStreamSink = Arc::new(|_event| Box::pin(async {}));
        Box::pin(self.execute_streaming(request, options, noop_sink))
    }

    fn complete_streaming<'a>(
        &'a self,
        request: &'a ModelRequest,
        options: &'a ModelCallOptions,
        sink: ModelStreamSink,
    ) -> BoxFuture<'a, Result<ModelResponse, ModelProviderError>> {
        Box::pin(self.execute_streaming(request, options, sink))
    }
}
