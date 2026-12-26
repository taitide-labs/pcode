mod error;
mod request;
mod stream;

use std::sync::Arc;

use pcode_model::{
    BoxFuture, ModelCallOptions, ModelInfo, ModelProvider, ModelProviderError, ModelRequest,
    ModelResponse, ModelStreamSink,
};
use reqwest::Client;
use reqwest::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE, HeaderName, HeaderValue, RETRY_AFTER};
use reqwest::redirect::Policy;

use self::error::{classify_http_error, classify_transport_error};
use self::request::build_chat_completions_payload;
use self::stream::StreamAccumulator;
use crate::config::{DEFAULT_OPENAI_API, OpenAiConfig, OpenAiConfigError};
use crate::sse::SseParser;

const MAX_ERROR_BODY_BYTES: usize = 64 * 1024;

#[derive(Debug, Clone)]
pub struct OpenAiChatCompletionsProvider {
    config: OpenAiConfig,
    client: Client,
}

impl OpenAiChatCompletionsProvider {
    pub fn new(config: OpenAiConfig) -> Result<Self, OpenAiConfigError> {
        let client = Client::builder()
            .redirect(Policy::none())
            .connect_timeout(config.connect_timeout())
            .read_timeout(config.request_timeout())
            .build()
            .map_err(|err| OpenAiConfigError::ClientBuild {
                detail: err.to_string(),
            })?;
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

    fn build_model_info(&self, model_id: &str) -> ModelInfo {
        ModelInfo {
            api: DEFAULT_OPENAI_API.to_owned(),
            provider: self.config.default_model().provider().to_owned(),
            model_id: model_id.to_owned(),
            context_window: self.config.context_window(),
            max_output_tokens: self.config.max_output_tokens(),
            supports_reasoning: self.config.supports_reasoning(),
            input_modalities: self.config.input_modalities().to_vec(),
        }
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

        let info = self.build_model_info(request.model.model_id());
        let initial_payload = build_chat_completions_payload(request)?;

        let final_payload = match options.on_payload {
            Some(ref hook) => tokio::select! {
                biased;
                () = options.cancel.cancelled() => return Err(ModelProviderError::Cancelled),
                res = hook(&info, initial_payload) => res?,
            },
            None => initial_payload,
        };

        let body_bytes = serde_json::to_vec(&final_payload).map_err(|err| {
            ModelProviderError::fatal(format!("failed to serialize OpenAI request payload: {err}"))
        })?;

        let mut builder = self
            .client
            .post(self.config.chat_completions_url())
            .header(CONTENT_TYPE, "application/json")
            .header(ACCEPT, "text/event-stream")
            .body(body_bytes);

        builder = apply_request_headers(builder, request)?;

        if let Some(api_key) = self.config.api_key() {
            let bearer = format!("Bearer {api_key}");
            let auth_value = HeaderValue::from_str(&bearer).map_err(|err| {
                ModelProviderError::fatal(format!("invalid API key header value: {err}"))
            })?;
            builder = builder.header(AUTHORIZATION, auth_value);
        }

        let mut response = tokio::select! {
            biased;
            () = options.cancel.cancelled() => return Err(ModelProviderError::Cancelled),
            res = builder.send() => res.map_err(|err| classify_transport_error(&err))?,
        };

        let status = response.status();
        if !status.is_success() {
            let retry_after = response
                .headers()
                .get(RETRY_AFTER)
                .and_then(|val| val.to_str().ok())
                .map(str::to_owned);
            let error_body =
                read_bounded_body(&mut response, options, MAX_ERROR_BODY_BYTES).await?;
            return Err(classify_http_error(
                &info.provider,
                &info.model_id,
                status,
                retry_after.as_deref(),
                &error_body,
            ));
        }

        let mut parser = SseParser::default();
        let mut accumulator = StreamAccumulator::new(&info);
        let mut done = false;

        while !done {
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
                    accumulator.mark_done();
                    done = true;
                    break;
                }
                accumulator.ingest_data(&event.data, &sink).await?;
            }
        }

        if !done
            && let Some(event) = parser
                .finish()
                .map_err(|err| ModelProviderError::fatal(err.to_string()))?
        {
            if event.is_done() {
                accumulator.mark_done();
            } else {
                accumulator.ingest_data(&event.data, &sink).await?;
            }
        }

        accumulator.finalize(&sink).await
    }
}

impl ModelProvider for OpenAiChatCompletionsProvider {
    fn model_info(&self, model_id: &str) -> Option<ModelInfo> {
        if model_id.trim().is_empty() {
            return None;
        }
        Some(self.build_model_info(model_id))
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

fn apply_request_headers(
    mut builder: reqwest::RequestBuilder,
    request: &ModelRequest,
) -> Result<reqwest::RequestBuilder, ModelProviderError> {
    for (name, maybe_value) in &request.headers {
        let lower = name.to_ascii_lowercase();
        if matches!(
            lower.as_str(),
            "authorization" | "host" | "content-length" | "transfer-encoding"
        ) {
            continue;
        }
        let header_name = HeaderName::from_bytes(name.as_bytes()).map_err(|err| {
            ModelProviderError::fatal(format!("invalid request header name `{name}`: {err}"))
        })?;
        if let Some(value) = maybe_value {
            let header_value = HeaderValue::from_str(value).map_err(|err| {
                ModelProviderError::fatal(format!(
                    "invalid request header value for `{name}`: {err}"
                ))
            })?;
            builder = builder.header(header_name, header_value);
        }
    }
    Ok(builder)
}

async fn read_bounded_body(
    response: &mut reqwest::Response,
    options: &ModelCallOptions,
    max_bytes: usize,
) -> Result<String, ModelProviderError> {
    let mut buf = Vec::new();
    while buf.len() < max_bytes {
        let next_chunk = tokio::select! {
            biased;
            () = options.cancel.cancelled() => return Err(ModelProviderError::Cancelled),
            res = response.chunk() => res.map_err(|err| classify_transport_error(&err))?,
        };
        let Some(chunk) = next_chunk else {
            break;
        };
        let remaining = max_bytes.saturating_sub(buf.len());
        let take = chunk.len().min(remaining);
        if let Some(slice) = chunk.get(..take) {
            buf.extend_from_slice(slice);
        }
        if chunk.len() >= remaining {
            break;
        }
    }
    Ok(String::from_utf8_lossy(&buf).into_owned())
}
