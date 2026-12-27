use pcode_delta::JsonValue;
use pcode_model::{ModelCallOptions, ModelInfo, ModelProviderError, ModelRequest, SystemMessage};
use reqwest::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue};
use reqwest::redirect::Policy;
use reqwest::{Client, RequestBuilder, Response, Url};

use crate::config::{OpenAiConfig, OpenAiConfigError};
use crate::error::{classify_http_error, classify_transport_error};

pub(crate) const MAX_ERROR_BODY_BYTES: usize = 64 * 1024;
pub(crate) const PROMPT_CACHE_KEY_MAX_CHARS: usize = 64;

pub(crate) fn build_http_client(config: &OpenAiConfig) -> Result<Client, OpenAiConfigError> {
    Client::builder()
        .redirect(Policy::none())
        .connect_timeout(config.connect_timeout())
        .read_timeout(config.request_timeout())
        .build()
        .map_err(|err| OpenAiConfigError::ClientBuild {
            detail: err.to_string(),
        })
}

pub(crate) fn build_model_info(config: &OpenAiConfig, api: &str, model_id: &str) -> ModelInfo {
    ModelInfo {
        api: api.to_owned(),
        provider: config.default_model().provider().to_owned(),
        model_id: model_id.to_owned(),
        context_window: config.context_window(),
        max_output_tokens: config.max_output_tokens(),
        supports_reasoning: config.supports_reasoning(),
        input_modalities: config.input_modalities().to_vec(),
    }
}

pub(crate) async fn send_streaming_request(
    client: &Client,
    config: &OpenAiConfig,
    url: Url,
    info: &ModelInfo,
    request: &ModelRequest,
    options: &ModelCallOptions,
    initial_payload: JsonValue,
) -> Result<Response, ModelProviderError> {
    let final_payload = match options.on_payload {
        Some(ref hook) => tokio::select! {
            biased;
            () = options.cancel.cancelled() => return Err(ModelProviderError::Cancelled),
            res = hook(info, initial_payload) => res?,
        },
        None => initial_payload,
    };

    let body_bytes = serde_json::to_vec(&final_payload).map_err(|err| {
        ModelProviderError::fatal(format!("failed to serialize OpenAI request payload: {err}"))
    })?;

    let mut builder = client
        .post(url)
        .header(CONTENT_TYPE, "application/json")
        .header(ACCEPT, "text/event-stream")
        .body(body_bytes);

    builder = apply_request_headers(builder, request)?;

    if let Some(api_key) = config.api_key() {
        let bearer = format!("Bearer {api_key}");
        let auth_value = HeaderValue::from_str(&bearer).map_err(|err| {
            ModelProviderError::fatal(format!("invalid API key header value: {err}"))
        })?;
        builder = builder.header(AUTHORIZATION, auth_value);
    }

    tokio::select! {
        biased;
        () = options.cancel.cancelled() => Err(ModelProviderError::Cancelled),
        res = builder.send() => res.map_err(|err| classify_transport_error(&err)),
    }
}

pub(crate) async fn read_http_error(
    response: &mut Response,
    info: &ModelInfo,
    endpoint_label: &str,
    options: &ModelCallOptions,
) -> Result<ModelProviderError, ModelProviderError> {
    let status = response.status();
    let retry_after = response
        .headers()
        .get(reqwest::header::RETRY_AFTER)
        .and_then(|val| val.to_str().ok())
        .map(str::to_owned);
    let error_body = read_bounded_body(response, options, MAX_ERROR_BODY_BYTES).await?;
    Ok(classify_http_error(
        &info.provider,
        &info.model_id,
        endpoint_label,
        status,
        retry_after.as_deref(),
        &error_body,
    ))
}

pub(crate) async fn read_bounded_body(
    response: &mut Response,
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

pub(crate) fn is_json_content_type(headers: &HeaderMap) -> bool {
    headers
        .get(CONTENT_TYPE)
        .and_then(|val| val.to_str().ok())
        .is_some_and(|raw| raw.to_ascii_lowercase().contains("application/json"))
}

pub(crate) fn apply_request_headers(
    mut builder: RequestBuilder,
    request: &ModelRequest,
) -> Result<RequestBuilder, ModelProviderError> {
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

pub(crate) fn clamp_prompt_cache_key(key: &str) -> String {
    if key.chars().count() <= PROMPT_CACHE_KEY_MAX_CHARS {
        return key.to_owned();
    }
    key.chars().take(PROMPT_CACHE_KEY_MAX_CHARS).collect()
}

pub(crate) fn render_system_text(system: &SystemMessage) -> String {
    let mut parts = Vec::new();
    if !system.content.is_empty() {
        parts.push(system.content.clone());
    }
    for (key, value) in &system.sections {
        match value.as_deref() {
            Some(text) if !text.is_empty() => parts.push(text.to_owned()),
            Some(_) => {}
            None => parts.push(format!("Removed system prompt section \"{key}\".")),
        }
    }
    parts.join("\n\n")
}

pub(crate) fn parse_finite_temperature(
    temperature: f64,
) -> Result<serde_json::Number, ModelProviderError> {
    serde_json::Number::from_f64(temperature).ok_or_else(|| {
        ModelProviderError::fatal(format!(
            "invalid non-finite temperature value: {temperature}"
        ))
    })
}

pub(crate) fn parse_tool_arguments(raw: &str) -> (pcode_delta::JsonObject, Option<String>) {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return (pcode_delta::JsonObject::new(), None);
    }
    match serde_json::from_str::<JsonValue>(trimmed) {
        Ok(JsonValue::Object(obj)) => (obj, None),
        Ok(other) => (
            pcode_delta::JsonObject::new(),
            Some(format!(
                "expected JSON object for tool arguments, got {other}"
            )),
        ),
        Err(err) => (
            pcode_delta::JsonObject::new(),
            Some(format!("malformed tool arguments JSON: {err}")),
        ),
    }
}
