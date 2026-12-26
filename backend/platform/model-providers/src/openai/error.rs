use pcode_delta::JsonValue;
use pcode_model::ModelProviderError;
use reqwest::StatusCode;

const MAX_ERROR_BODY_CHARS: usize = 512;
const MAX_RETRY_AFTER_CHARS: usize = 64;

pub(crate) fn classify_http_error(
    provider: &str,
    model_id: &str,
    status: StatusCode,
    retry_after: Option<&str>,
    body: &str,
) -> ModelProviderError {
    let message = extract_error_message(body);
    let detail = format_error_detail(status, retry_after, &message);

    match status.as_u16() {
        429 | 500 | 502 | 503 | 504 => ModelProviderError::retryable(detail),
        404 => ModelProviderError::ModelNotFound {
            provider: provider.to_owned(),
            model_id: model_id.to_owned(),
        },
        400 | 413 if is_context_overflow(&message, body) => {
            ModelProviderError::context_overflow(detail)
        }
        401 | 403 | 501 => ModelProviderError::fatal(detail),
        _ if status.is_server_error() => ModelProviderError::retryable(detail),
        _ => ModelProviderError::fatal(detail),
    }
}

pub(crate) fn classify_stream_error(message: &str, code: Option<&str>) -> ModelProviderError {
    let combined = match code {
        Some(c) => format!("{c}: {message}"),
        None => message.to_owned(),
    };
    if is_context_overflow(message, &combined) {
        return ModelProviderError::context_overflow(combined);
    }
    if code.is_some_and(|c| {
        matches!(
            c,
            "rate_limit_exceeded" | "server_error" | "service_unavailable" | "overloaded"
        )
    }) {
        return ModelProviderError::retryable(combined);
    }
    ModelProviderError::fatal(combined)
}

pub(crate) fn classify_transport_error(err: &reqwest::Error) -> ModelProviderError {
    let detail = err.to_string();
    if err.is_timeout() || err.is_connect() || err.is_request() || err.is_body() {
        ModelProviderError::retryable(detail)
    } else {
        ModelProviderError::fatal(detail)
    }
}

fn is_context_overflow(message: &str, raw_body: &str) -> bool {
    let msg_lower = message.to_ascii_lowercase();
    let body_lower = raw_body.to_ascii_lowercase();
    contains_overflow_marker(&msg_lower) || contains_overflow_marker(&body_lower)
}

fn contains_overflow_marker(text: &str) -> bool {
    text.contains("context_length_exceeded")
        || text.contains("maximum context length")
        || text.contains("too many tokens")
}

fn extract_error_message(body: &str) -> String {
    if let Ok(value) = serde_json::from_str::<JsonValue>(body)
        && let Some(err_obj) = value.get("error")
    {
        let code = err_obj.get("code").and_then(JsonValue::as_str);
        let msg = err_obj.get("message").and_then(JsonValue::as_str);
        match (code, msg) {
            (Some(c), Some(m)) => {
                return truncate_chars(&format!("{c}: {m}"), MAX_ERROR_BODY_CHARS);
            }
            (None, Some(m)) => return truncate_chars(m, MAX_ERROR_BODY_CHARS),
            (Some(c), None) => return truncate_chars(c, MAX_ERROR_BODY_CHARS),
            (None, None) => {}
        }
    }
    let trimmed = body.trim();
    if trimmed.is_empty() {
        "empty error response".to_owned()
    } else {
        truncate_chars(trimmed, MAX_ERROR_BODY_CHARS)
    }
}

fn format_error_detail(status: StatusCode, retry_after: Option<&str>, message: &str) -> String {
    let status_code = status.as_u16();
    match parse_retry_after(retry_after) {
        Some(hint) => format!("HTTP {status_code} (retry-after: {hint}): {message}"),
        None => format!("HTTP {status_code}: {message}"),
    }
}

fn parse_retry_after(header: Option<&str>) -> Option<String> {
    let trimmed = header?.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Ok(secs) = trimmed.parse::<u64>() {
        return Some(format!("{secs}s"));
    }
    Some(truncate_chars(trimmed, MAX_RETRY_AFTER_CHARS))
}

fn truncate_chars(input: &str, max_chars: usize) -> String {
    let mut out = String::new();
    for (idx, ch) in input.chars().enumerate() {
        if idx >= max_chars {
            out.push_str("...");
            break;
        }
        out.push(ch);
    }
    out
}
