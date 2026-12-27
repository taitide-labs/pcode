use pcode_delta::JsonValue;
use pcode_model::{AssistantStopReason, ModelProviderError, ModelUsage};
use reqwest::StatusCode;

const MAX_ERROR_BODY_CHARS: usize = 512;
const MAX_RETRY_AFTER_CHARS: usize = 64;

const OVERFLOW_SUBSTRINGS: &[&str] = &[
    "prompt is too long",
    "prompt too long",
    "prompt exceeds max length",
    "input is too long for requested model",
    "input is too long",
    "exceeds the context window",
    "context window exceeded",
    "context window exceeds limit",
    "exceeds the model's maximum context length",
    "exceeds model's maximum context length",
    "exceeds maximum context length",
    "maximum context length is",
    "exceeds the maximum number of tokens",
    "exceeds maximum allowed input length",
    "exceeds the maximum allowed input length",
    "input token count",
    "maximum prompt length is",
    "reduce the length of the messages",
    "exceeds the limit of",
    "exceeds the available context size",
    "greater than the context length",
    "exceeded model token limit",
    "model_context_window_exceeded",
    "range of input length should be",
    "context_length_exceeded",
    "context length exceeded",
    "too many tokens",
    "token limit exceeded",
    "is longer than the model's context length",
    "too large for model with",
    "configured context size is",
    "exceeded max context length",
];

const NON_OVERFLOW_SUBSTRINGS: &[&str] = &[
    "throttling error:",
    "throttlingexception",
    "service unavailable:",
    "rate limit",
    "rate_limit",
    "too many requests",
    "too many tokens per minute",
    "tokens per minute",
    "please wait before trying again",
];

const NON_RETRYABLE_LIMIT_SUBSTRINGS: &[&str] = &[
    "insufficient_quota",
    "billing_hard_limit",
    "exceeded your current quota",
    "quota exceeded",
    "credit balance is too low",
    "out of budget",
    "gousagelimiterror",
    "freeusagelimiterror",
    "monthly usage limit reached",
    "available balance",
    "billing",
    "subscription_sharing_usage_limit_exceeded",
    "subscription_sharing_workplace_individual_usage_limit_exceeded",
    "monthly google ai ultra allowance reached",
    "is not available on the google ai ultra plan",
];

const RETRYABLE_STREAM_SUBSTRINGS: &[&str] = &[
    "rate_limit",
    "rate limit",
    "too many requests",
    "overloaded",
    "server_busy",
    "server_error",
    "internal_error",
    "service_unavailable",
    "temporarily unavailable",
    "model is at capacity",
    "slow_down",
    "rate increased too quickly",
    "upstream_error",
    "upstream request failed",
    "upstream_request_failed",
    "upstream_stream_read_error",
    "unable to forward upstream",
    "stream was interrupted",
    "stream disconnected before completion",
    "ended before",
    "ended without",
    "ended the response before it was complete",
    "connection reset",
    "connection closed",
    "connection error",
    "timeout",
    "timed out",
    "network_error",
    "please retry your request",
    "try your request again",
    "you can retry your request",
    "resourceexhausted",
    "subscription_sharing_usage_unavailable",
    "subscription_sharing_user_unavailable",
    "\"type\":\"api_error\"",
    "\"type\": \"api_error\"",
];

pub(crate) fn classify_http_error(
    provider: &str,
    model_id: &str,
    endpoint_label: &str,
    status: StatusCode,
    retry_after: Option<&str>,
    body: &str,
) -> ModelProviderError {
    let message = extract_error_message(body);
    let detail = format_error_detail(status, retry_after, &message);

    match status.as_u16() {
        413 => {
            if is_non_overflow(&message) || is_non_overflow(body) {
                ModelProviderError::retryable(detail)
            } else {
                ModelProviderError::context_overflow(detail)
            }
        }
        429 => {
            if is_non_retryable_limit(&message, body) {
                ModelProviderError::fatal(detail)
            } else {
                ModelProviderError::retryable(detail)
            }
        }
        404 => {
            if is_model_not_found_body(&message, body) {
                ModelProviderError::ModelNotFound {
                    provider: provider.to_owned(),
                    model_id: model_id.to_owned(),
                }
            } else {
                ModelProviderError::fatal(format!(
                    "{detail} (endpoint: {endpoint_label} returned HTTP 404)"
                ))
            }
        }
        400 if is_context_overflow(&message, body) => ModelProviderError::context_overflow(detail),
        401 | 403 | 501 => ModelProviderError::fatal(detail),
        500 | 502 | 503 | 504 | 520 | 524 | 525 => ModelProviderError::retryable(detail),
        _ if status.is_server_error() => ModelProviderError::retryable(detail),
        _ => ModelProviderError::fatal(detail),
    }
}

pub(crate) fn classify_stream_error(message: &str, code: Option<&str>) -> ModelProviderError {
    let combined = match code {
        Some(c) if !c.is_empty() => format!("{c}: {message}"),
        _ => message.to_owned(),
    };
    if is_context_overflow(message, &combined) {
        return ModelProviderError::context_overflow(combined);
    }
    if is_non_retryable_limit(message, &combined) {
        return ModelProviderError::fatal(combined);
    }
    if is_retryable_stream_error(code, &combined) {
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

pub(crate) fn is_silent_overflow(
    usage: &ModelUsage,
    context_window: usize,
    stop_reason: AssistantStopReason,
) -> bool {
    let Ok(window) = u64::try_from(context_window) else {
        return false;
    };
    if window == 0 {
        return false;
    }
    let prompt_tokens = usage.input_tokens.saturating_add(usage.cache_read_tokens);
    if stop_reason == AssistantStopReason::Stop && prompt_tokens > window {
        return true;
    }
    if stop_reason == AssistantStopReason::Length && usage.output_tokens == 0 {
        let lhs = u128::from(prompt_tokens).saturating_mul(100);
        let rhs = u128::from(window).saturating_mul(99);
        return lhs >= rhs;
    }
    false
}

pub(crate) fn is_context_overflow(message: &str, raw_body: &str) -> bool {
    let msg_lower = message.to_ascii_lowercase();
    let body_lower = raw_body.to_ascii_lowercase();
    if contains_any(&msg_lower, NON_OVERFLOW_SUBSTRINGS)
        || contains_any(&body_lower, NON_OVERFLOW_SUBSTRINGS)
    {
        return false;
    }
    matches_overflow_text(&msg_lower) || matches_overflow_text(&body_lower)
}

fn is_non_overflow(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    contains_any(&lower, NON_OVERFLOW_SUBSTRINGS)
}

fn matches_overflow_text(lower: &str) -> bool {
    if contains_any(lower, OVERFLOW_SUBSTRINGS) {
        return true;
    }
    if has_identifier_bounded_token(lower, "request_too_large") {
        return true;
    }
    contains_decoded_body_bytes_overflow(lower)
}

fn contains_decoded_body_bytes_overflow(lower: &str) -> bool {
    if let Some(rest) = lower.split_once("decoded body exceeds ").map(|(_, r)| r) {
        let digits_len = rest.bytes().take_while(u8::is_ascii_digit).count();
        if digits_len > 0
            && rest
                .get(digits_len..)
                .is_some_and(|t| t.starts_with(" bytes"))
        {
            return true;
        }
    }
    false
}

fn has_identifier_bounded_token(lower: &str, token: &str) -> bool {
    let mut offset = 0_usize;
    while let Some(haystack) = lower.get(offset..) {
        let Some(pos) = haystack.find(token) else {
            break;
        };
        let abs_start = offset.saturating_add(pos);
        let abs_end = abs_start.saturating_add(token.len());
        let before_ok = abs_start == 0
            || lower
                .as_bytes()
                .get(abs_start.saturating_sub(1))
                .is_none_or(|&b| !(b.is_ascii_alphanumeric() || b == b'_'));
        let after_ok = lower
            .as_bytes()
            .get(abs_end)
            .is_none_or(|&b| !(b.is_ascii_alphanumeric() || b == b'_'));
        if before_ok && after_ok {
            return true;
        }
        offset = abs_start.saturating_add(1);
    }
    false
}

fn is_non_retryable_limit(message: &str, raw_body: &str) -> bool {
    let msg_lower = message.to_ascii_lowercase();
    let body_lower = raw_body.to_ascii_lowercase();
    contains_any(&msg_lower, NON_RETRYABLE_LIMIT_SUBSTRINGS)
        || contains_any(&body_lower, NON_RETRYABLE_LIMIT_SUBSTRINGS)
        || has_zhipu_1308_code(&body_lower)
}

fn has_zhipu_1308_code(lower: &str) -> bool {
    for pattern in [
        "\"code\":\"1308",
        "\"code\": \"1308",
        "\"code\":1308",
        "\"code\": 1308",
    ] {
        if let Some((_, rest)) = lower.split_once(pattern)
            && rest.bytes().next().is_none_or(|b| !b.is_ascii_digit())
        {
            return true;
        }
    }
    false
}

fn is_retryable_stream_error(code: Option<&str>, combined: &str) -> bool {
    if code.is_some_and(|c| {
        let lower = c.to_ascii_lowercase();
        matches!(
            lower.as_str(),
            "rate_limit_exceeded"
                | "server_error"
                | "service_unavailable"
                | "overloaded"
                | "slow_down"
                | "upstream_error"
                | "upstream_request_failed"
                | "upstream_stream_read_error"
                | "api_error"
                | "network_error"
                | "internal_error"
        )
    }) {
        return true;
    }
    let lower = combined.to_ascii_lowercase();
    contains_any(&lower, RETRYABLE_STREAM_SUBSTRINGS)
}

fn is_model_not_found_body(message: &str, raw_body: &str) -> bool {
    let lower = format!("{message} {raw_body}").to_ascii_lowercase();
    if lower.contains("model_not_found") || lower.contains("does not exist") {
        return true;
    }
    if lower.contains("model")
        && (lower.contains("not found")
            || lower.contains("unknown")
            || lower.contains("missing")
            || lower.contains("not available"))
    {
        return true;
    }
    false
}

fn contains_any(lower: &str, needles: &[&str]) -> bool {
    needles.iter().any(|needle| lower.contains(needle))
}

pub(crate) fn extract_error_message(body: &str) -> String {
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
