use pcode_delta::JsonValue;
use pcode_model::{
    AssistantContentBlock, AssistantStopReason, ModelCost, ModelProviderError, ModelStreamEvent,
    ModelStreamSink, ModelUsage,
};

use crate::error::classify_stream_error;
use crate::http::parse_tool_arguments;
use crate::pricing::ModelPricing;

pub(super) fn output_index(payload: &JsonValue) -> Option<usize> {
    payload
        .get("output_index")
        .and_then(JsonValue::as_u64)
        .and_then(|v| usize::try_from(v).ok())
}

pub(super) fn str_field<'a>(value: &'a JsonValue, key: &str) -> &'a str {
    value.get(key).and_then(JsonValue::as_str).unwrap_or("")
}

pub(super) fn u64_field(value: &JsonValue, key: &str) -> u64 {
    value.get(key).and_then(JsonValue::as_u64).unwrap_or(0)
}

pub(super) fn format_tool_call_id(item: &JsonValue) -> String {
    let call_id = str_field(item, "call_id");
    let item_id = str_field(item, "id");
    if !call_id.is_empty() && !item_id.is_empty() {
        format!("{call_id}|{item_id}")
    } else if !call_id.is_empty() {
        call_id.to_owned()
    } else {
        item_id.to_owned()
    }
}

pub(super) fn join_text_array(value: Option<&JsonValue>, field: &str) -> String {
    let Some(items) = value.and_then(JsonValue::as_array) else {
        return String::new();
    };
    let mut parts = Vec::new();
    for item in items {
        let text = str_field(item, field);
        if !text.is_empty() {
            parts.push(text);
        }
    }
    parts.join("\n\n")
}

pub(super) fn extract_message_item_text(item: &JsonValue) -> String {
    let Some(parts) = item.get("content").and_then(JsonValue::as_array) else {
        return String::new();
    };
    let mut out = String::new();
    for part in parts {
        let kind = str_field(part, "type");
        if kind == "output_text" {
            out.push_str(str_field(part, "text"));
        } else if kind == "refusal" {
            out.push_str(str_field(part, "refusal"));
        }
    }
    out
}

pub(super) fn extract_event_error(payload: &JsonValue, raw: &str) -> ModelProviderError {
    let nested = payload.get("error").unwrap_or(payload);
    let code = nested.get("code").and_then(JsonValue::as_str);
    let message = nested
        .get("message")
        .and_then(JsonValue::as_str)
        .unwrap_or(raw);
    classify_stream_error(message, code)
}

pub(super) fn parse_responses_usage(
    usage: &JsonValue,
    pricing: Option<ModelPricing>,
) -> ModelUsage {
    let raw_input = u64_field(usage, "input_tokens");
    let output_tokens = u64_field(usage, "output_tokens");
    let input_details = usage.get("input_tokens_details");
    let cached = input_details.map_or(0, |d| u64_field(d, "cached_tokens"));
    let cache_write = input_details.map_or(0, |d| u64_field(d, "cache_write_tokens"));
    let reasoning = usage
        .get("output_tokens_details")
        .and_then(|d| d.get("reasoning_tokens"))
        .and_then(JsonValue::as_u64);
    let input_tokens = raw_input.saturating_sub(cached).saturating_sub(cache_write);
    let raw_total = u64_field(usage, "total_tokens");
    let total_tokens = if raw_total > 0 {
        raw_total
    } else {
        input_tokens
            .saturating_add(cached)
            .saturating_add(cache_write)
            .saturating_add(output_tokens)
    };
    let mut mapped = ModelUsage {
        input_tokens,
        output_tokens,
        cache_read_tokens: cached,
        cache_write_tokens: cache_write,
        cache_write_1h_tokens: None,
        reasoning_tokens: reasoning,
        total_tokens,
        cost: ModelCost::default(),
    };
    if let Some(rates) = pricing {
        mapped.cost = rates.compute_cost(&mapped);
    }
    mapped
}

pub(super) fn map_response_status(
    status: Option<&str>,
    incomplete_reason: Option<&str>,
    has_tool_calls: bool,
) -> (AssistantStopReason, Option<String>) {
    match status {
        Some("completed") | None => {
            if has_tool_calls {
                (AssistantStopReason::ToolUse, None)
            } else {
                (AssistantStopReason::Stop, None)
            }
        }
        Some("incomplete") => {
            if incomplete_reason == Some("max_output_tokens") {
                (AssistantStopReason::Length, None)
            } else {
                let detail = incomplete_reason.map_or_else(
                    || "Response incomplete without a provider reason".to_owned(),
                    |reason| format!("Response incomplete: {reason}"),
                );
                (AssistantStopReason::Error, Some(detail))
            }
        }
        Some("failed" | "cancelled") => (
            AssistantStopReason::Error,
            Some(format!(
                "Response ended with status `{}`",
                status.unwrap_or("unknown")
            )),
        ),
        Some("in_progress" | "queued") => (AssistantStopReason::Stop, None),
        Some(other) => (
            AssistantStopReason::Error,
            Some(format!("unexpected response status `{other}`")),
        ),
    }
}

pub(super) async fn finish_thinking_item(
    content: &mut [AssistantContentBlock],
    content_index: usize,
    item: &JsonValue,
    sink: &ModelStreamSink,
) {
    let sig = serde_json::to_string(item).ok();
    if let Some(AssistantContentBlock::Thinking(block)) = content.get_mut(content_index) {
        let summary = join_text_array(item.get("summary"), "text");
        let content_text = join_text_array(item.get("content"), "text");
        if !summary.is_empty() {
            block.thinking = summary;
        } else if !content_text.is_empty() {
            block.thinking = content_text;
        }
        block.thinking_signature.clone_from(&sig);
    }
    if let Some(signature) = sig {
        sink(ModelStreamEvent::ThinkingSignature {
            content_index,
            signature,
        })
        .await;
    }
    sink(ModelStreamEvent::ThinkingEnd { content_index }).await;
}

pub(super) async fn finish_text_item(
    content: &mut [AssistantContentBlock],
    content_index: usize,
    item: &JsonValue,
    sink: &ModelStreamSink,
) {
    let id = str_field(item, "id");
    let text = extract_message_item_text(item);
    if let Some(AssistantContentBlock::Text(block)) = content.get_mut(content_index) {
        if !text.is_empty() {
            block.text = text;
        }
        if !id.is_empty() {
            block.text_signature = Some(id.to_owned());
        }
    }
    sink(ModelStreamEvent::TextEnd { content_index }).await;
}

pub(super) async fn finish_tool_item(
    content: &mut [AssistantContentBlock],
    content_index: usize,
    call_id: &str,
    name: &mut String,
    raw_arguments: &mut String,
    item: &JsonValue,
    sink: &ModelStreamSink,
) {
    let final_args = str_field(item, "arguments");
    if !final_args.is_empty() {
        final_args.clone_into(raw_arguments);
    }
    let item_name = str_field(item, "name");
    if name.is_empty() && !item_name.is_empty() {
        item_name.clone_into(name);
    }
    let (arguments, arguments_error) = parse_tool_arguments(raw_arguments);
    if let Some(AssistantContentBlock::ToolCall(block)) = content.get_mut(content_index) {
        block.name.clone_from(name);
        block.arguments = arguments;
        block.arguments_error = arguments_error;
    }
    sink(ModelStreamEvent::ToolCallEnd {
        content_index,
        id: call_id.to_owned(),
    })
    .await;
}
