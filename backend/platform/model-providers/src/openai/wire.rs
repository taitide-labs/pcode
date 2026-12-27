use pcode_model::{AssistantStopReason, ModelCost, ModelProviderError, ModelUsage};
use serde::{Deserialize, Deserializer};

use crate::error::classify_stream_error;
use crate::pricing::ModelPricing;

fn null_as_default<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Default + Deserialize<'de>,
{
    Ok(Option::<T>::deserialize(deserializer)?.unwrap_or_default())
}

#[derive(Debug, Deserialize)]
pub(super) struct WireChunk {
    #[serde(default)]
    pub(super) model: Option<String>,
    #[serde(default, deserialize_with = "null_as_default")]
    pub(super) choices: Vec<WireChoice>,
    #[serde(default)]
    pub(super) usage: Option<WireUsage>,
    #[serde(default)]
    pub(super) error: Option<WireError>,
}

#[derive(Debug, Deserialize)]
pub(super) struct WireError {
    #[serde(default)]
    pub(super) message: Option<String>,
    #[serde(default)]
    pub(super) code: Option<String>,
}

#[derive(Debug, Deserialize)]
pub(super) struct WireChoice {
    #[serde(default)]
    pub(super) delta: Option<WireDelta>,
    #[serde(default)]
    pub(super) finish_reason: Option<String>,
    #[serde(default)]
    pub(super) usage: Option<WireUsage>,
}

#[derive(Debug, Deserialize)]
pub(super) struct WireDelta {
    #[serde(default)]
    pub(super) content: Option<String>,
    #[serde(default)]
    pub(super) reasoning_content: Option<String>,
    #[serde(default)]
    pub(super) reasoning: Option<String>,
    #[serde(default, deserialize_with = "null_as_default")]
    pub(super) tool_calls: Vec<WireToolCallDelta>,
}

#[derive(Debug, Deserialize)]
pub(super) struct WireToolCallDelta {
    #[serde(default)]
    pub(super) index: Option<usize>,
    #[serde(default)]
    pub(super) id: Option<String>,
    #[serde(default)]
    pub(super) function: Option<WireFunctionDelta>,
}

#[derive(Debug, Deserialize)]
pub(super) struct WireFunctionDelta {
    #[serde(default)]
    pub(super) name: Option<String>,
    #[serde(default)]
    pub(super) arguments: Option<String>,
}

#[derive(Debug, Deserialize)]
pub(super) struct WireUsage {
    #[serde(default, deserialize_with = "null_as_default")]
    pub(super) prompt_tokens: u64,
    #[serde(default, deserialize_with = "null_as_default")]
    pub(super) completion_tokens: u64,
    #[serde(default, deserialize_with = "null_as_default")]
    pub(super) total_tokens: u64,
    #[serde(default)]
    pub(super) prompt_cache_hit_tokens: Option<u64>,
    #[serde(default)]
    pub(super) cached_tokens: Option<u64>,
    #[serde(default)]
    pub(super) prompt_tokens_details: Option<WirePromptTokensDetails>,
    #[serde(default)]
    pub(super) completion_tokens_details: Option<WireCompletionTokensDetails>,
}

#[derive(Debug, Deserialize)]
pub(super) struct WirePromptTokensDetails {
    #[serde(default)]
    pub(super) cached_tokens: Option<u64>,
    #[serde(default)]
    pub(super) cache_write_tokens: Option<u64>,
}

#[derive(Debug, Deserialize)]
pub(super) struct WireCompletionTokensDetails {
    #[serde(default)]
    pub(super) reasoning_tokens: Option<u64>,
}

pub(super) fn decode_sse_error_event(data: &str) -> ModelProviderError {
    if let Ok(chunk) = serde_json::from_str::<WireChunk>(data)
        && let Some(err) = chunk.error
    {
        let msg = err.message.as_deref().unwrap_or(data);
        return classify_stream_error(msg, err.code.as_deref());
    }
    if let Ok(err) = serde_json::from_str::<WireError>(data)
        && (err.message.is_some() || err.code.is_some())
    {
        let msg = err.message.as_deref().unwrap_or(data);
        return classify_stream_error(msg, err.code.as_deref());
    }
    classify_stream_error(data, None)
}

pub(super) fn map_finish_reason(
    reason: Option<&str>,
    has_tool_calls: bool,
) -> Result<(AssistantStopReason, Option<String>), ModelProviderError> {
    match reason {
        Some("tool_calls" | "function_call") => Ok((AssistantStopReason::ToolUse, None)),
        Some("length") => Ok((AssistantStopReason::Length, None)),
        Some("content_filter") => Ok((
            AssistantStopReason::Error,
            Some("response stopped due to content_filter".to_owned()),
        )),
        Some("error") => Err(ModelProviderError::retryable(
            "Provider finish_reason: error",
        )),
        Some("network_error") => Err(ModelProviderError::retryable(
            "Provider finish_reason: network_error",
        )),
        Some("stop") | None if has_tool_calls => Ok((AssistantStopReason::ToolUse, None)),
        Some("stop" | "end") | None => Ok((AssistantStopReason::Stop, None)),
        Some(other) => Ok((
            AssistantStopReason::Error,
            Some(format!("unexpected finish_reason `{other}`")),
        )),
    }
}

pub(super) fn map_usage(usage: WireUsage, pricing: Option<ModelPricing>) -> ModelUsage {
    let cached = usage
        .prompt_tokens_details
        .as_ref()
        .and_then(|d| d.cached_tokens)
        .or(usage.prompt_cache_hit_tokens)
        .or(usage.cached_tokens)
        .unwrap_or(0);
    let cache_write = usage
        .prompt_tokens_details
        .and_then(|d| d.cache_write_tokens)
        .unwrap_or(0);
    let reasoning = usage
        .completion_tokens_details
        .and_then(|d| d.reasoning_tokens);
    let input_tokens = usage
        .prompt_tokens
        .saturating_sub(cached)
        .saturating_sub(cache_write);
    let total_tokens = if usage.total_tokens > 0 {
        usage.total_tokens
    } else {
        input_tokens
            .saturating_add(cached)
            .saturating_add(cache_write)
            .saturating_add(usage.completion_tokens)
    };

    let mut mapped = ModelUsage {
        input_tokens,
        output_tokens: usage.completion_tokens,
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
