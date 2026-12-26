use std::collections::BTreeMap;

use pcode_delta::{JsonObject, JsonValue};
use pcode_model::{
    AssistantContentBlock, AssistantMessage, AssistantStopReason, ModelCost, ModelInfo,
    ModelProviderError, ModelResponse, ModelStreamEvent, ModelStreamSink, ModelUsage, TextBlock,
    ThinkingBlock, ToolCallBlock,
};
use serde::Deserialize;

use super::error::classify_stream_error;
use crate::config::DEFAULT_OPENAI_API;

#[derive(Debug, Deserialize)]
struct WireChunk {
    #[serde(default)]
    model: Option<String>,
    #[serde(default)]
    choices: Vec<WireChoice>,
    #[serde(default)]
    usage: Option<WireUsage>,
    #[serde(default)]
    error: Option<WireError>,
}

#[derive(Debug, Deserialize)]
struct WireError {
    #[serde(default)]
    message: Option<String>,
    #[serde(default)]
    code: Option<String>,
}

#[derive(Debug, Deserialize)]
struct WireChoice {
    #[serde(default)]
    delta: Option<WireDelta>,
    #[serde(default)]
    finish_reason: Option<String>,
}

#[derive(Debug, Deserialize)]
struct WireDelta {
    #[serde(default)]
    content: Option<String>,
    #[serde(default)]
    reasoning_content: Option<String>,
    #[serde(default)]
    reasoning: Option<String>,
    #[serde(default)]
    tool_calls: Vec<WireToolCallDelta>,
}

#[derive(Debug, Deserialize)]
struct WireToolCallDelta {
    index: usize,
    #[serde(default)]
    id: Option<String>,
    #[serde(default)]
    function: Option<WireFunctionDelta>,
}

#[derive(Debug, Deserialize)]
struct WireFunctionDelta {
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    arguments: Option<String>,
}

#[derive(Debug, Deserialize)]
struct WireUsage {
    #[serde(default)]
    prompt_tokens: u64,
    #[serde(default)]
    completion_tokens: u64,
    #[serde(default)]
    total_tokens: u64,
    #[serde(default)]
    prompt_tokens_details: Option<WirePromptTokensDetails>,
    #[serde(default)]
    completion_tokens_details: Option<WireCompletionTokensDetails>,
}

#[derive(Debug, Deserialize)]
struct WirePromptTokensDetails {
    #[serde(default)]
    cached_tokens: Option<u64>,
}

#[derive(Debug, Deserialize)]
struct WireCompletionTokensDetails {
    #[serde(default)]
    reasoning_tokens: Option<u64>,
}

enum BlockSlotKind {
    Text,
    Thinking,
    ToolCall(usize),
}

struct TextSlot {
    content_index: usize,
    text: String,
}

struct ThinkingSlot {
    content_index: usize,
    thinking: String,
}

struct ToolSlot {
    content_index: usize,
    id: String,
    name: String,
    raw_arguments: String,
    started: bool,
}

pub(crate) struct StreamAccumulator {
    provider: String,
    model_id: String,
    observed_model: Option<String>,
    block_order: Vec<BlockSlotKind>,
    text_slot: Option<TextSlot>,
    thinking_slot: Option<ThinkingSlot>,
    tool_slots: BTreeMap<usize, ToolSlot>,
    finish_reason: Option<String>,
    usage: ModelUsage,
    saw_done: bool,
}

impl StreamAccumulator {
    pub(crate) fn new(info: &ModelInfo) -> Self {
        Self {
            provider: info.provider.clone(),
            model_id: info.model_id.clone(),
            observed_model: None,
            block_order: Vec::new(),
            text_slot: None,
            thinking_slot: None,
            tool_slots: BTreeMap::new(),
            finish_reason: None,
            usage: ModelUsage::default(),
            saw_done: false,
        }
    }

    pub(crate) fn mark_done(&mut self) {
        self.saw_done = true;
    }

    pub(crate) const fn is_complete(&self) -> bool {
        self.saw_done || self.finish_reason.is_some()
    }

    pub(crate) async fn ingest_data(
        &mut self,
        data: &str,
        sink: &ModelStreamSink,
    ) -> Result<(), ModelProviderError> {
        let chunk: WireChunk = serde_json::from_str(data).map_err(|err| {
            ModelProviderError::fatal(format!("failed to decode OpenAI SSE chunk JSON: {err}"))
        })?;

        if let Some(error) = chunk.error {
            let msg = error.message.as_deref().unwrap_or("upstream stream error");
            return Err(classify_stream_error(msg, error.code.as_deref()));
        }

        if let Some(model) = chunk.model
            && !model.trim().is_empty()
        {
            self.observed_model = Some(model);
        }

        if let Some(usage) = chunk.usage {
            self.usage = map_usage(usage);
        }

        for choice in chunk.choices {
            if let Some(reason) = choice.finish_reason
                && !reason.is_empty()
            {
                self.finish_reason = Some(reason);
            }
            if let Some(delta) = choice.delta {
                self.ingest_delta(delta, sink).await?;
            }
        }

        Ok(())
    }

    async fn ingest_delta(
        &mut self,
        delta: WireDelta,
        sink: &ModelStreamSink,
    ) -> Result<(), ModelProviderError> {
        let reasoning = delta.reasoning_content.or(delta.reasoning);
        if let Some(reasoning_delta) = reasoning
            && !reasoning_delta.is_empty()
        {
            self.push_thinking(reasoning_delta, sink).await;
        }

        if let Some(text_delta) = delta.content
            && !text_delta.is_empty()
        {
            self.push_text(text_delta, sink).await;
        }

        for tool_delta in delta.tool_calls {
            self.push_tool_delta(tool_delta, sink).await;
        }

        Ok(())
    }

    async fn push_thinking(&mut self, delta: String, sink: &ModelStreamSink) {
        let content_index = if let Some(ref mut slot) = self.thinking_slot {
            slot.thinking.push_str(&delta);
            slot.content_index
        } else {
            let idx = self.block_order.len();
            self.block_order.push(BlockSlotKind::Thinking);
            self.thinking_slot = Some(ThinkingSlot {
                content_index: idx,
                thinking: delta.clone(),
            });
            idx
        };
        sink(ModelStreamEvent::ThinkingDelta {
            content_index,
            delta,
        })
        .await;
    }

    async fn push_text(&mut self, delta: String, sink: &ModelStreamSink) {
        let content_index = if let Some(ref mut slot) = self.text_slot {
            slot.text.push_str(&delta);
            slot.content_index
        } else {
            let idx = self.block_order.len();
            self.block_order.push(BlockSlotKind::Text);
            self.text_slot = Some(TextSlot {
                content_index: idx,
                text: delta.clone(),
            });
            idx
        };
        sink(ModelStreamEvent::TextDelta {
            content_index,
            delta,
        })
        .await;
    }

    async fn push_tool_delta(&mut self, tool_delta: WireToolCallDelta, sink: &ModelStreamSink) {
        let next_idx = self.block_order.len();
        let slot = self.tool_slots.entry(tool_delta.index).or_insert_with(|| {
            self.block_order
                .push(BlockSlotKind::ToolCall(tool_delta.index));
            ToolSlot {
                content_index: next_idx,
                id: String::new(),
                name: String::new(),
                raw_arguments: String::new(),
                started: false,
            }
        });

        if let Some(id) = tool_delta.id
            && !id.is_empty()
        {
            slot.id = id;
        }

        let mut arg_chunk = None;
        if let Some(function) = tool_delta.function {
            if let Some(name) = function.name
                && !name.is_empty()
            {
                slot.name.push_str(&name);
            }
            if let Some(arguments) = function.arguments
                && !arguments.is_empty()
            {
                slot.raw_arguments.push_str(&arguments);
                arg_chunk = Some(arguments);
            }
        }

        if !slot.started && !slot.id.is_empty() && !slot.name.is_empty() {
            slot.started = true;
            sink(ModelStreamEvent::ToolCallStart {
                content_index: slot.content_index,
                id: slot.id.clone(),
                name: slot.name.clone(),
            })
            .await;
            if !slot.raw_arguments.is_empty() {
                sink(ModelStreamEvent::ToolCallDelta {
                    content_index: slot.content_index,
                    id: slot.id.clone(),
                    arguments_delta: slot.raw_arguments.clone(),
                })
                .await;
            }
        } else if slot.started
            && let Some(arguments_delta) = arg_chunk
        {
            sink(ModelStreamEvent::ToolCallDelta {
                content_index: slot.content_index,
                id: slot.id.clone(),
                arguments_delta,
            })
            .await;
        }
    }

    pub(crate) async fn finalize(
        mut self,
        sink: &ModelStreamSink,
    ) -> Result<ModelResponse, ModelProviderError> {
        if !self.is_complete() {
            return Err(ModelProviderError::retryable(
                "upstream SSE stream ended before finish_reason or [DONE]",
            ));
        }

        let has_tool_calls = !self.tool_slots.is_empty();
        let mut content = Vec::with_capacity(self.block_order.len());

        for kind in self.block_order {
            match kind {
                BlockSlotKind::Text => {
                    if let Some(slot) = self.text_slot.take() {
                        sink(ModelStreamEvent::TextEnd {
                            content_index: slot.content_index,
                        })
                        .await;
                        content.push(AssistantContentBlock::Text(TextBlock::new(slot.text)));
                    }
                }
                BlockSlotKind::Thinking => {
                    if let Some(slot) = self.thinking_slot.take() {
                        sink(ModelStreamEvent::ThinkingEnd {
                            content_index: slot.content_index,
                        })
                        .await;
                        content.push(AssistantContentBlock::Thinking(ThinkingBlock::new(
                            slot.thinking,
                        )));
                    }
                }
                BlockSlotKind::ToolCall(tc_idx) => {
                    if let Some(mut slot) = self.tool_slots.remove(&tc_idx) {
                        if !slot.started {
                            slot.started = true;
                            sink(ModelStreamEvent::ToolCallStart {
                                content_index: slot.content_index,
                                id: slot.id.clone(),
                                name: slot.name.clone(),
                            })
                            .await;
                            if !slot.raw_arguments.is_empty() {
                                sink(ModelStreamEvent::ToolCallDelta {
                                    content_index: slot.content_index,
                                    id: slot.id.clone(),
                                    arguments_delta: slot.raw_arguments.clone(),
                                })
                                .await;
                            }
                        }
                        sink(ModelStreamEvent::ToolCallEnd {
                            content_index: slot.content_index,
                            id: slot.id.clone(),
                        })
                        .await;
                        let (arguments, arguments_error) =
                            parse_tool_arguments(&slot.raw_arguments);
                        content.push(AssistantContentBlock::ToolCall(ToolCallBlock {
                            id: slot.id,
                            name: slot.name,
                            arguments,
                            thought_signature: None,
                            namespace: None,
                            arguments_error,
                        }));
                    }
                }
            }
        }

        let (stop_reason, error_message) =
            map_finish_reason(self.finish_reason.as_deref(), has_tool_calls);
        let model = self.observed_model.unwrap_or(self.model_id);

        Ok(ModelResponse {
            message: AssistantMessage {
                api: DEFAULT_OPENAI_API.to_owned(),
                provider: self.provider,
                model,
                content,
                usage: self.usage,
                stop_reason,
                thinking_level: None,
                deferred: None,
                error_message,
                duration_ms: None,
            },
        })
    }
}

fn parse_tool_arguments(raw: &str) -> (JsonObject, Option<String>) {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return (JsonObject::new(), None);
    }
    match serde_json::from_str::<JsonValue>(trimmed) {
        Ok(JsonValue::Object(obj)) => (obj, None),
        Ok(other) => (
            JsonObject::new(),
            Some(format!(
                "expected JSON object for tool arguments, got {other}"
            )),
        ),
        Err(err) => (
            JsonObject::new(),
            Some(format!("malformed tool arguments JSON: {err}")),
        ),
    }
}

fn map_finish_reason(
    reason: Option<&str>,
    has_tool_calls: bool,
) -> (AssistantStopReason, Option<String>) {
    match reason {
        Some("tool_calls") => (AssistantStopReason::ToolUse, None),
        Some("length") => (AssistantStopReason::Length, None),
        Some("content_filter") => (
            AssistantStopReason::Error,
            Some("response stopped due to content_filter".to_owned()),
        ),
        None if has_tool_calls => (AssistantStopReason::ToolUse, None),
        Some("stop") | None => (AssistantStopReason::Stop, None),
        Some(other) => (
            AssistantStopReason::Error,
            Some(format!("unexpected finish_reason `{other}`")),
        ),
    }
}

fn map_usage(usage: WireUsage) -> ModelUsage {
    let cached = usage
        .prompt_tokens_details
        .and_then(|d| d.cached_tokens)
        .unwrap_or(0);
    let reasoning = usage
        .completion_tokens_details
        .and_then(|d| d.reasoning_tokens);
    let input_tokens = usage.prompt_tokens.saturating_sub(cached);

    ModelUsage {
        input_tokens,
        output_tokens: usage.completion_tokens,
        cache_read_tokens: cached,
        cache_write_tokens: 0,
        cache_write_1h_tokens: None,
        reasoning_tokens: reasoning,
        total_tokens: usage.total_tokens,
        cost: ModelCost::default(),
    }
}
