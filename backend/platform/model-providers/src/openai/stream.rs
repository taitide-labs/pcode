use std::collections::BTreeMap;

use pcode_model::{
    AssistantContentBlock, AssistantMessage, ModelInfo, ModelProviderError, ModelResponse,
    ModelStreamEvent, ModelStreamSink, ModelUsage, TextBlock, ThinkingBlock, ToolCallBlock,
};

use super::wire::{
    WireChunk, WireDelta, WireToolCallDelta, decode_sse_error_event, map_finish_reason, map_usage,
};
use crate::config::DEFAULT_OPENAI_API;
use crate::error::{classify_stream_error, is_silent_overflow};
use crate::http::parse_tool_arguments;
use crate::pricing::ModelPricing;
use crate::sse::SseEvent;

#[derive(Clone, Copy, PartialEq, Eq)]
enum ActiveBlock {
    Thinking(usize),
    Text(usize),
    ToolCall,
}

enum CompletedBlock {
    Text(String),
    Thinking(String),
    ToolCall(usize),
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
    context_window: usize,
    expect_usage: bool,
    pricing: Option<ModelPricing>,
    observed_model: Option<String>,
    active_block: Option<ActiveBlock>,
    blocks: Vec<CompletedBlock>,
    tool_slots: BTreeMap<usize, ToolSlot>,
    tool_key_by_id: BTreeMap<String, usize>,
    next_tool_key: usize,
    finish_reason: Option<String>,
    usage: ModelUsage,
    saw_usage: bool,
    saw_done: bool,
}

impl StreamAccumulator {
    pub(crate) fn new(info: &ModelInfo, expect_usage: bool, pricing: Option<ModelPricing>) -> Self {
        Self {
            provider: info.provider.clone(),
            model_id: info.model_id.clone(),
            context_window: info.context_window,
            expect_usage,
            pricing,
            observed_model: None,
            active_block: None,
            blocks: Vec::new(),
            tool_slots: BTreeMap::new(),
            tool_key_by_id: BTreeMap::new(),
            next_tool_key: 0,
            finish_reason: None,
            usage: ModelUsage::default(),
            saw_usage: false,
            saw_done: false,
        }
    }

    pub(crate) fn mark_done(&mut self) {
        self.saw_done = true;
    }

    pub(crate) async fn ingest_event(
        &mut self,
        event: &SseEvent,
        sink: &ModelStreamSink,
    ) -> Result<(), ModelProviderError> {
        let trimmed = event.data.trim();
        if trimmed.is_empty() {
            return Ok(());
        }
        if event.is_error_event() {
            return Err(decode_sse_error_event(trimmed));
        }
        self.ingest_data(trimmed, sink).await
    }

    async fn ingest_data(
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
            self.usage = map_usage(usage, self.pricing);
            self.saw_usage = true;
        }

        let Some(choice) = chunk.choices.into_iter().next() else {
            return Ok(());
        };

        if !self.saw_usage
            && let Some(usage) = choice.usage
        {
            self.usage = map_usage(usage, self.pricing);
            self.saw_usage = true;
        }

        if let Some(reason) = choice.finish_reason
            && !reason.is_empty()
        {
            self.finish_reason = Some(reason);
        }

        if let Some(delta) = choice.delta {
            self.ingest_delta(delta, sink).await;
        }

        Ok(())
    }

    async fn ingest_delta(&mut self, delta: WireDelta, sink: &ModelStreamSink) {
        let reasoning = delta
            .reasoning_content
            .filter(|s| !s.is_empty())
            .or_else(|| delta.reasoning.filter(|s| !s.is_empty()));
        if let Some(reasoning_delta) = reasoning {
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
    }

    async fn close_active_text_or_thinking(&mut self, sink: &ModelStreamSink) {
        match self.active_block.take() {
            Some(ActiveBlock::Text(idx)) => {
                sink(ModelStreamEvent::TextEnd { content_index: idx }).await;
            }
            Some(ActiveBlock::Thinking(idx)) => {
                sink(ModelStreamEvent::ThinkingEnd { content_index: idx }).await;
            }
            Some(ActiveBlock::ToolCall) | None => {}
        }
    }

    async fn push_thinking(&mut self, delta: String, sink: &ModelStreamSink) {
        let content_index = if let Some(ActiveBlock::Thinking(idx)) = self.active_block {
            if let Some(CompletedBlock::Thinking(buf)) = self.blocks.get_mut(idx) {
                buf.push_str(&delta);
            }
            idx
        } else {
            self.close_active_text_or_thinking(sink).await;
            let idx = self.blocks.len();
            self.blocks.push(CompletedBlock::Thinking(delta.clone()));
            self.active_block = Some(ActiveBlock::Thinking(idx));
            idx
        };
        sink(ModelStreamEvent::ThinkingDelta {
            content_index,
            delta,
        })
        .await;
    }

    async fn push_text(&mut self, delta: String, sink: &ModelStreamSink) {
        let content_index = if let Some(ActiveBlock::Text(idx)) = self.active_block {
            if let Some(CompletedBlock::Text(buf)) = self.blocks.get_mut(idx) {
                buf.push_str(&delta);
            }
            idx
        } else {
            self.close_active_text_or_thinking(sink).await;
            let idx = self.blocks.len();
            self.blocks.push(CompletedBlock::Text(delta.clone()));
            self.active_block = Some(ActiveBlock::Text(idx));
            idx
        };
        sink(ModelStreamEvent::TextDelta {
            content_index,
            delta,
        })
        .await;
    }

    fn resolve_tool_key(&mut self, tool_delta: &WireToolCallDelta) -> usize {
        if let Some(idx) = tool_delta.index {
            if let Some(id) = tool_delta.id.as_deref()
                && !id.is_empty()
            {
                self.tool_key_by_id.insert(id.to_owned(), idx);
            }
            if idx >= self.next_tool_key {
                self.next_tool_key = idx.saturating_add(1);
            }
            return idx;
        }
        if let Some(id) = tool_delta.id.as_deref()
            && !id.is_empty()
            && let Some(&existing) = self.tool_key_by_id.get(id)
        {
            return existing;
        }
        let allocated = self.next_tool_key;
        self.next_tool_key = self.next_tool_key.saturating_add(1);
        if let Some(id) = tool_delta.id.as_deref()
            && !id.is_empty()
        {
            self.tool_key_by_id.insert(id.to_owned(), allocated);
        }
        allocated
    }

    async fn push_tool_delta(&mut self, tool_delta: WireToolCallDelta, sink: &ModelStreamSink) {
        if !matches!(self.active_block, Some(ActiveBlock::ToolCall)) {
            self.close_active_text_or_thinking(sink).await;
            self.active_block = Some(ActiveBlock::ToolCall);
        }

        let key = self.resolve_tool_key(&tool_delta);
        let next_idx = self.blocks.len();
        let slot = self.tool_slots.entry(key).or_insert_with(|| {
            self.blocks.push(CompletedBlock::ToolCall(key));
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
            && slot.id.is_empty()
        {
            slot.id = id;
        }

        let mut arg_chunk = None;
        if let Some(function) = tool_delta.function {
            if let Some(name) = function.name
                && slot.name.is_empty()
                && !name.is_empty()
            {
                slot.name = name;
            }
            if let Some(arguments) = function.arguments
                && !arguments.is_empty()
            {
                slot.raw_arguments.push_str(&arguments);
                arg_chunk = Some(arguments);
            }
        }

        emit_tool_delta_events(slot, arg_chunk, sink).await;
    }

    pub(crate) async fn finalize(
        mut self,
        sink: &ModelStreamSink,
    ) -> Result<ModelResponse, ModelProviderError> {
        self.validate_stream_completion()?;
        self.close_active_text_or_thinking(sink).await;

        let has_tool_calls = !self.tool_slots.is_empty();
        let mut content = Vec::with_capacity(self.blocks.len());

        for block in self.blocks {
            match block {
                CompletedBlock::Text(text) => {
                    content.push(AssistantContentBlock::Text(TextBlock::new(text)));
                }
                CompletedBlock::Thinking(thinking) => {
                    content.push(AssistantContentBlock::Thinking(ThinkingBlock::new(
                        thinking,
                    )));
                }
                CompletedBlock::ToolCall(key) => {
                    if let Some(mut slot) = self.tool_slots.remove(&key) {
                        finalize_tool_slot(&mut slot, sink).await;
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
            map_finish_reason(self.finish_reason.as_deref(), has_tool_calls)?;

        if is_silent_overflow(&self.usage, self.context_window, stop_reason) {
            return Err(ModelProviderError::context_overflow(format!(
                "prompt token count exceeded model context window ({})",
                self.context_window
            )));
        }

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

    fn validate_stream_completion(&self) -> Result<(), ModelProviderError> {
        let has_any_output = !self.blocks.is_empty() || !self.tool_slots.is_empty();
        if !self.saw_done && self.finish_reason.is_none() {
            return Err(ModelProviderError::retryable(
                "upstream SSE stream ended before finish_reason or [DONE]",
            ));
        }
        if self.saw_done && self.finish_reason.is_none() && !has_any_output {
            return Err(ModelProviderError::retryable(
                "upstream SSE stream returned empty response before [DONE]",
            ));
        }
        if self.expect_usage && self.finish_reason.is_some() && !self.saw_done && !self.saw_usage {
            return Err(ModelProviderError::retryable(
                "upstream SSE stream ended after finish_reason before usage chunk and [DONE]",
            ));
        }
        Ok(())
    }
}

async fn emit_tool_delta_events(
    slot: &mut ToolSlot,
    arg_chunk: Option<String>,
    sink: &ModelStreamSink,
) {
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

async fn finalize_tool_slot(slot: &mut ToolSlot, sink: &ModelStreamSink) {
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
}
