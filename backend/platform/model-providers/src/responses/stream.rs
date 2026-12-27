use std::collections::BTreeMap;

use pcode_delta::{JsonObject, JsonValue};
use pcode_model::{
    AssistantContentBlock, AssistantMessage, AssistantStopReason, ModelInfo, ModelProviderError,
    ModelResponse, ModelStreamEvent, ModelStreamSink, ModelUsage, TextBlock, ThinkingBlock,
    ToolCallBlock,
};

use super::parse::{
    extract_event_error, finish_text_item, finish_thinking_item, finish_tool_item,
    format_tool_call_id, map_response_status, output_index, parse_responses_usage, str_field,
};
use crate::config::DEFAULT_OPENAI_RESPONSES_API;
use crate::error::{classify_stream_error, is_silent_overflow};
use crate::pricing::ModelPricing;
use crate::sse::SseEvent;

enum OutputSlot {
    Thinking {
        content_index: usize,
        item_id: String,
    },
    Text {
        content_index: usize,
    },
    ToolCall {
        content_index: usize,
        call_id: String,
        name: String,
        raw_arguments: String,
        finished: bool,
    },
}

pub(crate) struct ResponsesAccumulator {
    provider: String,
    model_id: String,
    context_window: usize,
    pricing: Option<ModelPricing>,
    observed_model: Option<String>,
    slots: BTreeMap<usize, OutputSlot>,
    reasoning_index_by_id: BTreeMap<String, usize>,
    content: Vec<AssistantContentBlock>,
    saw_terminal: bool,
    stop_reason: AssistantStopReason,
    error_message: Option<String>,
    usage: ModelUsage,
}

impl ResponsesAccumulator {
    pub(crate) fn new(info: &ModelInfo, pricing: Option<ModelPricing>) -> Self {
        Self {
            provider: info.provider.clone(),
            model_id: info.model_id.clone(),
            context_window: info.context_window,
            pricing,
            observed_model: None,
            slots: BTreeMap::new(),
            reasoning_index_by_id: BTreeMap::new(),
            content: Vec::new(),
            saw_terminal: false,
            stop_reason: AssistantStopReason::Pending,
            error_message: None,
            usage: ModelUsage::default(),
        }
    }

    pub(crate) async fn ingest_event(
        &mut self,
        sse: &SseEvent,
        sink: &ModelStreamSink,
    ) -> Result<(), ModelProviderError> {
        let trimmed = sse.data.trim();
        if trimmed.is_empty() {
            return Ok(());
        }
        let payload: JsonValue = serde_json::from_str(trimmed).map_err(|err| {
            if sse.is_error_event() {
                classify_stream_error(trimmed, None)
            } else {
                ModelProviderError::fatal(format!(
                    "failed to decode OpenAI Responses SSE event JSON: {err}"
                ))
            }
        })?;

        let event_type = payload
            .get("type")
            .and_then(JsonValue::as_str)
            .or(sse.event.as_deref())
            .unwrap_or_default();

        if sse.is_error_event() || event_type == "error" {
            return Err(extract_event_error(&payload, trimmed));
        }

        self.dispatch_event(event_type, &payload, sink).await
    }

    async fn dispatch_event(
        &mut self,
        event_type: &str,
        payload: &JsonValue,
        sink: &ModelStreamSink,
    ) -> Result<(), ModelProviderError> {
        match event_type {
            "response.created" => self.capture_model(payload.get("response")),
            "response.output_item.added" => self.handle_item_added(payload, sink).await,
            "response.reasoning_summary_text.delta" | "response.reasoning_text.delta" => {
                self.handle_reasoning_delta(payload, sink).await;
            }
            "response.reasoning_summary_part.done" => {
                self.append_reasoning_text(output_index(payload), "\n\n", sink)
                    .await;
            }
            "response.reasoning_summary_text.done" => self.handle_reasoning_text_done(payload),
            "response.output_text.delta" | "response.refusal.delta" => {
                self.handle_text_delta(payload, sink).await;
            }
            "response.output_text.done" => self.handle_output_text_done(payload),
            "response.function_call_arguments.delta" => {
                self.handle_tool_args_delta(payload, sink).await;
            }
            "response.function_call_arguments.done" => {
                self.handle_tool_args_done(payload, sink).await;
            }
            "response.output_item.done" => self.handle_item_done(payload, sink).await,
            "response.completed" | "response.incomplete" => self.handle_terminal_response(payload),
            "response.failed" => return Err(self.handle_failed_response(payload)),
            _ => {}
        }
        Ok(())
    }

    fn capture_model(&mut self, response: Option<&JsonValue>) {
        if let Some(model) = response
            .and_then(|r| r.get("model"))
            .and_then(JsonValue::as_str)
            && !model.trim().is_empty()
        {
            self.observed_model = Some(model.to_owned());
        }
    }

    async fn handle_item_added(&mut self, payload: &JsonValue, sink: &ModelStreamSink) {
        let Some(idx) = output_index(payload) else {
            return;
        };
        let Some(item) = payload.get("item") else {
            return;
        };
        match item
            .get("type")
            .and_then(JsonValue::as_str)
            .unwrap_or_default()
        {
            "reasoning" => self.open_reasoning_slot(idx, item),
            "message" => {
                let content_index = self.content.len();
                self.content
                    .push(AssistantContentBlock::Text(TextBlock::new("")));
                self.slots.insert(idx, OutputSlot::Text { content_index });
            }
            "function_call" => self.open_tool_slot(idx, item, sink).await,
            _ => {}
        }
    }

    fn open_reasoning_slot(&mut self, idx: usize, item: &JsonValue) {
        let item_id = str_field(item, "id").to_owned();
        let content_index = self.content.len();
        self.content
            .push(AssistantContentBlock::Thinking(ThinkingBlock::new("")));
        if !item_id.is_empty() {
            self.reasoning_index_by_id
                .insert(item_id.clone(), content_index);
        }
        self.slots.insert(
            idx,
            OutputSlot::Thinking {
                content_index,
                item_id,
            },
        );
    }

    async fn open_tool_slot(&mut self, idx: usize, item: &JsonValue, sink: &ModelStreamSink) {
        let call_id = format_tool_call_id(item);
        let name = str_field(item, "name").to_owned();
        let initial_args = str_field(item, "arguments").to_owned();
        let content_index = self.content.len();
        self.content
            .push(AssistantContentBlock::ToolCall(ToolCallBlock::new(
                call_id.clone(),
                name.clone(),
                JsonObject::new(),
            )));
        sink(ModelStreamEvent::ToolCallStart {
            content_index,
            id: call_id.clone(),
            name: name.clone(),
        })
        .await;
        if !initial_args.is_empty() {
            sink(ModelStreamEvent::ToolCallDelta {
                content_index,
                id: call_id.clone(),
                arguments_delta: initial_args.clone(),
            })
            .await;
        }
        self.slots.insert(
            idx,
            OutputSlot::ToolCall {
                content_index,
                call_id,
                name,
                raw_arguments: initial_args,
                finished: false,
            },
        );
    }

    async fn handle_reasoning_delta(&mut self, payload: &JsonValue, sink: &ModelStreamSink) {
        let delta = str_field(payload, "delta");
        if !delta.is_empty() {
            self.append_reasoning_text(output_index(payload), delta, sink)
                .await;
        }
    }

    async fn append_reasoning_text(
        &mut self,
        idx: Option<usize>,
        delta: &str,
        sink: &ModelStreamSink,
    ) {
        let Some(OutputSlot::Thinking { content_index, .. }) = idx.and_then(|i| self.slots.get(&i))
        else {
            return;
        };
        let content_index = *content_index;
        if let Some(AssistantContentBlock::Thinking(block)) = self.content.get_mut(content_index) {
            block.thinking.push_str(delta);
        }
        sink(ModelStreamEvent::ThinkingDelta {
            content_index,
            delta: delta.to_owned(),
        })
        .await;
    }

    fn handle_reasoning_text_done(&mut self, payload: &JsonValue) {
        let Some(text) = payload.get("text").and_then(JsonValue::as_str) else {
            return;
        };
        if let Some(OutputSlot::Thinking { content_index, .. }) =
            output_index(payload).and_then(|i| self.slots.get(&i))
            && let Some(AssistantContentBlock::Thinking(block)) =
                self.content.get_mut(*content_index)
            && block.thinking.is_empty()
        {
            text.clone_into(&mut block.thinking);
        }
    }

    async fn handle_text_delta(&mut self, payload: &JsonValue, sink: &ModelStreamSink) {
        let delta = str_field(payload, "delta");
        if delta.is_empty() {
            return;
        }
        let Some(OutputSlot::Text { content_index }) =
            output_index(payload).and_then(|i| self.slots.get(&i))
        else {
            return;
        };
        let content_index = *content_index;
        if let Some(AssistantContentBlock::Text(block)) = self.content.get_mut(content_index) {
            block.text.push_str(delta);
        }
        sink(ModelStreamEvent::TextDelta {
            content_index,
            delta: delta.to_owned(),
        })
        .await;
    }

    fn handle_output_text_done(&mut self, payload: &JsonValue) {
        let Some(text) = payload.get("text").and_then(JsonValue::as_str) else {
            return;
        };
        if let Some(OutputSlot::Text { content_index }) =
            output_index(payload).and_then(|i| self.slots.get(&i))
            && let Some(AssistantContentBlock::Text(block)) = self.content.get_mut(*content_index)
            && block.text.is_empty()
        {
            text.clone_into(&mut block.text);
        }
    }

    async fn handle_tool_args_delta(&mut self, payload: &JsonValue, sink: &ModelStreamSink) {
        let delta = str_field(payload, "delta");
        if delta.is_empty() {
            return;
        }
        let Some(OutputSlot::ToolCall {
            content_index,
            call_id,
            raw_arguments,
            ..
        }) = output_index(payload).and_then(|i| self.slots.get_mut(&i))
        else {
            return;
        };
        raw_arguments.push_str(delta);
        let (content_index, call_id) = (*content_index, call_id.clone());
        sink(ModelStreamEvent::ToolCallDelta {
            content_index,
            id: call_id,
            arguments_delta: delta.to_owned(),
        })
        .await;
    }

    async fn handle_tool_args_done(&mut self, payload: &JsonValue, sink: &ModelStreamSink) {
        let Some(final_args) = payload.get("arguments").and_then(JsonValue::as_str) else {
            return;
        };
        let Some(OutputSlot::ToolCall {
            content_index,
            call_id,
            raw_arguments,
            ..
        }) = output_index(payload).and_then(|i| self.slots.get_mut(&i))
        else {
            return;
        };
        if raw_arguments.is_empty() && !final_args.is_empty() {
            let (content_index, call_id) = (*content_index, call_id.clone());
            final_args.clone_into(raw_arguments);
            sink(ModelStreamEvent::ToolCallDelta {
                content_index,
                id: call_id,
                arguments_delta: final_args.to_owned(),
            })
            .await;
        } else if !final_args.is_empty() {
            final_args.clone_into(raw_arguments);
        }
    }

    async fn handle_item_done(&mut self, payload: &JsonValue, sink: &ModelStreamSink) {
        let Some(idx) = output_index(payload) else {
            return;
        };
        let Some(item) = payload.get("item") else {
            return;
        };
        if !self.slots.contains_key(&idx) {
            self.handle_item_added(payload, sink).await;
        }
        match self.slots.get_mut(&idx) {
            Some(OutputSlot::Thinking {
                content_index,
                item_id,
            }) => {
                let content_index = *content_index;
                if item_id.is_empty() {
                    let id = str_field(item, "id");
                    if !id.is_empty() {
                        id.clone_into(item_id);
                        self.reasoning_index_by_id
                            .insert(id.to_owned(), content_index);
                    }
                }
                finish_thinking_item(&mut self.content, content_index, item, sink).await;
            }
            Some(OutputSlot::Text { content_index }) => {
                let content_index = *content_index;
                finish_text_item(&mut self.content, content_index, item, sink).await;
            }
            Some(OutputSlot::ToolCall {
                content_index,
                call_id,
                name,
                raw_arguments,
                finished,
            }) => {
                let content_index = *content_index;
                finish_tool_item(
                    &mut self.content,
                    content_index,
                    call_id,
                    name,
                    raw_arguments,
                    item,
                    sink,
                )
                .await;
                *finished = true;
            }
            None => {}
        }
    }

    fn handle_terminal_response(&mut self, payload: &JsonValue) {
        self.saw_terminal = true;
        let response = payload.get("response");
        self.capture_model(response);
        if let Some(output) = response
            .and_then(|r| r.get("output"))
            .and_then(JsonValue::as_array)
        {
            self.backfill_reasoning_signatures(output);
        }
        if let Some(usage) = response.and_then(|r| r.get("usage")) {
            self.usage = parse_responses_usage(usage, self.pricing);
        }
        let status = response
            .and_then(|r| r.get("status"))
            .and_then(JsonValue::as_str);
        let incomplete_reason = response
            .and_then(|r| r.get("incomplete_details"))
            .and_then(|d| d.get("reason"))
            .and_then(JsonValue::as_str);
        let has_tool_calls = self
            .content
            .iter()
            .any(|b| matches!(b, AssistantContentBlock::ToolCall(_)));
        let (stop_reason, error_message) =
            map_response_status(status, incomplete_reason, has_tool_calls);
        self.stop_reason = stop_reason;
        self.error_message = error_message;
    }

    fn backfill_reasoning_signatures(&mut self, output: &[JsonValue]) {
        for item in output {
            if item.get("type").and_then(JsonValue::as_str) != Some("reasoning") {
                continue;
            }
            let Some(encrypted) = item.get("encrypted_content").and_then(JsonValue::as_str) else {
                continue;
            };
            if encrypted.is_empty() {
                continue;
            }
            let Some(&content_index) = self.reasoning_index_by_id.get(str_field(item, "id")) else {
                continue;
            };
            if let Some(AssistantContentBlock::Thinking(block)) =
                self.content.get_mut(content_index)
                && let Ok(serialized) = serde_json::to_string(item)
            {
                let needs_backfill = block
                    .thinking_signature
                    .as_deref()
                    .and_then(|s| serde_json::from_str::<JsonValue>(s).ok())
                    .and_then(|v| {
                        v.get("encrypted_content")
                            .and_then(JsonValue::as_str)
                            .map(str::is_empty)
                    })
                    .unwrap_or(true);
                if needs_backfill {
                    block.thinking_signature = Some(serialized);
                }
            }
        }
    }

    fn handle_failed_response(&mut self, payload: &JsonValue) -> ModelProviderError {
        self.saw_terminal = true;
        let response = payload.get("response");
        let err = response.and_then(|r| r.get("error"));
        let code = err.and_then(|e| e.get("code")).and_then(JsonValue::as_str);
        let msg = err
            .and_then(|e| e.get("message"))
            .and_then(JsonValue::as_str)
            .or_else(|| {
                response
                    .and_then(|r| r.get("incomplete_details"))
                    .and_then(|d| d.get("reason"))
                    .and_then(JsonValue::as_str)
            })
            .unwrap_or("OpenAI Responses request failed");
        classify_stream_error(msg, code)
    }

    pub(crate) fn finalize(self) -> Result<ModelResponse, ModelProviderError> {
        if !self.saw_terminal {
            return Err(ModelProviderError::retryable(
                "OpenAI Responses stream ended before a terminal response event",
            ));
        }
        if self.stop_reason == AssistantStopReason::ToolUse {
            for slot in self.slots.values() {
                if let OutputSlot::ToolCall {
                    name,
                    call_id,
                    finished: false,
                    ..
                } = slot
                {
                    return Err(ModelProviderError::retryable(format!(
                        "OpenAI Responses stream completed with an unfinished tool call: {name} ({call_id})"
                    )));
                }
            }
        }
        if is_silent_overflow(&self.usage, self.context_window, self.stop_reason) {
            return Err(ModelProviderError::context_overflow(format!(
                "prompt token count exceeded model context window ({})",
                self.context_window
            )));
        }
        Ok(ModelResponse {
            message: AssistantMessage {
                api: DEFAULT_OPENAI_RESPONSES_API.to_owned(),
                provider: self.provider,
                model: self.observed_model.unwrap_or(self.model_id),
                content: self.content,
                usage: self.usage,
                stop_reason: self.stop_reason,
                thinking_level: None,
                deferred: None,
                error_message: self.error_message,
                duration_ms: None,
            },
        })
    }
}
