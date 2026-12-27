use pcode_delta::{JsonObject, JsonValue};
use pcode_model::{
    AssistantContentBlock, AssistantMessage, CacheRetention, ImageBlock, ModelInfo, ModelMessage,
    ModelProviderError, ModelRequest, ModelToolDeclaration, SystemMessage, ToolResultContentBlock,
    ToolResultMessage, UserContentBlock, UserMessage,
};

use crate::compat::{MaxTokensField, OpenAiCompat};
use crate::http::{clamp_prompt_cache_key, parse_finite_temperature, render_system_text};

pub(crate) fn build_chat_completions_payload(
    request: &ModelRequest,
    info: &ModelInfo,
    compat: OpenAiCompat,
) -> Result<JsonValue, ModelProviderError> {
    let mut body = JsonObject::new();
    let messages = translate_messages(&request.messages, info, compat)?;

    body.insert(
        "model".to_owned(),
        JsonValue::String(request.model.model_id().to_owned()),
    );
    body.insert("messages".to_owned(), JsonValue::Array(messages));
    body.insert("stream".to_owned(), JsonValue::Bool(true));

    if compat.supports_stream_options {
        let mut stream_options = JsonObject::new();
        stream_options.insert("include_usage".to_owned(), JsonValue::Bool(true));
        body.insert(
            "stream_options".to_owned(),
            JsonValue::Object(stream_options),
        );
    }

    if compat.supports_store {
        body.insert("store".to_owned(), JsonValue::Bool(false));
    }

    if !request.tools.is_empty() {
        let tools = request.tools.iter().map(translate_tool).collect();
        body.insert("tools".to_owned(), JsonValue::Array(tools));
    }

    if let Some(max_tokens) = request.max_tokens {
        let field = match compat.max_tokens_field {
            MaxTokensField::MaxCompletionTokens => "max_completion_tokens",
            MaxTokensField::MaxTokens => "max_tokens",
        };
        body.insert(field.to_owned(), JsonValue::from(max_tokens));
    }

    if let Some(temperature) = request.temperature {
        let number = parse_finite_temperature(temperature)?;
        body.insert("temperature".to_owned(), JsonValue::Number(number));
    }

    apply_reasoning_and_cache(&mut body, request, info, compat);

    for (key, value) in &request.sampling_params {
        body.insert(key.clone(), value.clone());
    }

    Ok(JsonValue::Object(body))
}

fn apply_reasoning_and_cache(
    body: &mut JsonObject,
    request: &ModelRequest,
    info: &ModelInfo,
    compat: OpenAiCompat,
) {
    if compat.supports_reasoning_effort
        && info.supports_reasoning
        && let Some(level) = request.thinking_level.as_deref()
    {
        let trimmed = level.trim();
        if !trimmed.is_empty() && !trimmed.eq_ignore_ascii_case("off") {
            body.insert(
                "reasoning_effort".to_owned(),
                JsonValue::String(trimmed.to_owned()),
            );
        }
    }

    let cache_disabled = request.cache_retention == Some(CacheRetention::None);
    if !cache_disabled
        && compat.supports_prompt_cache_key
        && let Some(session_id) = request.session_id.as_deref()
    {
        let trimmed = session_id.trim();
        if !trimmed.is_empty() {
            body.insert(
                "prompt_cache_key".to_owned(),
                JsonValue::String(clamp_prompt_cache_key(trimmed)),
            );
        }
    }

    if compat.supports_long_cache_retention && request.cache_retention == Some(CacheRetention::Long)
    {
        body.insert(
            "prompt_cache_retention".to_owned(),
            JsonValue::String("24h".to_owned()),
        );
    }
}

fn translate_messages(
    messages: &[ModelMessage],
    info: &ModelInfo,
    compat: OpenAiCompat,
) -> Result<Vec<JsonValue>, ModelProviderError> {
    let mut out = Vec::with_capacity(messages.len());
    let instruction_role = if compat.supports_developer_role && info.supports_reasoning {
        "developer"
    } else {
        "system"
    };
    let mut pending_tool_images = Vec::new();

    for message in messages {
        if !matches!(message, ModelMessage::ToolResult(_)) && !pending_tool_images.is_empty() {
            out.push(build_tool_images_user_message(&mut pending_tool_images));
        }

        match message {
            ModelMessage::System(sys) => {
                if let Some(translated) = translate_system(sys, instruction_role) {
                    out.push(translated);
                }
            }
            ModelMessage::User(user) => {
                out.push(translate_user(user));
            }
            ModelMessage::Assistant(assistant) => {
                if let Some(translated) =
                    translate_assistant(assistant, compat.replay_reasoning_content)?
                {
                    out.push(translated);
                }
            }
            ModelMessage::ToolResult(result) => {
                out.push(translate_tool_result(result, &mut pending_tool_images));
            }
            _ => {
                return Err(ModelProviderError::unsupported(
                    "unsupported model message variant for OpenAI Chat Completions",
                ));
            }
        }
    }

    if !pending_tool_images.is_empty() {
        out.push(build_tool_images_user_message(&mut pending_tool_images));
    }

    Ok(out)
}

fn translate_system(system: &SystemMessage, role: &str) -> Option<JsonValue> {
    let text = render_system_text(system);
    if text.is_empty() {
        return None;
    }
    let mut obj = JsonObject::new();
    obj.insert("role".to_owned(), JsonValue::String(role.to_owned()));
    obj.insert("content".to_owned(), JsonValue::String(text));
    Some(JsonValue::Object(obj))
}

fn translate_user(user: &UserMessage) -> JsonValue {
    let mut obj = JsonObject::new();
    obj.insert("role".to_owned(), JsonValue::String("user".to_owned()));

    if let [UserContentBlock::Text(text)] = user.content.as_slice() {
        obj.insert("content".to_owned(), JsonValue::String(text.text.clone()));
        return JsonValue::Object(obj);
    }

    if user.content.is_empty() {
        obj.insert("content".to_owned(), JsonValue::String(String::new()));
        return JsonValue::Object(obj);
    }

    let mut parts = Vec::with_capacity(user.content.len());
    for block in &user.content {
        match block {
            UserContentBlock::Text(text) => parts.push(text_part(&text.text)),
            UserContentBlock::Image(image) => parts.push(image_url_part(image)),
            _ => {}
        }
    }
    obj.insert("content".to_owned(), JsonValue::Array(parts));
    JsonValue::Object(obj)
}

fn translate_assistant(
    assistant: &AssistantMessage,
    replay_reasoning_content: bool,
) -> Result<Option<JsonValue>, ModelProviderError> {
    let mut text = String::new();
    let mut reasoning_parts = Vec::new();
    let mut tool_calls = Vec::new();

    for block in &assistant.content {
        match block {
            AssistantContentBlock::Text(t) => text.push_str(&t.text),
            AssistantContentBlock::Thinking(th) => {
                if replay_reasoning_content && !th.thinking.trim().is_empty() {
                    reasoning_parts.push(th.thinking.as_str());
                }
            }
            AssistantContentBlock::ToolCall(call) => {
                tool_calls.push(translate_tool_call(call)?);
            }
            _ => {}
        }
    }

    if text.is_empty() && tool_calls.is_empty() && reasoning_parts.is_empty() {
        return Ok(None);
    }

    let mut obj = JsonObject::new();
    obj.insert("role".to_owned(), JsonValue::String("assistant".to_owned()));
    if text.is_empty() {
        obj.insert("content".to_owned(), JsonValue::Null);
    } else {
        obj.insert("content".to_owned(), JsonValue::String(text));
    }
    if !reasoning_parts.is_empty() {
        obj.insert(
            "reasoning_content".to_owned(),
            JsonValue::String(reasoning_parts.join("\n")),
        );
    }
    if !tool_calls.is_empty() {
        obj.insert("tool_calls".to_owned(), JsonValue::Array(tool_calls));
    }
    Ok(Some(JsonValue::Object(obj)))
}

fn translate_tool_call(call: &pcode_model::ToolCallBlock) -> Result<JsonValue, ModelProviderError> {
    let arguments = serde_json::to_string(&call.arguments).map_err(|err| {
        ModelProviderError::fatal(format!(
            "failed to serialize tool call `{}` arguments: {err}",
            call.name
        ))
    })?;
    let mut function = JsonObject::new();
    function.insert("name".to_owned(), JsonValue::String(call.name.clone()));
    function.insert("arguments".to_owned(), JsonValue::String(arguments));

    let mut tc = JsonObject::new();
    tc.insert("id".to_owned(), JsonValue::String(call.id.clone()));
    tc.insert("type".to_owned(), JsonValue::String("function".to_owned()));
    tc.insert("function".to_owned(), JsonValue::Object(function));
    Ok(JsonValue::Object(tc))
}

fn translate_tool_result(
    result: &ToolResultMessage,
    pending_images: &mut Vec<JsonValue>,
) -> JsonValue {
    let mut has_images = false;
    for block in &result.content {
        if let ToolResultContentBlock::Image(image) = block {
            has_images = true;
            pending_images.push(image_url_part(image));
        }
    }

    let text_content = result.text_content();
    let content = if !text_content.trim().is_empty() {
        text_content
    } else if has_images {
        "(see attached image)".to_owned()
    } else {
        "(no tool output)".to_owned()
    };

    let mut obj = JsonObject::new();
    obj.insert("role".to_owned(), JsonValue::String("tool".to_owned()));
    obj.insert(
        "tool_call_id".to_owned(),
        JsonValue::String(result.tool_call_id.clone()),
    );
    obj.insert("content".to_owned(), JsonValue::String(content));
    JsonValue::Object(obj)
}

fn build_tool_images_user_message(images: &mut Vec<JsonValue>) -> JsonValue {
    let mut parts = Vec::with_capacity(images.len().saturating_add(1));
    parts.push(text_part("Attached image(s) from tool result:"));
    parts.append(images);
    let mut obj = JsonObject::new();
    obj.insert("role".to_owned(), JsonValue::String("user".to_owned()));
    obj.insert("content".to_owned(), JsonValue::Array(parts));
    JsonValue::Object(obj)
}

fn text_part(text: &str) -> JsonValue {
    let mut part = JsonObject::new();
    part.insert("type".to_owned(), JsonValue::String("text".to_owned()));
    part.insert("text".to_owned(), JsonValue::String(text.to_owned()));
    JsonValue::Object(part)
}

fn image_url_part(image: &ImageBlock) -> JsonValue {
    let mut url_obj = JsonObject::new();
    url_obj.insert(
        "url".to_owned(),
        JsonValue::String(format!("data:{};base64,{}", image.mime_type, image.data)),
    );
    let mut part = JsonObject::new();
    part.insert("type".to_owned(), JsonValue::String("image_url".to_owned()));
    part.insert("image_url".to_owned(), JsonValue::Object(url_obj));
    JsonValue::Object(part)
}

fn translate_tool(tool: &ModelToolDeclaration) -> JsonValue {
    let mut function = JsonObject::new();
    function.insert("name".to_owned(), JsonValue::String(tool.name.clone()));
    function.insert(
        "description".to_owned(),
        JsonValue::String(tool.description.clone()),
    );
    function.insert("parameters".to_owned(), tool.parameters_schema.clone());

    let mut obj = JsonObject::new();
    obj.insert("type".to_owned(), JsonValue::String("function".to_owned()));
    obj.insert("function".to_owned(), JsonValue::Object(function));
    JsonValue::Object(obj)
}
