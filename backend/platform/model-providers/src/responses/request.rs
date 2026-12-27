use pcode_delta::{JsonObject, JsonValue};
use pcode_model::{
    AssistantContentBlock, AssistantMessage, CacheRetention, ImageBlock, ModelInfo, ModelMessage,
    ModelProviderError, ModelRequest, ModelToolDeclaration, SystemMessage, ToolCallBlock,
    ToolResultContentBlock, ToolResultMessage, UserContentBlock, UserMessage,
};

use crate::compat::{OpenAiCompat, is_known_reasoning_model};
use crate::http::{clamp_prompt_cache_key, parse_finite_temperature, render_system_text};

const OPENAI_RESPONSES_MIN_OUTPUT_TOKENS: usize = 16;
const MAX_RESPONSES_CALL_ID_LEN: usize = 64;
const FNV1A_64_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
const FNV1A_64_PRIME: u64 = 0x0100_0000_01b3;

pub(crate) fn build_responses_payload(
    request: &ModelRequest,
    info: &ModelInfo,
    compat: OpenAiCompat,
) -> Result<JsonValue, ModelProviderError> {
    let mut body = JsonObject::new();
    let input = translate_input(&request.messages, info, compat)?;

    body.insert(
        "model".to_owned(),
        JsonValue::String(request.model.model_id().to_owned()),
    );
    body.insert("input".to_owned(), JsonValue::Array(input));
    body.insert("stream".to_owned(), JsonValue::Bool(true));
    body.insert("store".to_owned(), JsonValue::Bool(false));

    if let Some(max_tokens) = request.max_tokens {
        body.insert(
            "max_output_tokens".to_owned(),
            JsonValue::from(max_tokens.max(OPENAI_RESPONSES_MIN_OUTPUT_TOKENS)),
        );
    }

    if let Some(temperature) = request.temperature {
        let number = parse_finite_temperature(temperature)?;
        body.insert("temperature".to_owned(), JsonValue::Number(number));
    }

    if !request.tools.is_empty() {
        let tools = request.tools.iter().map(translate_tool).collect();
        body.insert("tools".to_owned(), JsonValue::Array(tools));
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
    let store_disabled = body.get("store").and_then(JsonValue::as_bool) == Some(false);
    let model_supports_reasoning =
        info.supports_reasoning || is_known_reasoning_model(request.model.model_id());
    if store_disabled && model_supports_reasoning {
        body.insert(
            "include".to_owned(),
            JsonValue::Array(vec![JsonValue::String(
                "reasoning.encrypted_content".to_owned(),
            )]),
        );
    }

    if info.supports_reasoning
        && let Some(level) = request.thinking_level.as_deref()
    {
        let trimmed = level.trim();
        if !trimmed.is_empty() && !trimmed.eq_ignore_ascii_case("off") {
            let mut reasoning = JsonObject::new();
            reasoning.insert("effort".to_owned(), JsonValue::String(trimmed.to_owned()));
            reasoning.insert("summary".to_owned(), JsonValue::String("auto".to_owned()));
            body.insert("reasoning".to_owned(), JsonValue::Object(reasoning));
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

fn translate_input(
    messages: &[ModelMessage],
    info: &ModelInfo,
    compat: OpenAiCompat,
) -> Result<Vec<JsonValue>, ModelProviderError> {
    let mut input = Vec::with_capacity(messages.len());
    let instruction_role = if compat.supports_developer_role && info.supports_reasoning {
        "developer"
    } else {
        "system"
    };

    for (msg_idx, message) in messages.iter().enumerate() {
        match message {
            ModelMessage::System(sys) => {
                if let Some(item) = translate_system(sys, instruction_role) {
                    input.push(item);
                }
            }
            ModelMessage::User(user) => {
                if let Some(item) = translate_user(user) {
                    input.push(item);
                }
            }
            ModelMessage::Assistant(assistant) => {
                translate_assistant(assistant, msg_idx, &mut input)?;
            }
            ModelMessage::ToolResult(result) => {
                input.push(translate_tool_result(result));
            }
            _ => {
                return Err(ModelProviderError::unsupported(
                    "unsupported model message variant for OpenAI Responses API",
                ));
            }
        }
    }
    Ok(input)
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

fn translate_user(user: &UserMessage) -> Option<JsonValue> {
    if user.content.is_empty() {
        return None;
    }
    let mut content = Vec::with_capacity(user.content.len());
    for block in &user.content {
        match block {
            UserContentBlock::Text(text) => content.push(input_text_part(&text.text)),
            UserContentBlock::Image(image) => content.push(input_image_part(image)),
            _ => {}
        }
    }
    if content.is_empty() {
        return None;
    }
    let mut obj = JsonObject::new();
    obj.insert("role".to_owned(), JsonValue::String("user".to_owned()));
    obj.insert("content".to_owned(), JsonValue::Array(content));
    Some(JsonValue::Object(obj))
}

fn translate_assistant(
    assistant: &AssistantMessage,
    msg_idx: usize,
    out: &mut Vec<JsonValue>,
) -> Result<(), ModelProviderError> {
    let mut text_idx = 0_usize;
    for block in &assistant.content {
        match block {
            AssistantContentBlock::Thinking(th) => {
                if let Some(ref sig) = th.thinking_signature
                    && let Ok(parsed) = serde_json::from_str::<JsonValue>(sig)
                    && parsed.is_object()
                {
                    out.push(parsed);
                }
            }
            AssistantContentBlock::Text(text) => {
                let id = text
                    .text_signature
                    .as_deref()
                    .filter(|s| !s.is_empty() && s.len() <= 64)
                    .map_or_else(|| format!("msg_pcode_{msg_idx}_{text_idx}"), str::to_owned);
                text_idx = text_idx.saturating_add(1);
                out.push(build_assistant_message_item(&id, &text.text));
            }
            AssistantContentBlock::ToolCall(call) => {
                out.push(translate_function_call(call)?);
            }
            _ => {}
        }
    }
    Ok(())
}

fn build_assistant_message_item(id: &str, text: &str) -> JsonValue {
    let mut text_obj = JsonObject::new();
    text_obj.insert(
        "type".to_owned(),
        JsonValue::String("output_text".to_owned()),
    );
    text_obj.insert("text".to_owned(), JsonValue::String(text.to_owned()));
    text_obj.insert("annotations".to_owned(), JsonValue::Array(Vec::new()));

    let mut obj = JsonObject::new();
    obj.insert("type".to_owned(), JsonValue::String("message".to_owned()));
    obj.insert("role".to_owned(), JsonValue::String("assistant".to_owned()));
    obj.insert("id".to_owned(), JsonValue::String(id.to_owned()));
    obj.insert(
        "status".to_owned(),
        JsonValue::String("completed".to_owned()),
    );
    obj.insert(
        "content".to_owned(),
        JsonValue::Array(vec![JsonValue::Object(text_obj)]),
    );
    JsonValue::Object(obj)
}

fn translate_function_call(call: &ToolCallBlock) -> Result<JsonValue, ModelProviderError> {
    let arguments = serde_json::to_string(&call.arguments).map_err(|err| {
        ModelProviderError::fatal(format!(
            "failed to serialize tool call `{}` arguments: {err}",
            call.name
        ))
    })?;
    let (raw_call_id, item_id) = split_responses_call_id(&call.id);
    let call_id = sanitize_call_id(raw_call_id);

    let mut obj = JsonObject::new();
    obj.insert(
        "type".to_owned(),
        JsonValue::String("function_call".to_owned()),
    );
    if let Some(id) = item_id
        && id.starts_with("fc_")
    {
        obj.insert("id".to_owned(), JsonValue::String(id.to_owned()));
    }
    obj.insert("call_id".to_owned(), JsonValue::String(call_id));
    obj.insert("name".to_owned(), JsonValue::String(call.name.clone()));
    obj.insert("arguments".to_owned(), JsonValue::String(arguments));
    obj.insert(
        "status".to_owned(),
        JsonValue::String("completed".to_owned()),
    );
    Ok(JsonValue::Object(obj))
}

fn translate_tool_result(result: &ToolResultMessage) -> JsonValue {
    let (raw_call_id, _) = split_responses_call_id(&result.tool_call_id);
    let call_id = sanitize_call_id(raw_call_id);
    let mut text_parts = Vec::new();
    let mut images = Vec::new();
    for block in &result.content {
        match block {
            ToolResultContentBlock::Text(t) => text_parts.push(t.text.as_str()),
            ToolResultContentBlock::Image(img) => images.push(img),
            _ => {}
        }
    }
    let text_joined = text_parts.join("\n");
    let has_text = !text_joined.trim().is_empty();

    let output = if images.is_empty() {
        JsonValue::String(if has_text {
            text_joined
        } else {
            "(no tool output)".to_owned()
        })
    } else {
        let mut items = Vec::with_capacity(images.len().saturating_add(usize::from(has_text)));
        if has_text {
            items.push(input_text_part(&text_joined));
        }
        for image in images {
            items.push(input_image_part(image));
        }
        JsonValue::Array(items)
    };

    let mut obj = JsonObject::new();
    obj.insert(
        "type".to_owned(),
        JsonValue::String("function_call_output".to_owned()),
    );
    obj.insert("call_id".to_owned(), JsonValue::String(call_id));
    obj.insert("output".to_owned(), output);
    JsonValue::Object(obj)
}

fn split_responses_call_id(raw: &str) -> (&str, Option<&str>) {
    match raw.split_once('|') {
        Some((call_id, item_id)) => (call_id, Some(item_id)),
        None => (raw, None),
    }
}

fn sanitize_call_id(raw: &str) -> String {
    let is_safe = !raw.is_empty()
        && raw.len() <= MAX_RESPONSES_CALL_ID_LEN
        && raw
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-');
    if is_safe {
        return raw.to_owned();
    }

    let suffix = format!("_{:016x}", fnv1a_64(raw.as_bytes()));
    let prefix_cap = MAX_RESPONSES_CALL_ID_LEN.saturating_sub(suffix.len());
    let mut sanitized = String::with_capacity(MAX_RESPONSES_CALL_ID_LEN);
    for ch in raw.chars() {
        if sanitized.len() >= prefix_cap {
            break;
        }
        if ch.is_ascii_alphanumeric() || ch == '_' || ch == '-' {
            sanitized.push(ch);
        } else {
            sanitized.push('_');
        }
    }
    if sanitized.is_empty() {
        sanitized.push_str("call");
    }
    sanitized.push_str(&suffix);
    sanitized
}

fn fnv1a_64(bytes: &[u8]) -> u64 {
    let mut hash = FNV1A_64_OFFSET;
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(FNV1A_64_PRIME);
    }
    hash
}

fn input_text_part(text: &str) -> JsonValue {
    let mut part = JsonObject::new();
    part.insert(
        "type".to_owned(),
        JsonValue::String("input_text".to_owned()),
    );
    part.insert("text".to_owned(), JsonValue::String(text.to_owned()));
    JsonValue::Object(part)
}

fn input_image_part(image: &ImageBlock) -> JsonValue {
    let mut part = JsonObject::new();
    part.insert(
        "type".to_owned(),
        JsonValue::String("input_image".to_owned()),
    );
    part.insert("detail".to_owned(), JsonValue::String("auto".to_owned()));
    part.insert(
        "image_url".to_owned(),
        JsonValue::String(format!("data:{};base64,{}", image.mime_type, image.data)),
    );
    JsonValue::Object(part)
}

fn translate_tool(tool: &ModelToolDeclaration) -> JsonValue {
    let mut obj = JsonObject::new();
    obj.insert("type".to_owned(), JsonValue::String("function".to_owned()));
    obj.insert("name".to_owned(), JsonValue::String(tool.name.clone()));
    obj.insert(
        "description".to_owned(),
        JsonValue::String(tool.description.clone()),
    );
    obj.insert("parameters".to_owned(), tool.parameters_schema.clone());
    JsonValue::Object(obj)
}
