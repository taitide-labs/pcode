use pcode_delta::{JsonObject, JsonValue};
use pcode_model::{
    AssistantContentBlock, AssistantMessage, ModelMessage, ModelProviderError, ModelRequest,
    ModelToolDeclaration, SystemMessage, ToolResultMessage, UserContentBlock, UserMessage,
};

pub(crate) fn build_chat_completions_payload(
    request: &ModelRequest,
) -> Result<JsonValue, ModelProviderError> {
    let mut body = JsonObject::new();

    for (key, value) in &request.sampling_params {
        body.insert(key.clone(), value.clone());
    }

    let messages = translate_messages(&request.messages)?;
    body.insert(
        "model".to_owned(),
        JsonValue::String(request.model.model_id().to_owned()),
    );
    body.insert("messages".to_owned(), JsonValue::Array(messages));
    body.insert("stream".to_owned(), JsonValue::Bool(true));

    let mut stream_options = JsonObject::new();
    stream_options.insert("include_usage".to_owned(), JsonValue::Bool(true));
    body.insert(
        "stream_options".to_owned(),
        JsonValue::Object(stream_options),
    );

    if !request.tools.is_empty() {
        let tools = request.tools.iter().map(translate_tool).collect();
        body.insert("tools".to_owned(), JsonValue::Array(tools));
    }

    if let Some(max_tokens) = request.max_tokens {
        body.insert("max_tokens".to_owned(), JsonValue::from(max_tokens));
    }

    if let Some(temperature) = request.temperature {
        let number = serde_json::Number::from_f64(temperature).ok_or_else(|| {
            ModelProviderError::fatal(format!(
                "invalid non-finite temperature value: {temperature}"
            ))
        })?;
        body.insert("temperature".to_owned(), JsonValue::Number(number));
    }

    Ok(JsonValue::Object(body))
}

fn translate_messages(messages: &[ModelMessage]) -> Result<Vec<JsonValue>, ModelProviderError> {
    let mut out = Vec::with_capacity(messages.len());
    for message in messages {
        match message {
            ModelMessage::System(sys) => {
                if let Some(translated) = translate_system(sys) {
                    out.push(translated);
                }
            }
            ModelMessage::User(user) => {
                out.push(translate_user(user));
            }
            ModelMessage::Assistant(assistant) => {
                if let Some(translated) = translate_assistant(assistant)? {
                    out.push(translated);
                }
            }
            ModelMessage::ToolResult(result) => {
                out.push(translate_tool_result(result));
            }
            _ => {
                return Err(ModelProviderError::unsupported(
                    "unsupported model message variant for OpenAI Chat Completions",
                ));
            }
        }
    }
    Ok(out)
}

fn translate_system(system: &SystemMessage) -> Option<JsonValue> {
    let mut parts = Vec::new();
    if !system.content.is_empty() {
        parts.push(system.content.as_str());
    }
    for (_key, value) in &system.sections {
        if let Some(text) = value.as_deref()
            && !text.is_empty()
        {
            parts.push(text);
        }
    }
    if parts.is_empty() {
        return None;
    }
    let mut obj = JsonObject::new();
    obj.insert("role".to_owned(), JsonValue::String("system".to_owned()));
    obj.insert("content".to_owned(), JsonValue::String(parts.join("\n\n")));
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
            UserContentBlock::Text(text) => {
                let mut part = JsonObject::new();
                part.insert("type".to_owned(), JsonValue::String("text".to_owned()));
                part.insert("text".to_owned(), JsonValue::String(text.text.clone()));
                parts.push(JsonValue::Object(part));
            }
            UserContentBlock::Image(image) => {
                let mut url_obj = JsonObject::new();
                url_obj.insert(
                    "url".to_owned(),
                    JsonValue::String(format!("data:{};base64,{}", image.mime_type, image.data)),
                );
                let mut part = JsonObject::new();
                part.insert("type".to_owned(), JsonValue::String("image_url".to_owned()));
                part.insert("image_url".to_owned(), JsonValue::Object(url_obj));
                parts.push(JsonValue::Object(part));
            }
            _ => {}
        }
    }
    obj.insert("content".to_owned(), JsonValue::Array(parts));
    JsonValue::Object(obj)
}

fn translate_assistant(
    assistant: &AssistantMessage,
) -> Result<Option<JsonValue>, ModelProviderError> {
    let mut text = String::new();
    let mut tool_calls = Vec::new();

    for block in &assistant.content {
        match block {
            AssistantContentBlock::Text(t) => text.push_str(&t.text),
            AssistantContentBlock::ToolCall(call) => {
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
                tool_calls.push(JsonValue::Object(tc));
            }
            AssistantContentBlock::Thinking(_) | _ => {}
        }
    }

    if text.is_empty() && tool_calls.is_empty() {
        return Ok(None);
    }

    let mut obj = JsonObject::new();
    obj.insert("role".to_owned(), JsonValue::String("assistant".to_owned()));
    if text.is_empty() {
        obj.insert("content".to_owned(), JsonValue::Null);
    } else {
        obj.insert("content".to_owned(), JsonValue::String(text));
    }
    if !tool_calls.is_empty() {
        obj.insert("tool_calls".to_owned(), JsonValue::Array(tool_calls));
    }
    Ok(Some(JsonValue::Object(obj)))
}

fn translate_tool_result(result: &ToolResultMessage) -> JsonValue {
    let mut obj = JsonObject::new();
    obj.insert("role".to_owned(), JsonValue::String("tool".to_owned()));
    obj.insert(
        "tool_call_id".to_owned(),
        JsonValue::String(result.tool_call_id.clone()),
    );
    obj.insert(
        "content".to_owned(),
        JsonValue::String(result.text_content()),
    );
    JsonValue::Object(obj)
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
