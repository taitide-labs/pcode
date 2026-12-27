use std::sync::{Arc, Mutex};

use pcode_delta::{JsonObject, JsonValue};
use pcode_model::{
    AssistantContentBlock, AssistantStopReason, CancelToken, ModelCallOptions, ModelMessage,
    ModelProvider, ModelRef, ModelRequest, ModelResponse, ModelStreamEvent, ModelStreamSink,
    ModelToolDeclaration,
};
use pcode_model_providers::{OpenAiChatCompletionsProvider, OpenAiConfig};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

const SSE_FIXTURE: &str = concat!(
    "data: {\"id\":\"chatcmpl-1\",\"model\":\"gpt-4o-mini-2024-07-18\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"He\"},\"finish_reason\":null}]}\n\n",
    "data: {\"id\":\"chatcmpl-1\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"llo!\"},\"finish_reason\":null}]}\n\n",
    "data: {\"id\":\"chatcmpl-1\",\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_1\",\"type\":\"function\",\"function\":{\"name\":\"read\",\"arguments\":\"{\\\"path\\\":\"}}]},\"finish_reason\":null}]}\n\n",
    "data: {\"id\":\"chatcmpl-1\",\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"\\\"a.rs\\\"}\"}}]},\"finish_reason\":\"tool_calls\"}]}\n\n",
    "data: {\"id\":\"chatcmpl-1\",\"choices\":[],\"usage\":{\"prompt_tokens\":100,\"completion_tokens\":20,\"total_tokens\":120,\"prompt_tokens_details\":{\"cached_tokens\":40},\"completion_tokens_details\":{\"reasoning_tokens\":5}}}\n\n",
    "data: [DONE]\n\n"
);

async fn read_http_request(stream: &mut tokio::net::TcpStream) -> std::io::Result<String> {
    let mut buf = Vec::new();
    let mut chunk = [0_u8; 4096];
    let mut content_length = None;
    let mut header_end = None;

    loop {
        let n = stream.read(&mut chunk).await?;
        if n == 0 {
            break;
        }
        if let Some(slice) = chunk.get(..n) {
            buf.extend_from_slice(slice);
        }
        if header_end.is_none()
            && let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n")
        {
            let end = pos.saturating_add(4);
            header_end = Some(end);
            if let Some(headers_bytes) = buf.get(..end) {
                let headers = String::from_utf8_lossy(headers_bytes);
                for line in headers.lines() {
                    if let Some((k, v)) = line.split_once(':')
                        && k.trim().eq_ignore_ascii_case("content-length")
                    {
                        content_length = v.trim().parse::<usize>().ok();
                    }
                }
            }
        }
        if let (Some(end), Some(len)) = (header_end, content_length)
            && buf.len() >= end.saturating_add(len)
        {
            break;
        }
    }
    Ok(String::from_utf8_lossy(&buf).into_owned())
}

fn build_smoke_request() -> Result<ModelRequest, Box<dyn std::error::Error>> {
    let mut request = ModelRequest::new(
        ModelRef::try_new("openai", "gpt-4o-mini")?,
        vec![
            ModelMessage::system_text("You are helpful."),
            ModelMessage::user_text("Read a.rs"),
        ],
    );
    let mut schema = JsonObject::new();
    schema.insert("type".to_owned(), JsonValue::String("object".to_owned()));
    request.tools.push(ModelToolDeclaration {
        name: "read".to_owned(),
        description: "Read a file".to_owned(),
        parameters_schema: JsonValue::Object(schema),
    });
    Ok(request)
}

fn assert_wire_and_response(
    debug_str: &str,
    hook_clean: bool,
    raw_req: &str,
    response: &ModelResponse,
    collected: &[ModelStreamEvent],
) {
    assert!(
        !debug_str.contains("sk-test-secret"),
        "OpenAiConfig Debug must redact api_key"
    );
    assert!(
        debug_str.contains("[REDACTED]"),
        "OpenAiConfig Debug must display [REDACTED]"
    );
    assert!(
        hook_clean,
        "on_payload must not see api_key or authorization"
    );
    assert!(
        raw_req
            .to_ascii_lowercase()
            .starts_with("post /v1/chat/completions http/1.1"),
        "expected POST /v1/chat/completions, got: {raw_req}"
    );
    assert!(
        raw_req.contains("Bearer sk-test-secret"),
        "HTTP request must include Bearer auth header after on_payload"
    );
    assert!(
        raw_req.contains("\"user\":\"smoke-test\""),
        "HTTP body must reflect on_payload mutation"
    );
    assert_eq!(
        response.message.stop_reason,
        AssistantStopReason::ToolUse,
        "expected ToolUse stop reason"
    );
    assert_eq!(
        response.message.model, "gpt-4o-mini-2024-07-18",
        "expected upstream model id"
    );
    assert_eq!(
        response.message.usage.input_tokens, 60,
        "input_tokens must subtract cached_tokens"
    );
    assert_eq!(
        response.message.usage.cache_read_tokens, 40,
        "cache_read_tokens must reflect cached_tokens"
    );
    assert_eq!(
        response.message.usage.output_tokens, 20,
        "output_tokens must reflect completion_tokens"
    );
    assert_eq!(
        response.message.usage.reasoning_tokens,
        Some(5),
        "reasoning_tokens must reflect completion_tokens_details.reasoning_tokens"
    );
    assert_eq!(
        response.message.usage.total_tokens, 120,
        "total_tokens must reflect total_tokens"
    );
    assert!(
        response.message.usage.cost.is_zero(),
        "cost must default to zero"
    );
    assert_eq!(
        response.message.content.len(),
        2,
        "expected text and tool call blocks"
    );
    assert_eq!(
        response.message.text_content(),
        "Hello!",
        "expected concatenated streamed text"
    );
    assert_tool_call_and_events(response, collected);
}

fn assert_tool_call_and_events(response: &ModelResponse, collected: &[ModelStreamEvent]) {
    let tool_call = response
        .message
        .content
        .get(1)
        .and_then(AssistantContentBlock::as_tool_call);
    assert!(
        tool_call.is_some(),
        "expected second content block to be ToolCall"
    );
    if let Some(call) = tool_call {
        assert_eq!(call.id, "call_1", "expected tool call id");
        assert_eq!(call.name, "read", "expected tool call name");
        assert_eq!(
            call.arguments.get("path"),
            Some(&JsonValue::String("a.rs".to_owned())),
            "expected parsed tool arguments"
        );
        assert!(
            call.arguments_error.is_none(),
            "expected no arguments_error on valid JSON"
        );
    }
    assert_eq!(
        collected,
        &[
            ModelStreamEvent::TextDelta {
                content_index: 0,
                delta: "He".to_owned(),
            },
            ModelStreamEvent::TextDelta {
                content_index: 0,
                delta: "llo!".to_owned(),
            },
            ModelStreamEvent::TextEnd { content_index: 0 },
            ModelStreamEvent::ToolCallStart {
                content_index: 1,
                id: "call_1".to_owned(),
                name: "read".to_owned(),
            },
            ModelStreamEvent::ToolCallDelta {
                content_index: 1,
                id: "call_1".to_owned(),
                arguments_delta: "{\"path\":".to_owned(),
            },
            ModelStreamEvent::ToolCallDelta {
                content_index: 1,
                id: "call_1".to_owned(),
                arguments_delta: "\"a.rs\"}".to_owned(),
            },
            ModelStreamEvent::ToolCallEnd {
                content_index: 1,
                id: "call_1".to_owned(),
            },
        ],
        "unexpected stream event sequence"
    );
}

#[tokio::test]
async fn streaming_text_and_tool_call_with_pre_auth_on_payload()
-> Result<(), Box<dyn std::error::Error>> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let captured_req = Arc::new(Mutex::new(String::new()));
    let captured_req_server = Arc::clone(&captured_req);

    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await?;
        let raw_req = read_http_request(&mut socket).await?;
        if let Ok(mut guard) = captured_req_server.lock() {
            *guard = raw_req;
        }
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{SSE_FIXTURE}",
            SSE_FIXTURE.len()
        );
        socket.write_all(response.as_bytes()).await?;
        socket.shutdown().await?;
        Ok::<(), std::io::Error>(())
    });

    let config = OpenAiConfig::new(
        format!("http://{addr}/v1"),
        Some("sk-test-secret".to_owned()),
        "openai/gpt-4o-mini",
    )?;
    let debug_str = format!("{config:?}");
    let provider = OpenAiChatCompletionsProvider::new(config)?;
    let request = build_smoke_request()?;

    let hook_saw_no_secret = Arc::new(Mutex::new(false));
    let hook_flag = Arc::clone(&hook_saw_no_secret);
    let options = ModelCallOptions {
        cancel: CancelToken::never(),
        on_payload: Some(Arc::new(move |_info, mut payload| {
            let hook_flag = Arc::clone(&hook_flag);
            Box::pin(async move {
                let serialized = serde_json::to_string(&payload).unwrap_or_default();
                let clean = !serialized.contains("sk-test-secret")
                    && !serialized.to_ascii_lowercase().contains("authorization");
                if let Ok(mut guard) = hook_flag.lock() {
                    *guard = clean;
                }
                if let Some(obj) = payload.as_object_mut() {
                    obj.insert(
                        "user".to_owned(),
                        JsonValue::String("smoke-test".to_owned()),
                    );
                }
                Ok(payload)
            })
        })),
    };

    let events = Arc::new(Mutex::new(Vec::<ModelStreamEvent>::new()));
    let events_sink = Arc::clone(&events);
    let sink: ModelStreamSink = Arc::new(move |ev| {
        let events_sink = Arc::clone(&events_sink);
        Box::pin(async move {
            if let Ok(mut guard) = events_sink.lock() {
                guard.push(ev);
            }
        })
    });

    let response = provider
        .complete_streaming(&request, &options, sink)
        .await?;
    server.await??;

    let hook_clean = hook_saw_no_secret.lock().is_ok_and(|g| *g);
    let raw_req = captured_req
        .lock()
        .map_err(|err| format!("lock failed: {err}"))?
        .clone();
    let collected = events
        .lock()
        .map_err(|err| format!("lock failed: {err}"))?
        .clone();

    assert_wire_and_response(&debug_str, hook_clean, &raw_req, &response, &collected);
    Ok(())
}
