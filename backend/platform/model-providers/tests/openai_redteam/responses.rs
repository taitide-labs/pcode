use std::sync::{Arc, Mutex};
use std::time::Duration;

use pcode_delta::{JsonObject, JsonValue};
use pcode_model::{
    AssistantContentBlock, AssistantMessage, AssistantStopReason, CacheRetention, CancelToken,
    ModelCallOptions, ModelMessage, ModelProvider, ModelProviderError, ModelProviderErrorKind,
    ModelRef, ModelRequest, ModelResponse, ModelStreamEvent, ModelToolDeclaration, ModelUsage,
    SystemMessage, TextBlock, ThinkingBlock, ToolCallBlock, ToolResultContentBlock,
    ToolResultMessage, UserContentBlock,
};
use pcode_model_providers::{OpenAiApiMode, OpenAiConfig, OpenAiProvider, OpenAiResponsesProvider};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;

use crate::helpers::{
    default_options, extract_http_body, read_http_request, recording_sink, serve_http_error,
    serve_sse_once,
};

const RESPONSES_FULL_SSE: &str = concat!(
    "event: response.created\n",
    "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_1\",\"model\":\"gpt-6-luna\"}}\n\n",
    "event: response.output_item.added\n",
    "data: {\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{\"id\":\"rs_1\",\"type\":\"reasoning\",\"summary\":[]}}\n\n",
    "event: response.reasoning_summary_text.delta\n",
    "data: {\"type\":\"response.reasoning_summary_text.delta\",\"output_index\":0,\"delta\":\"Thinking \"}\n\n",
    "event: response.reasoning_summary_text.delta\n",
    "data: {\"type\":\"response.reasoning_summary_text.delta\",\"output_index\":0,\"delta\":\"deeply.\"}\n\n",
    "event: response.output_item.done\n",
    "data: {\"type\":\"response.output_item.done\",\"output_index\":0,\"item\":{\"id\":\"rs_1\",\"type\":\"reasoning\",\"summary\":[{\"type\":\"summary_text\",\"text\":\"Thinking deeply.\"}]}}\n\n",
    "event: response.output_item.added\n",
    "data: {\"type\":\"response.output_item.added\",\"output_index\":1,\"item\":{\"id\":\"msg_1\",\"type\":\"message\",\"role\":\"assistant\",\"content\":[]}}\n\n",
    "event: response.output_text.delta\n",
    "data: {\"type\":\"response.output_text.delta\",\"output_index\":1,\"delta\":\"Done.\"}\n\n",
    "event: response.output_item.done\n",
    "data: {\"type\":\"response.output_item.done\",\"output_index\":1,\"item\":{\"id\":\"msg_1\",\"type\":\"message\",\"role\":\"assistant\",\"status\":\"completed\",\"content\":[{\"type\":\"output_text\",\"text\":\"Done.\"}]}}\n\n",
    "event: response.output_item.added\n",
    "data: {\"type\":\"response.output_item.added\",\"output_index\":2,\"item\":{\"id\":\"fc_1\",\"call_id\":\"call_9\",\"type\":\"function_call\",\"name\":\"read\",\"arguments\":\"\"}}\n\n",
    "event: response.function_call_arguments.delta\n",
    "data: {\"type\":\"response.function_call_arguments.delta\",\"output_index\":2,\"delta\":\"{\\\"path\\\":\\\"src/lib.rs\\\"}\"}\n\n",
    "event: response.output_item.done\n",
    "data: {\"type\":\"response.output_item.done\",\"output_index\":2,\"item\":{\"id\":\"fc_1\",\"call_id\":\"call_9\",\"type\":\"function_call\",\"name\":\"read\",\"arguments\":\"{\\\"path\\\":\\\"src/lib.rs\\\"}\"}}\n\n",
    "event: response.completed\n",
    "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_1\",\"model\":\"gpt-6-luna\",\"status\":\"completed\",\"output\":[{\"id\":\"rs_1\",\"type\":\"reasoning\",\"summary\":[{\"type\":\"summary_text\",\"text\":\"Thinking deeply.\"}],\"encrypted_content\":\"enc_blob_xyz\"}],\"usage\":{\"input_tokens\":1000,\"output_tokens\":200,\"total_tokens\":1200,\"input_tokens_details\":{\"cached_tokens\":400,\"cache_write_tokens\":100},\"output_tokens_details\":{\"reasoning_tokens\":50}}}}\n\n"
);

#[tokio::test]
async fn responses_api_streaming_lifecycle_backfill_and_cost()
-> Result<(), Box<dyn std::error::Error>> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let server = tokio::spawn(serve_sse_once(listener, RESPONSES_FULL_SSE.to_owned()));

    let config = OpenAiConfig::new(
        format!("http://{addr}/v1?api-version=2026-01-01"),
        Some("sk-resp-secret".to_owned()),
        "openai/gpt-6-luna",
    )?
    .with_api_mode(OpenAiApiMode::Responses);

    let provider = OpenAiProvider::new(config)?;
    let mode = provider.api_mode();
    let request = build_rich_responses_request()?;
    let hook_clean = Arc::new(Mutex::new(false));
    let hook_flag = Arc::clone(&hook_clean);
    let options = ModelCallOptions {
        cancel: CancelToken::never(),
        on_payload: Some(Arc::new(move |_info, payload| {
            let hook_flag = Arc::clone(&hook_flag);
            Box::pin(async move {
                let text = serde_json::to_string(&payload).unwrap_or_default();
                let clean = !text.contains("sk-resp-secret")
                    && !text.to_ascii_lowercase().contains("authorization");
                if let Ok(mut guard) = hook_flag.lock() {
                    *guard = clean;
                }
                Ok(payload)
            })
        })),
    };

    let (events, sink) = recording_sink();
    let response = provider
        .complete_streaming(&request, &options, sink)
        .await?;
    let raw_req = server.await??;
    let body = extract_http_body(&raw_req);
    let json: serde_json::Value = serde_json::from_str(body)?;

    assert_responses_wire(
        mode,
        hook_clean.lock().is_ok_and(|g| *g),
        &raw_req,
        body,
        &json,
    );
    assert_responses_result(&response, &events);
    Ok(())
}

fn build_rich_responses_request() -> Result<ModelRequest, Box<dyn std::error::Error>> {
    let mut prior_args = JsonObject::new();
    prior_args.insert("q".to_owned(), JsonValue::String("hi".to_owned()));
    let prior_assistant = AssistantMessage {
        api: "openai-responses".to_owned(),
        provider: "openai".to_owned(),
        model: "gpt-6-luna".to_owned(),
        content: vec![
            AssistantContentBlock::Thinking(ThinkingBlock {
                thinking: "old".to_owned(),
                thinking_signature: Some(
                    "{\"id\":\"rs_old\",\"type\":\"reasoning\",\"encrypted_content\":\"enc_prev\"}"
                        .to_owned(),
                ),
                redacted: false,
            }),
            AssistantContentBlock::Text(TextBlock {
                text: "prior".to_owned(),
                text_signature: Some("msg_prev".to_owned()),
            }),
            AssistantContentBlock::ToolCall(ToolCallBlock::new(
                "call_prev|fc_prev",
                "search",
                prior_args,
            )),
        ],
        usage: ModelUsage::default(),
        stop_reason: AssistantStopReason::ToolUse,
        thinking_level: None,
        deferred: None,
        error_message: None,
        duration_ms: None,
    };

    let tool_result = ToolResultMessage {
        tool_call_id: "call_prev|fc_prev".to_owned(),
        tool_name: "search".to_owned(),
        content: vec![
            ToolResultContentBlock::text("screenshot attached"),
            ToolResultContentBlock::image("QUJD", "image/png"),
        ],
        details: None,
        usage: None,
        is_error: false,
        duration_ms: None,
    };

    let mut request = ModelRequest::new(
        ModelRef::try_new("openai", "gpt-6-luna")?,
        vec![
            ModelMessage::System(SystemMessage {
                content: "Base instructions.".to_owned(),
                sections: vec![("OLD_SEC".to_owned(), None)],
                tools_added: Vec::new(),
                tools_removed: Vec::new(),
            }),
            ModelMessage::user(vec![
                UserContentBlock::text("Inspect"),
                UserContentBlock::image("AQID", "image/jpeg"),
            ]),
            ModelMessage::Assistant(prior_assistant),
            ModelMessage::ToolResult(tool_result),
        ],
    );
    request.max_tokens = Some(4);
    request.temperature = Some(0.5);
    request.thinking_level = Some("high".to_owned());
    request.session_id = Some("s".repeat(80));
    request.cache_retention = Some(CacheRetention::Long);
    request
        .sampling_params
        .insert("temperature".to_owned(), JsonValue::from(0.1));
    let mut schema = JsonObject::new();
    schema.insert("type".to_owned(), JsonValue::String("object".to_owned()));
    request.tools.push(ModelToolDeclaration {
        name: "read".to_owned(),
        description: "Read file".to_owned(),
        parameters_schema: JsonValue::Object(schema),
    });
    Ok(request)
}

fn assert_responses_wire(
    mode: OpenAiApiMode,
    hook_clean: bool,
    raw_req: &str,
    body: &str,
    json: &serde_json::Value,
) {
    assert_eq!(
        mode,
        OpenAiApiMode::Responses,
        "OpenAiProvider must dispatch to Responses mode"
    );
    assert!(
        hook_clean,
        "on_payload must run strictly before Authorization header"
    );
    assert!(
        raw_req
            .to_ascii_lowercase()
            .starts_with("post /v1/responses?api-version=2026-01-01 http/1.1"),
        "responses request must preserve query parameters: {raw_req}"
    );
    assert_eq!(
        json.get("store").and_then(serde_json::Value::as_bool),
        Some(false),
        "responses API must send store=false"
    );
    assert_eq!(
        json.get("max_output_tokens")
            .and_then(serde_json::Value::as_u64),
        Some(16),
        "max_output_tokens must clamp to minimum 16"
    );
    assert_eq!(
        json.get("temperature").and_then(serde_json::Value::as_f64),
        Some(0.1),
        "sampling_params must override named temperature field"
    );
    assert_eq!(
        json.pointer("/reasoning/effort")
            .and_then(serde_json::Value::as_str),
        Some("high"),
        "thinking_level must map to reasoning.effort"
    );
    assert_eq!(
        json.pointer("/reasoning/summary")
            .and_then(serde_json::Value::as_str),
        Some("auto"),
        "reasoning.summary must default to auto"
    );
    assert_eq!(
        json.get("include"),
        Some(&serde_json::json!(["reasoning.encrypted_content"])),
        "reasoning requests must include encrypted_content"
    );
    assert_eq!(
        json.get("prompt_cache_key")
            .and_then(serde_json::Value::as_str)
            .map(str::len),
        Some(64),
        "prompt_cache_key must clamp to 64 chars"
    );
    assert_eq!(
        json.get("prompt_cache_retention")
            .and_then(serde_json::Value::as_str),
        Some("24h"),
        "Long cache retention must send prompt_cache_retention=24h"
    );
    assert!(
        body.contains("Removed system prompt section \\\"OLD_SEC\\\"."),
        "removed system section must render explicitly: {body}"
    );
    assert!(
        body.contains("\"encrypted_content\":\"enc_prev\""),
        "prior reasoning encrypted_content must replay verbatim: {body}"
    );
    assert!(
        body.contains("\"type\":\"function_call_output\"")
            && body.contains("\"type\":\"input_image\"")
            && body.contains("data:image/png;base64,QUJD"),
        "tool result image must be preserved as input_image in function_call_output: {body}"
    );
}

fn assert_responses_result(response: &ModelResponse, events: &Arc<Mutex<Vec<ModelStreamEvent>>>) {
    assert_eq!(
        response.message.api, "openai-responses",
        "responses message must record openai-responses api"
    );
    assert_eq!(
        response.message.stop_reason,
        AssistantStopReason::ToolUse,
        "completed response with tool call must stop with ToolUse"
    );
    assert_eq!(
        response.message.usage.input_tokens, 500,
        "input_tokens must subtract cached and cache_write tokens"
    );
    assert_eq!(
        response.message.usage.cache_read_tokens, 400,
        "cache_read_tokens must reflect cached_tokens"
    );
    assert_eq!(
        response.message.usage.cache_write_tokens, 100,
        "cache_write_tokens must reflect cache_write_tokens"
    );
    assert_eq!(
        response.message.usage.output_tokens, 200,
        "output_tokens must reflect output_tokens"
    );
    assert_eq!(
        response.message.usage.reasoning_tokens,
        Some(50),
        "reasoning_tokens must reflect output_tokens_details"
    );
    assert_eq!(
        response.message.usage.cost.total.as_pico(),
        50_000_000 + 100_000_000 + 4_000_000 + 12_500_000,
        "gpt-6-luna cost must compute exact PicoUsd total"
    );
    let thinking = response.message.content.first();
    assert!(
        matches!(
            thinking,
            Some(AssistantContentBlock::Thinking(t))
                if t.thinking_signature
                    .as_deref()
                    .is_some_and(|s| s.contains("enc_blob_xyz"))
        ),
        "Azure backfill must populate encrypted_content from response.completed: {thinking:?}"
    );
    let saw_sig = events.lock().is_ok_and(|g| {
        g.iter()
            .any(|ev| matches!(ev, ModelStreamEvent::ThinkingSignature { .. }))
    });
    assert!(saw_sig, "stream sink must receive ThinkingSignature event");
}

fn assert_error_mode_case(
    result: &Result<ModelResponse, ModelProviderError>,
    expected: Result<AssistantStopReason, ModelProviderErrorKind>,
) {
    match expected {
        Ok(reason) => assert!(
            result
                .as_ref()
                .is_ok_and(|r| r.message.stop_reason == reason),
            "expected stop reason {reason:?}, got: {result:?}"
        ),
        Err(kind) => assert!(
            result.as_ref().is_err_and(|e| e.kind() == kind),
            "expected error kind {kind:?}, got: {result:?}"
        ),
    }
}

#[tokio::test]
async fn responses_api_error_modes_and_unfinished_tool_call()
-> Result<(), Box<dyn std::error::Error>> {
    let cases = [
        (
            concat!(
                "event: response.incomplete\n",
                "data: {\"type\":\"response.incomplete\",\"response\":{\"status\":\"incomplete\",\"incomplete_details\":{\"reason\":\"max_output_tokens\"}}}\n\n"
            ),
            Ok(AssistantStopReason::Length),
        ),
        (
            concat!(
                "event: response.failed\n",
                "data: {\"type\":\"response.failed\",\"response\":{\"status\":\"failed\",\"error\":{\"code\":\"rate_limit_exceeded\",\"message\":\"slow down\"}}}\n\n"
            ),
            Err(ModelProviderErrorKind::Retryable),
        ),
        (
            concat!(
                "event: error\n",
                "data: {\"type\":\"error\",\"code\":\"insufficient_quota\",\"message\":\"exceeded your current quota\"}\n\n"
            ),
            Err(ModelProviderErrorKind::Fatal),
        ),
        (
            concat!(
                "event: response.output_item.added\n",
                "data: {\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{\"id\":\"fc_1\",\"call_id\":\"c1\",\"type\":\"function_call\",\"name\":\"bash\",\"arguments\":\"{\"}}\n\n",
                "event: response.completed\n",
                "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\"}}\n\n"
            ),
            Err(ModelProviderErrorKind::Retryable),
        ),
        (
            concat!(
                "event: response.output_item.added\n",
                "data: {\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{\"id\":\"m1\",\"type\":\"message\",\"role\":\"assistant\",\"content\":[]}}\n\n"
            ),
            Err(ModelProviderErrorKind::Retryable),
        ),
    ];

    for (sse, expected) in cases {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let server = tokio::spawn(serve_sse_once(listener, sse.to_owned()));
        let provider = OpenAiResponsesProvider::new(OpenAiConfig::new(
            format!("http://{addr}/v1"),
            None,
            "openai/gpt-6-luna",
        )?)?;
        let request = ModelRequest::new(
            ModelRef::try_new("openai", "gpt-6-luna")?,
            vec![ModelMessage::user_text("hi")],
        );
        let (_events, sink) = recording_sink();
        let result = provider
            .complete_streaming(&request, &default_options(), sink)
            .await;
        server.await??;
        assert_error_mode_case(&result, expected);
    }
    Ok(())
}

fn assert_redirect_404_and_200_json(
    redirect_res: &Result<ModelResponse, ModelProviderError>,
    target_timed_out: bool,
    r404: &Result<ModelResponse, ModelProviderError>,
    r200: &Result<ModelResponse, ModelProviderError>,
) {
    assert!(
        redirect_res
            .as_ref()
            .is_err_and(|e| e.kind() == ModelProviderErrorKind::Fatal),
        "redirect must fail as Fatal, got: {redirect_res:?}"
    );
    assert!(target_timed_out, "redirect target must never be contacted");
    assert!(
        matches!(r404, Err(ModelProviderError::Fatal { .. })),
        "non-model 404 must be Fatal, got: {r404:?}"
    );
    assert!(
        r200.as_ref()
            .is_err_and(|e| e.kind() == ModelProviderErrorKind::Retryable),
        "HTTP 200 application/json error must be classified, got: {r200:?}"
    );
}

#[tokio::test]
async fn responses_api_blocks_redirect_and_handles_http_404_and_200_json()
-> Result<(), Box<dyn std::error::Error>> {
    let target = TcpListener::bind("127.0.0.1:0").await?;
    let target_addr = target.local_addr()?;
    let redirect = TcpListener::bind("127.0.0.1:0").await?;
    let redirect_addr = redirect.local_addr()?;

    let target_task = tokio::spawn(async move {
        tokio::time::timeout(Duration::from_millis(15), target.accept()).await
    });
    let redirect_task = tokio::spawn(async move {
        let (mut socket, _) = redirect.accept().await?;
        let _req = read_http_request(&mut socket).await?;
        let resp = format!(
            "HTTP/1.1 302 Found\r\nLocation: http://{target_addr}/x\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        );
        socket.write_all(resp.as_bytes()).await?;
        socket.shutdown().await?;
        Ok::<(), std::io::Error>(())
    });

    let provider = OpenAiResponsesProvider::new(OpenAiConfig::new(
        format!("http://{redirect_addr}/v1"),
        Some("sk-sec".to_owned()),
        "openai/gpt-6-luna",
    )?)?;
    let request = ModelRequest::new(
        ModelRef::try_new("openai", "gpt-6-luna")?,
        vec![ModelMessage::user_text("hi")],
    );
    let (_events, sink) = recording_sink();
    let res = provider
        .complete_streaming(&request, &default_options(), sink)
        .await;
    redirect_task.await??;
    let target_timed_out = target_task.await?.is_err();

    let l404 = TcpListener::bind("127.0.0.1:0").await?;
    let a404 = l404.local_addr()?;
    let s404 = tokio::spawn(serve_http_error(
        l404,
        "404 Not Found",
        "",
        "{\"error\":{\"message\":\"route not found\"}}",
    ));
    let p404 = OpenAiResponsesProvider::new(OpenAiConfig::new(
        format!("http://{a404}/v1"),
        None,
        "openai/gpt-6-luna",
    )?)?;
    let (_e404, sink404) = recording_sink();
    let r404 = p404
        .complete_streaming(&request, &default_options(), sink404)
        .await;
    s404.await??;

    let l200 = TcpListener::bind("127.0.0.1:0").await?;
    let a200 = l200.local_addr()?;
    let s200 = tokio::spawn(serve_http_error(
        l200,
        "200 OK",
        "",
        "{\"error\":{\"code\":\"rate_limit_exceeded\",\"message\":\"busy\"}}",
    ));
    let p200 = OpenAiResponsesProvider::new(OpenAiConfig::new(
        format!("http://{a200}/v1"),
        None,
        "openai/gpt-6-luna",
    )?)?;
    let (_e200, sink200) = recording_sink();
    let r200 = p200
        .complete_streaming(&request, &default_options(), sink200)
        .await;
    s200.await??;

    assert_redirect_404_and_200_json(&res, target_timed_out, &r404, &r200);
    Ok(())
}

fn assert_default_reasoning_and_sanitized_call_id(json: &serde_json::Value) {
    assert_eq!(
        json.get("include"),
        Some(&serde_json::json!(["reasoning.encrypted_content"])),
        "store=false reasoning model must include encrypted_content even without thinking_level"
    );
    assert!(
        json.get("reasoning").is_none(),
        "absent thinking_level must not fabricate reasoning effort"
    );
    let find_call_id = |kind: &str| {
        json.get("input")
            .and_then(serde_json::Value::as_array)
            .and_then(|items| {
                items.iter().find_map(|item| {
                    (item.get("type").and_then(serde_json::Value::as_str) == Some(kind))
                        .then(|| item.get("call_id").and_then(serde_json::Value::as_str))
                        .flatten()
                })
            })
    };
    let call_id = find_call_id("function_call");
    let output_call_id = find_call_id("function_call_output");
    assert!(
        call_id.is_some_and(|id| id.len() <= 64
            && id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')),
        "foreign call_id must be sanitized to <=64 safe chars: {call_id:?}"
    );
    assert_eq!(
        call_id, output_call_id,
        "function_call.call_id and function_call_output.call_id must match identically"
    );
}

#[tokio::test]
async fn responses_default_reasoning_include_and_call_id_sanitization()
-> Result<(), Box<dyn std::error::Error>> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let sse = concat!(
        "event: response.completed\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_2\",\"model\":\"gpt-6-luna\",\"status\":\"completed\",\"output\":[]}}\n\n"
    );
    let server = tokio::spawn(serve_sse_once(listener, sse.to_owned()));
    let provider = OpenAiResponsesProvider::new(
        OpenAiConfig::new(format!("http://{addr}/v1"), None, "openai/gpt-6-luna")?
            .with_supports_reasoning(false),
    )?;
    let foreign_id = format!("toolu:foreign/call!{}", "z".repeat(70));
    let request = ModelRequest::new(
        ModelRef::try_new("openai", "gpt-6-luna")?,
        vec![
            ModelMessage::Assistant(AssistantMessage {
                api: "anthropic-messages".to_owned(),
                provider: "anthropic".to_owned(),
                model: "claude".to_owned(),
                content: vec![AssistantContentBlock::ToolCall(ToolCallBlock::new(
                    foreign_id.clone(),
                    "read",
                    JsonObject::new(),
                ))],
                usage: ModelUsage::default(),
                stop_reason: AssistantStopReason::ToolUse,
                thinking_level: None,
                deferred: None,
                error_message: None,
                duration_ms: None,
            }),
            ModelMessage::ToolResult(ToolResultMessage {
                tool_call_id: foreign_id,
                tool_name: "read".to_owned(),
                content: vec![ToolResultContentBlock::text("ok")],
                details: None,
                usage: None,
                is_error: false,
                duration_ms: None,
            }),
        ],
    );
    let (_events, sink) = recording_sink();
    let _resp = provider
        .complete_streaming(&request, &default_options(), sink)
        .await?;
    let raw_req = server.await??;
    let json: serde_json::Value = serde_json::from_str(extract_http_body(&raw_req))?;
    assert_default_reasoning_and_sanitized_call_id(&json);
    Ok(())
}
