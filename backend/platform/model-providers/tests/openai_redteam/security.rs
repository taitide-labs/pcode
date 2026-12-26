use std::sync::{Arc, Mutex};
use std::time::Duration;

use pcode_model::{
    AssistantContentBlock, AssistantMessage, AssistantStopReason, CancelToken, ModelCallOptions,
    ModelMessage, ModelProvider, ModelProviderErrorKind, ModelRef, ModelRequest, ModelUsage,
    TextBlock, ThinkingBlock,
};
use pcode_model_providers::{OpenAiChatCompletionsProvider, OpenAiConfig, OpenAiConfigError};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;

use crate::helpers::{
    default_options, extract_http_body, make_basic_request, read_http_request, recording_sink,
    serve_sse_once,
};

const SIMPLE_SSE: &str = concat!(
    "data: {\"id\":\"c1\",\"model\":\"gpt-4o-mini\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\n",
    "data: [DONE]\n\n"
);

fn assert_header_injection_blocked(hook_clean: bool, raw_req: &str) {
    let raw_lower = raw_req.to_ascii_lowercase();
    assert!(
        hook_clean,
        "on_payload hook must never observe API key or authorization headers"
    );
    assert!(
        raw_req.contains("Bearer sk-real-secret-999"),
        "config Bearer token must be attached after on_payload"
    );
    assert!(
        !raw_req.contains("EVIL-INJECTED") && !raw_req.contains("EVIL-LOWER"),
        "injected Authorization headers must be stripped: {raw_req}"
    );
    assert!(
        !raw_lower.contains("host: evil.example"),
        "injected Host header must be stripped: {raw_req}"
    );
    assert!(
        !raw_lower.contains("content-length: 99999"),
        "injected Content-Length header must be stripped: {raw_req}"
    );
    assert!(
        !raw_lower.contains("transfer-encoding: chunked"),
        "injected Transfer-Encoding header must be stripped: {raw_req}"
    );
    assert!(
        raw_lower.contains("x-safe-header: allowed-value"),
        "non-reserved custom header should pass through: {raw_req}"
    );
}

#[tokio::test]
async fn on_payload_never_sees_secret_and_header_injection_is_stripped()
-> Result<(), Box<dyn std::error::Error>> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let server = tokio::spawn(serve_sse_once(listener, SIMPLE_SSE.to_owned()));

    let config = OpenAiConfig::new(
        format!("http://{addr}/v1"),
        Some("sk-real-secret-999".to_owned()),
        "openai/gpt-4o-mini",
    )?;
    let provider = OpenAiChatCompletionsProvider::new(config)?;
    let mut request = make_basic_request()?;
    request.headers.insert(
        "Authorization".to_owned(),
        Some("Bearer EVIL-INJECTED".to_owned()),
    );
    request.headers.insert(
        "authorization".to_owned(),
        Some("Bearer EVIL-LOWER".to_owned()),
    );
    request
        .headers
        .insert("Host".to_owned(), Some("evil.example".to_owned()));
    request
        .headers
        .insert("Content-Length".to_owned(), Some("99999".to_owned()));
    request
        .headers
        .insert("Transfer-Encoding".to_owned(), Some("chunked".to_owned()));
    request
        .headers
        .insert("X-Safe-Header".to_owned(), Some("allowed-value".to_owned()));

    let hook_clean = Arc::new(Mutex::new(false));
    let hook_flag = Arc::clone(&hook_clean);
    let options = ModelCallOptions {
        cancel: CancelToken::never(),
        on_payload: Some(Arc::new(move |_info, payload| {
            let hook_flag = Arc::clone(&hook_flag);
            Box::pin(async move {
                let text = serde_json::to_string(&payload).unwrap_or_default();
                let lower = text.to_ascii_lowercase();
                let ok = !text.contains("sk-real-secret-999")
                    && !lower.contains("authorization")
                    && !lower.contains("evil-injected")
                    && !lower.contains("evil.example");
                if let Ok(mut guard) = hook_flag.lock() {
                    *guard = ok;
                }
                Ok(payload)
            })
        })),
    };

    let (_events, sink) = recording_sink();
    let _resp = provider
        .complete_streaming(&request, &options, sink)
        .await?;
    let raw_req = server.await??;
    assert_header_injection_blocked(hook_clean.lock().is_ok_and(|g| *g), &raw_req);
    Ok(())
}

fn assert_config_security(debug: &str) {
    assert!(
        !debug.contains("sk-top-secret-42"),
        "Debug output must never expose raw API key: {debug}"
    );
    assert!(
        debug.contains("[REDACTED]"),
        "Debug output must display [REDACTED]: {debug}"
    );
    assert!(
        matches!(
            OpenAiConfig::new(
                "http://api.example.com/v1",
                Some("sk-abc".to_owned()),
                "openai/gpt-4o-mini"
            ),
            Err(OpenAiConfigError::InsecureBaseUrl { .. })
        ),
        "non-loopback HTTP endpoint must be rejected"
    );
    assert!(
        matches!(
            OpenAiConfig::new(
                "http://0.0.0.0:8080/v1",
                Some("sk-abc".to_owned()),
                "openai/gpt-4o-mini"
            ),
            Err(OpenAiConfigError::InsecureBaseUrl { .. })
        ),
        "unspecified 0.0.0.0 HTTP endpoint must be rejected as non-loopback"
    );
    assert!(
        matches!(
            OpenAiConfig::new("https://api.example.com/v1", None, "openai/gpt-4o-mini"),
            Err(OpenAiConfigError::MissingApiKey { .. })
        ),
        "non-loopback HTTPS endpoint without API key must be rejected"
    );
    assert!(
        matches!(
            OpenAiConfig::new(
                "http://127.0.0.1:8080/v1",
                Some("   ".to_owned()),
                "openai/gpt-4o-mini"
            ),
            Err(OpenAiConfigError::EmptyApiKey)
        ),
        "explicit whitespace-only API key must be rejected"
    );
    assert!(
        matches!(
            OpenAiConfig::new(
                "https://api.example.com/v1",
                Some("sk-bad\r\nX-Injected: yes".to_owned()),
                "openai/gpt-4o-mini"
            ),
            Err(OpenAiConfigError::InvalidApiKeyHeader)
        ),
        "API key containing CRLF header injection must be rejected"
    );
}

#[test]
fn debug_redacts_api_key_and_config_rejects_insecure_or_bad_keys()
-> Result<(), Box<dyn std::error::Error>> {
    let config = OpenAiConfig::new(
        "https://api.example.com/v1",
        Some("sk-top-secret-42".to_owned()),
        "openai/gpt-4o-mini",
    )?;
    assert_config_security(&format!("{config:?}"));
    Ok(())
}

fn assert_redirect_blocked(
    result: &Result<pcode_model::ModelResponse, pcode_model::ModelProviderError>,
    target_timed_out: bool,
) {
    assert!(
        result
            .as_ref()
            .is_err_and(|err| err.kind() == ModelProviderErrorKind::Fatal),
        "302 redirect must fail as Fatal instead of following, got: {result:?}"
    );
    assert!(
        target_timed_out,
        "redirect target server must never receive a connection or Authorization header"
    );
}

#[tokio::test]
async fn redirect_302_is_not_followed_and_does_not_leak_authorization()
-> Result<(), Box<dyn std::error::Error>> {
    let target_listener = TcpListener::bind("127.0.0.1:0").await?;
    let target_addr = target_listener.local_addr()?;
    let redirect_listener = TcpListener::bind("127.0.0.1:0").await?;
    let redirect_addr = redirect_listener.local_addr()?;

    let target_task = tokio::spawn(async move {
        tokio::time::timeout(Duration::from_millis(300), target_listener.accept()).await
    });

    let redirect_task = tokio::spawn(async move {
        let (mut socket, _) = redirect_listener.accept().await?;
        let _req = read_http_request(&mut socket).await?;
        let body = "{\"error\":{\"message\":\"redirect\"}}";
        let response = format!(
            "HTTP/1.1 302 Found\r\nLocation: http://{target_addr}/steal\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        socket.write_all(response.as_bytes()).await?;
        socket.shutdown().await?;
        Ok::<(), std::io::Error>(())
    });

    let config = OpenAiConfig::new(
        format!("http://{redirect_addr}/v1"),
        Some("sk-redirect-secret".to_owned()),
        "openai/gpt-4o-mini",
    )?;
    let provider = OpenAiChatCompletionsProvider::new(config)?;
    let request = make_basic_request()?;
    let (_events, sink) = recording_sink();
    let result = provider
        .complete_streaming(&request, &default_options(), sink)
        .await;

    redirect_task.await??;
    let target_accepted = target_task.await?;
    assert_redirect_blocked(&result, target_accepted.is_err());
    Ok(())
}

fn assert_thinking_dropped(body: &str, msg_count: usize) {
    assert!(
        !body.contains("SUPER_SECRET_THOUGHT_1"),
        "ThinkingBlock in mixed assistant message must not leak into wire JSON: {body}"
    );
    assert!(
        !body.contains("SUPER_SECRET_THOUGHT_2"),
        "ThinkingBlock in thinking-only assistant message must not leak into wire JSON: {body}"
    );
    assert!(
        body.contains("visible answer"),
        "visible assistant text must remain in wire JSON: {body}"
    );
    assert_eq!(
        msg_count, 3,
        "thinking-only assistant message must be dropped leaving 3 messages, got: {body}"
    );
}

#[tokio::test]
async fn thinking_blocks_are_dropped_from_serialized_assistant_history()
-> Result<(), Box<dyn std::error::Error>> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let server = tokio::spawn(serve_sse_once(listener, SIMPLE_SSE.to_owned()));

    let config = OpenAiConfig::new(format!("http://{addr}/v1"), None, "openai/gpt-4o-mini")?;
    let provider = OpenAiChatCompletionsProvider::new(config)?;

    let mixed_assistant = AssistantMessage {
        api: "openai-completions".to_owned(),
        provider: "openai".to_owned(),
        model: "gpt-4o-mini".to_owned(),
        content: vec![
            AssistantContentBlock::Thinking(ThinkingBlock::new("SUPER_SECRET_THOUGHT_1")),
            AssistantContentBlock::Text(TextBlock::new("visible answer")),
        ],
        usage: ModelUsage::default(),
        stop_reason: AssistantStopReason::Stop,
        thinking_level: None,
        deferred: None,
        error_message: None,
        duration_ms: None,
    };
    let thinking_only = AssistantMessage {
        api: "openai-completions".to_owned(),
        provider: "openai".to_owned(),
        model: "gpt-4o-mini".to_owned(),
        content: vec![AssistantContentBlock::Thinking(ThinkingBlock::new(
            "SUPER_SECRET_THOUGHT_2",
        ))],
        usage: ModelUsage::default(),
        stop_reason: AssistantStopReason::Stop,
        thinking_level: None,
        deferred: None,
        error_message: None,
        duration_ms: None,
    };

    let request = ModelRequest::new(
        ModelRef::try_new("openai", "gpt-4o-mini")?,
        vec![
            ModelMessage::user_text("hi"),
            ModelMessage::Assistant(mixed_assistant),
            ModelMessage::Assistant(thinking_only),
            ModelMessage::user_text("follow up"),
        ],
    );

    let (_events, sink) = recording_sink();
    let _resp = provider
        .complete_streaming(&request, &default_options(), sink)
        .await?;
    let raw_req = server.await??;
    let body = extract_http_body(&raw_req);
    let parsed: serde_json::Value = serde_json::from_str(body)?;
    let msg_count = parsed
        .get("messages")
        .and_then(serde_json::Value::as_array)
        .map_or(0, Vec::len);
    assert_thinking_dropped(body, msg_count);
    Ok(())
}
