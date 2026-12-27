use std::sync::Arc;
use std::time::{Duration, Instant};

use pcode_contracts_core::CancelSignal;
use pcode_model::{
    CancelToken, ModelCallOptions, ModelProvider, ModelProviderError, ModelProviderErrorKind,
};
use pcode_model_providers::{OpenAiChatCompletionsProvider, OpenAiConfig};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;

use crate::helpers::{
    ManualCancel, default_options, make_basic_request, read_http_request, recording_sink,
    serve_http_error, serve_sse_once,
};

fn assert_http_error_case(
    status: &str,
    err: Option<&ModelProviderError>,
    expected_kind: ModelProviderErrorKind,
    expected_detail_substr: Option<&str>,
) {
    assert!(
        err.is_some_and(|e| e.kind() == expected_kind),
        "status `{status}` must map to {expected_kind:?}, got: {err:?}"
    );
    if let Some(substr) = expected_detail_substr {
        assert!(
            err.and_then(ModelProviderError::detail)
                .is_some_and(|d| d.contains(substr)),
            "status `{status}` detail must contain `{substr}`, got: {err:?}"
        );
    }
    if status.starts_with("404") {
        assert!(
            matches!(err, Some(ModelProviderError::ModelNotFound { .. })),
            "404 must produce ModelProviderError::ModelNotFound, got: {err:?}"
        );
    }
}

fn assert_cancelled_promptly(
    result: &Result<pcode_model::ModelResponse, ModelProviderError>,
    elapsed: Duration,
    phase: &str,
) {
    assert!(
        matches!(result, Err(ModelProviderError::Cancelled)),
        "{phase} must return Cancelled, got: {result:?}"
    );
    assert!(
        elapsed < Duration::from_secs(1),
        "cancellation during {phase} must finish in <1s, took {elapsed:?}"
    );
}

fn assert_usage_pair(normal: &pcode_model::ModelUsage, overflow: &pcode_model::ModelUsage) {
    assert_eq!(
        normal.input_tokens, 60,
        "input_tokens must subtract cached_tokens"
    );
    assert_eq!(
        normal.cache_read_tokens, 40,
        "cache_read_tokens must preserve cached_tokens"
    );
    assert_eq!(
        overflow.input_tokens, 0,
        "cached_tokens > prompt_tokens must saturate input_tokens to 0"
    );
    assert_eq!(
        overflow.cache_read_tokens, 50,
        "cache_read_tokens must still record cached_tokens"
    );
}

#[tokio::test]
async fn http_error_mapping_preserves_retry_after_and_classifies_statuses()
-> Result<(), Box<dyn std::error::Error>> {
    let cases = [
        (
            "429 Too Many Requests",
            "Retry-After: 7\r\n",
            "{\"error\":{\"code\":\"rate_limit\",\"message\":\"slow down\"}}",
            ModelProviderErrorKind::Retryable,
            Some("7s"),
        ),
        (
            "503 Service Unavailable",
            "",
            "{\"error\":{\"message\":\"overloaded\"}}",
            ModelProviderErrorKind::Retryable,
            None,
        ),
        (
            "400 Bad Request",
            "",
            "{\"error\":{\"code\":\"context_length_exceeded\",\"message\":\"too long\"}}",
            ModelProviderErrorKind::ContextOverflow,
            None,
        ),
        (
            "404 Not Found",
            "",
            "{\"error\":{\"message\":\"missing model\"}}",
            ModelProviderErrorKind::MissingModel,
            None,
        ),
        (
            "401 Unauthorized",
            "",
            "{\"error\":{\"message\":\"bad key\"}}",
            ModelProviderErrorKind::Fatal,
            None,
        ),
        (
            "403 Forbidden",
            "",
            "{\"error\":{\"message\":\"denied\"}}",
            ModelProviderErrorKind::Fatal,
            None,
        ),
    ];

    for (status, extra_headers, body, expected_kind, expected_detail_substr) in cases {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let server = tokio::spawn(serve_http_error(listener, status, extra_headers, body));

        let config = OpenAiConfig::new(format!("http://{addr}/v1"), None, "openai/gpt-4o-mini")?;
        let provider = OpenAiChatCompletionsProvider::new(config)?;
        let request = make_basic_request()?;
        let (_events, sink) = recording_sink();
        let err = provider
            .complete_streaming(&request, &default_options(), sink)
            .await
            .err();
        server.await??;

        assert_http_error_case(status, err.as_ref(), expected_kind, expected_detail_substr);
    }
    Ok(())
}

#[tokio::test]
async fn cancel_token_aborts_stalled_headers_promptly() -> Result<(), Box<dyn std::error::Error>> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await?;
        let _req = read_http_request(&mut socket).await?;
        tokio::time::sleep(Duration::from_secs(10)).await;
        Ok::<(), std::io::Error>(())
    });

    let config = OpenAiConfig::new(format!("http://{addr}/v1"), None, "openai/gpt-4o-mini")?;
    let provider = OpenAiChatCompletionsProvider::new(config)?;
    let request = make_basic_request()?;
    let manual = Arc::new(ManualCancel::default());
    let trigger = Arc::clone(&manual);
    let signal: Arc<dyn CancelSignal> = manual;
    let cancel = CancelToken::from_signal(signal);
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(80)).await;
        trigger.cancel();
    });

    let options = ModelCallOptions {
        cancel,
        on_payload: None,
    };
    let (_events, sink) = recording_sink();
    let started = Instant::now();
    let result = provider.complete_streaming(&request, &options, sink).await;
    let elapsed = started.elapsed();
    server.abort();

    assert_cancelled_promptly(&result, elapsed, "stalled headers");
    Ok(())
}

#[tokio::test]
async fn cancel_token_aborts_mid_stream_promptly() -> Result<(), Box<dyn std::error::Error>> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await?;
        let _req = read_http_request(&mut socket).await?;
        let chunk = "data: {\"id\":\"c1\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"},\"finish_reason\":null}]}\n\n";
        let headers = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n";
        socket.write_all(headers.as_bytes()).await?;
        let framed = format!("{:x}\r\n{chunk}\r\n", chunk.len());
        socket.write_all(framed.as_bytes()).await?;
        socket.flush().await?;
        tokio::time::sleep(Duration::from_secs(10)).await;
        Ok::<(), std::io::Error>(())
    });

    let config = OpenAiConfig::new(format!("http://{addr}/v1"), None, "openai/gpt-4o-mini")?;
    let provider = OpenAiChatCompletionsProvider::new(config)?;
    let request = make_basic_request()?;
    let manual = Arc::new(ManualCancel::default());
    let trigger = Arc::clone(&manual);
    let signal: Arc<dyn CancelSignal> = manual;
    let cancel = CancelToken::from_signal(signal);
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(80)).await;
        trigger.cancel();
    });

    let options = ModelCallOptions {
        cancel,
        on_payload: None,
    };
    let (_events, sink) = recording_sink();
    let started = Instant::now();
    let result = provider.complete_streaming(&request, &options, sink).await;
    let elapsed = started.elapsed();
    server.abort();

    assert_cancelled_promptly(&result, elapsed, "mid-stream stall");
    Ok(())
}

#[tokio::test]
async fn usage_cached_tokens_subtract_and_saturate_at_zero()
-> Result<(), Box<dyn std::error::Error>> {
    let normal_sse = concat!(
        "data: {\"id\":\"c1\",\"model\":\"gpt-4o-mini\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\n",
        "data: {\"id\":\"c1\",\"choices\":[],\"usage\":{\"prompt_tokens\":100,\"completion_tokens\":12,\"total_tokens\":112,\"prompt_tokens_details\":{\"cached_tokens\":40}}}\n\n",
        "data: [DONE]\n\n"
    );
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let server = tokio::spawn(serve_sse_once(listener, normal_sse.to_owned()));
    let provider = OpenAiChatCompletionsProvider::new(OpenAiConfig::new(
        format!("http://{addr}/v1"),
        None,
        "openai/gpt-4o-mini",
    )?)?;
    let (_events, sink) = recording_sink();
    let resp = provider
        .complete_streaming(&make_basic_request()?, &default_options(), sink)
        .await?;
    server.await??;

    let overflow_sse = concat!(
        "data: {\"id\":\"c2\",\"model\":\"gpt-4o-mini\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\n",
        "data: {\"id\":\"c2\",\"choices\":[],\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":5,\"total_tokens\":15,\"prompt_tokens_details\":{\"cached_tokens\":50}}}\n\n",
        "data: [DONE]\n\n"
    );
    let listener2 = TcpListener::bind("127.0.0.1:0").await?;
    let addr2 = listener2.local_addr()?;
    let server2 = tokio::spawn(serve_sse_once(listener2, overflow_sse.to_owned()));
    let provider2 = OpenAiChatCompletionsProvider::new(OpenAiConfig::new(
        format!("http://{addr2}/v1"),
        None,
        "openai/gpt-4o-mini",
    )?)?;
    let (_events2, sink2) = recording_sink();
    let resp2 = provider2
        .complete_streaming(&make_basic_request()?, &default_options(), sink2)
        .await?;
    server2.await??;

    assert_usage_pair(&resp.message.usage, &resp2.message.usage);
    Ok(())
}
