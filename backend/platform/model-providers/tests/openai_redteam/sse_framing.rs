use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use pcode_model::{AssistantContentBlock, ModelProvider, ModelProviderErrorKind, ModelStreamEvent};
use pcode_model_providers::{
    MAX_SSE_EVENT_BYTES, OpenAiChatCompletionsProvider, OpenAiConfig, SseEvent, SseParseError,
    SseParser,
};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;

use crate::helpers::{default_options, make_basic_request, read_http_request, recording_sink};

fn assert_eq_text(actual: &str, expected: &str, msg: &str) {
    assert_eq!(actual, expected, "{msg}");
}

fn assert_sse_events(actual: &[SseEvent], expected: &[SseEvent]) {
    assert_eq!(
        actual, expected,
        "SSE parser must strip split BOM, handle split CRLF, skip comments, and join multi-line data"
    );
}

fn assert_oversized_rejected(
    parser_err: &Result<Vec<SseEvent>, SseParseError>,
    tcp_result: &Result<pcode_model::ModelResponse, pcode_model::ModelProviderError>,
) {
    assert!(
        matches!(parser_err, Err(SseParseError::EventTooLarge { .. })),
        "SseParser must reject oversized single line, got: {parser_err:?}"
    );
    assert!(
        tcp_result
            .as_ref()
            .is_err_and(|e| e.kind() == ModelProviderErrorKind::Fatal),
        "oversized SSE event over TCP must fail cleanly as Fatal, got: {tcp_result:?}"
    );
}

fn assert_malformed_tools(response: &pcode_model::ModelResponse) {
    let first = response
        .message
        .content
        .first()
        .and_then(AssistantContentBlock::as_tool_call);
    assert!(
        first.is_some_and(|tc| tc.arguments.is_empty() && tc.arguments_error.is_some()),
        "truncated tool-call JSON must populate arguments_error without panic: {first:?}"
    );
    let second = response
        .message
        .content
        .get(1)
        .and_then(AssistantContentBlock::as_tool_call);
    assert!(
        second.is_some_and(|tc| tc.arguments.is_empty() && tc.arguments_error.is_some()),
        "non-object tool-call JSON must populate arguments_error without panic: {second:?}"
    );
}

fn assert_mid_stream_eof(
    result: &Result<pcode_model::ModelResponse, pcode_model::ModelProviderError>,
    conn_count: usize,
    saw_delta: bool,
) {
    assert!(
        result
            .as_ref()
            .is_err_and(|e| e.kind() == ModelProviderErrorKind::Retryable),
        "mid-stream EOF without finish_reason/[DONE] must return Retryable, got: {result:?}"
    );
    assert_eq!(
        conn_count, 1,
        "provider must not silently retry internally after emitting stream events"
    );
    assert!(
        saw_delta,
        "stream sink should have observed partial delta before EOF"
    );
}

#[tokio::test]
async fn multibyte_utf8_split_one_byte_per_tcp_chunk() -> Result<(), Box<dyn std::error::Error>> {
    let payload = "🚀中文🎉";
    let sse = format!(
        "data: {{\"id\":\"c1\",\"model\":\"gpt-4o-mini\",\"choices\":[{{\"index\":0,\"delta\":{{\"content\":\"{payload}\"}},\"finish_reason\":\"stop\"}}]}}\n\ndata: [DONE]\n\n"
    );
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;

    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await?;
        let _req = read_http_request(&mut socket).await?;
        let headers = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            sse.len()
        );
        socket.write_all(headers.as_bytes()).await?;
        socket.flush().await?;
        for byte in sse.as_bytes() {
            socket.write_all(std::slice::from_ref(byte)).await?;
            socket.flush().await?;
        }
        socket.shutdown().await?;
        Ok::<(), std::io::Error>(())
    });

    let config = OpenAiConfig::new(format!("http://{addr}/v1"), None, "openai/gpt-4o-mini")?;
    let provider = OpenAiChatCompletionsProvider::new(config)?;
    let request = make_basic_request()?;
    let (_events, sink) = recording_sink();
    let response = provider
        .complete_streaming(&request, &default_options(), sink)
        .await?;
    server.await??;

    assert_eq_text(
        &response.message.text_content(),
        payload,
        "1-byte TCP framing must preserve multi-byte UTF-8 without corruption",
    );
    Ok(())
}

#[test]
fn crlf_split_comments_multiline_data_and_utf8_bom() -> Result<(), Box<dyn std::error::Error>> {
    let mut parser = SseParser::default();
    let chunks: &[&[u8]] = &[
        b"\xEF",
        b"\xBB\xBF: keepalive comment\r",
        b"\nevent: delta\r",
        b"\ndata: line1\r",
        b"\ndata: line2\r",
        b"\n\r",
        b"\ndata: trailing",
    ];
    let mut events = Vec::new();
    for chunk in chunks {
        events.extend(parser.push(chunk)?);
    }
    if let Some(last) = parser.finish()? {
        events.push(last);
    }

    assert_sse_events(
        &events,
        &[
            SseEvent {
                event: Some("delta".to_owned()),
                data: "line1\nline2".to_owned(),
            },
            SseEvent {
                event: None,
                data: "trailing".to_owned(),
            },
        ],
    );
    Ok(())
}

#[tokio::test]
async fn oversized_sse_event_is_rejected_cleanly() -> Result<(), Box<dyn std::error::Error>> {
    let mut parser = SseParser::default();
    let oversized = vec![b'a'; MAX_SSE_EVENT_BYTES.saturating_add(16)];
    let parser_err = parser.push(&oversized);

    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let big_len = MAX_SSE_EVENT_BYTES.saturating_add(1024);

    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await?;
        let _req = read_http_request(&mut socket).await?;
        let prefix = b"data: ";
        let suffix = b"\n\n";
        let total = prefix
            .len()
            .saturating_add(big_len)
            .saturating_add(suffix.len());
        let headers = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {total}\r\nConnection: close\r\n\r\n"
        );
        socket.write_all(headers.as_bytes()).await?;
        socket.write_all(prefix).await?;
        let chunk = vec![b'x'; 64 * 1024];
        let mut sent = 0_usize;
        while sent < big_len {
            let take = chunk.len().min(big_len.saturating_sub(sent));
            if let Some(slice) = chunk.get(..take) {
                if socket.write_all(slice).await.is_err() {
                    break;
                }
                sent = sent.saturating_add(take);
            }
        }
        let _ignored = socket.write_all(suffix).await;
        Ok::<(), std::io::Error>(())
    });

    let config = OpenAiConfig::new(format!("http://{addr}/v1"), None, "openai/gpt-4o-mini")?;
    let provider = OpenAiChatCompletionsProvider::new(config)?;
    let request = make_basic_request()?;
    let (_events, sink) = recording_sink();
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        provider.complete_streaming(&request, &default_options(), sink),
    )
    .await?;
    drop(server);

    assert_oversized_rejected(&parser_err, &result);
    Ok(())
}

#[tokio::test]
async fn malformed_tool_call_json_captured_in_arguments_error()
-> Result<(), Box<dyn std::error::Error>> {
    let sse = concat!(
        "data: {\"id\":\"c1\",\"model\":\"gpt-4o-mini\",\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_bad\",\"type\":\"function\",\"function\":{\"name\":\"read\",\"arguments\":\"{\\\"path\\\":\"}}]},\"finish_reason\":null}]}\n\n",
        "data: {\"id\":\"c1\",\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":1,\"id\":\"call_arr\",\"type\":\"function\",\"function\":{\"name\":\"read\",\"arguments\":\"[1,2,3]\"}}]},\"finish_reason\":\"tool_calls\"}]}\n\n",
        "data: [DONE]\n\n"
    );
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let server = tokio::spawn(crate::helpers::serve_sse_once(listener, sse.to_owned()));

    let config = OpenAiConfig::new(format!("http://{addr}/v1"), None, "openai/gpt-4o-mini")?;
    let provider = OpenAiChatCompletionsProvider::new(config)?;
    let request = make_basic_request()?;
    let (_events, sink) = recording_sink();
    let response = provider
        .complete_streaming(&request, &default_options(), sink)
        .await?;
    server.await??;

    assert_malformed_tools(&response);
    Ok(())
}

#[tokio::test]
async fn mid_stream_eof_is_retryable_with_no_internal_retry()
-> Result<(), Box<dyn std::error::Error>> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let connections = Arc::new(AtomicUsize::new(0));
    let conn_server = Arc::clone(&connections);

    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await?;
        conn_server.fetch_add(1, Ordering::SeqCst);
        let _req = read_http_request(&mut socket).await?;
        let partial = "data: {\"id\":\"c1\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"half\"},\"finish_reason\":null}]}\n\n";
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{partial}",
            partial.len()
        );
        socket.write_all(response.as_bytes()).await?;
        socket.shutdown().await?;
        Ok::<(), std::io::Error>(())
    });

    let config = OpenAiConfig::new(format!("http://{addr}/v1"), None, "openai/gpt-4o-mini")?;
    let provider = OpenAiChatCompletionsProvider::new(config)?;
    let request = make_basic_request()?;
    let (events, sink) = recording_sink();
    let result = provider
        .complete_streaming(&request, &default_options(), sink)
        .await;
    server.await??;

    let saw_delta = events.lock().is_ok_and(|g| {
        g.iter()
            .any(|ev| matches!(ev, ModelStreamEvent::TextDelta { delta, .. } if delta == "half"))
    });
    assert_mid_stream_eof(&result, connections.load(Ordering::SeqCst), saw_delta);
    Ok(())
}
