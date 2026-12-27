use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use pcode_contracts_core::{BoxFuture, CancelSignal};
use pcode_delta::{JsonObject, JsonValue};
use pcode_model::{
    CancelToken, ModelCallOptions, ModelMessage, ModelRef, ModelRequest, ModelStreamEvent,
    ModelStreamSink, ModelToolDeclaration,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;

#[derive(Debug, Default)]
pub(crate) struct ManualCancel {
    cancelled: AtomicBool,
    notify: Notify,
}

impl ManualCancel {
    pub(crate) fn cancel(&self) {
        self.cancelled.store(true, Ordering::SeqCst);
        self.notify.notify_waiters();
    }
}

impl CancelSignal for ManualCancel {
    fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst)
    }

    fn cancelled(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            loop {
                if self.cancelled.load(Ordering::SeqCst) {
                    return;
                }
                let notified = self.notify.notified();
                if self.cancelled.load(Ordering::SeqCst) {
                    return;
                }
                notified.await;
            }
        })
    }
}

pub(crate) async fn read_http_request(stream: &mut TcpStream) -> std::io::Result<String> {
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

pub(crate) async fn serve_sse_once(listener: TcpListener, body: String) -> std::io::Result<String> {
    let (mut socket, _) = listener.accept().await?;
    let raw_req = read_http_request(&mut socket).await?;
    let response = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    socket.write_all(response.as_bytes()).await?;
    socket.shutdown().await?;
    Ok(raw_req)
}

pub(crate) async fn serve_http_error(
    listener: TcpListener,
    status_line: &str,
    extra_headers: &str,
    body: &str,
) -> std::io::Result<String> {
    let (mut socket, _) = listener.accept().await?;
    let raw_req = read_http_request(&mut socket).await?;
    let response = format!(
        "HTTP/1.1 {status_line}\r\nContent-Type: application/json\r\n{extra_headers}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    socket.write_all(response.as_bytes()).await?;
    socket.shutdown().await?;
    Ok(raw_req)
}

pub(crate) fn make_basic_request() -> Result<ModelRequest, Box<dyn std::error::Error>> {
    let mut request = ModelRequest::new(
        ModelRef::try_new("openai", "gpt-4o-mini")?,
        vec![
            ModelMessage::system_text("You are helpful."),
            ModelMessage::user_text("Hello"),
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

pub(crate) fn recording_sink() -> (Arc<Mutex<Vec<ModelStreamEvent>>>, ModelStreamSink) {
    let events = Arc::new(Mutex::new(Vec::new()));
    let sink_events = Arc::clone(&events);
    let sink: ModelStreamSink = Arc::new(move |ev| {
        let sink_events = Arc::clone(&sink_events);
        Box::pin(async move {
            if let Ok(mut guard) = sink_events.lock() {
                guard.push(ev);
            }
        })
    });
    (events, sink)
}

pub(crate) fn default_options() -> ModelCallOptions {
    ModelCallOptions {
        cancel: CancelToken::never(),
        on_payload: None,
    }
}

pub(crate) fn extract_http_body(raw_req: &str) -> &str {
    raw_req
        .split_once("\r\n\r\n")
        .map_or(raw_req, |(_, body)| body)
}
