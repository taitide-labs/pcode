use std::path::PathBuf;
use std::process::{Command, Output};
use std::sync::atomic::{AtomicU64, Ordering};

use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

static TEST_DIR_SEQ: AtomicU64 = AtomicU64::new(0);

pub(crate) fn temp_dir(label: &str) -> Result<PathBuf, Box<dyn std::error::Error>> {
    let seq = TEST_DIR_SEQ.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id();
    let dir = std::env::temp_dir().join(format!("pcode-cli-rt-{label}-{pid}-{seq}"));
    if dir.exists() {
        std::fs::remove_dir_all(&dir)?;
    }
    std::fs::create_dir_all(&dir)?;
    Ok(dir)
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

pub(crate) async fn write_sse_response(stream: &mut TcpStream, body: &str) -> std::io::Result<()> {
    let response = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(response.as_bytes()).await?;
    stream.shutdown().await
}

pub(crate) async fn write_error_response(
    stream: &mut TcpStream,
    status_line: &str,
    body: &str,
) -> std::io::Result<()> {
    let response = format!(
        "HTTP/1.1 {status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(response.as_bytes()).await?;
    stream.shutdown().await
}

pub(crate) async fn serve_sequence(
    listener: TcpListener,
    responses: Vec<(&'static str, String)>,
) -> std::io::Result<Vec<String>> {
    let mut captured = Vec::with_capacity(responses.len());
    for (status, body) in responses {
        let (mut socket, _) = listener.accept().await?;
        let req = read_http_request(&mut socket).await?;
        captured.push(req);
        if status == "200" {
            write_sse_response(&mut socket, &body).await?;
        } else {
            write_error_response(&mut socket, status, &body).await?;
        }
    }
    Ok(captured)
}

pub(crate) async fn run_cli(
    args: Vec<String>,
    base_url: Option<String>,
    api_key: Option<String>,
    extra_env: Vec<(&'static str, &'static str)>,
) -> Result<Output, Box<dyn std::error::Error>> {
    let bin = env!("CARGO_BIN_EXE_pcode-cli");
    let output = tokio::task::spawn_blocking(move || {
        let mut cmd = Command::new(bin);
        cmd.args(&args);
        cmd.env_remove("OPENAI_BASE_URL");
        cmd.env_remove("OPENAI_API_KEY");
        cmd.env_remove("PCODE_MODEL");
        if let Some(url) = base_url {
            cmd.env("OPENAI_BASE_URL", url);
        }
        if let Some(key) = api_key {
            cmd.env("OPENAI_API_KEY", key);
        }
        for (k, v) in extra_env {
            cmd.env(k, v);
        }
        cmd.output()
    })
    .await??;
    Ok(output)
}

pub(crate) fn parse_jsonl(stdout: &[u8]) -> Result<Vec<Value>, Box<dyn std::error::Error>> {
    let text = String::from_utf8(stdout.to_vec())?;
    let events = text
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(serde_json::from_str)
        .collect::<Result<Vec<Value>, _>>()?;
    Ok(events)
}

pub(crate) fn sse_tool_call(id: &str, call_id: &str, name: &str, args_json: &str) -> String {
    let encoded_args = serde_json::to_string(args_json).unwrap_or_default();
    format!(
        "data: {{\"id\":\"{id}\",\"model\":\"gpt-4o-mini\",\"choices\":[{{\"index\":0,\"delta\":{{\"role\":\"assistant\",\"tool_calls\":[{{\"index\":0,\"id\":\"{call_id}\",\"type\":\"function\",\"function\":{{\"name\":\"{name}\",\"arguments\":{encoded_args}}}}}]}},\"finish_reason\":\"tool_calls\"}}]}}\n\ndata: {{\"id\":\"{id}\",\"choices\":[],\"usage\":{{\"prompt_tokens\":10,\"completion_tokens\":5,\"total_tokens\":15}}}}\n\ndata: [DONE]\n\n"
    )
}

pub(crate) fn sse_text(id: &str, text: &str) -> String {
    let encoded_text = serde_json::to_string(text).unwrap_or_default();
    format!(
        "data: {{\"id\":\"{id}\",\"model\":\"gpt-4o-mini\",\"choices\":[{{\"index\":0,\"delta\":{{\"role\":\"assistant\",\"content\":{encoded_text}}},\"finish_reason\":\"stop\"}}]}}\n\ndata: {{\"id\":\"{id}\",\"choices\":[],\"usage\":{{\"prompt_tokens\":20,\"completion_tokens\":8,\"total_tokens\":28}}}}\n\ndata: [DONE]\n\n"
    )
}
