use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use pcode_cli::{CliArgs, OutputMode, run_with_openai_config_and_io};
use pcode_model_providers::OpenAiConfig;
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

static TEST_DIR_SEQ: AtomicU64 = AtomicU64::new(0);

const SSE_TURN_1_WRITE: &str = concat!(
    "data: {\"id\":\"chatcmpl-1\",\"model\":\"gpt-4o-mini\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"tool_calls\":[{\"index\":0,\"id\":\"call_write_1\",\"type\":\"function\",\"function\":{\"name\":\"write\",\"arguments\":\"{\\\"path\\\":\\\"hello.txt\\\",\\\"content\\\":\\\"hello skeleton\\\"}\"}}]},\"finish_reason\":\"tool_calls\"}]}\n\n",
    "data: {\"id\":\"chatcmpl-1\",\"choices\":[],\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":8,\"total_tokens\":18}}\n\n",
    "data: [DONE]\n\n"
);

const SSE_TURN_2_DONE: &str = concat!(
    "data: {\"id\":\"chatcmpl-2\",\"model\":\"gpt-4o-mini\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"Created hello.txt.\"},\"finish_reason\":\"stop\"}]}\n\n",
    "data: {\"id\":\"chatcmpl-2\",\"choices\":[],\"usage\":{\"prompt_tokens\":20,\"completion_tokens\":5,\"total_tokens\":25}}\n\n",
    "data: [DONE]\n\n"
);

fn temp_dir(label: &str) -> Result<PathBuf, Box<dyn std::error::Error>> {
    let seq = TEST_DIR_SEQ.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id();
    let dir = std::env::temp_dir().join(format!("pcode-cli-{label}-{pid}-{seq}"));
    if dir.exists() {
        std::fs::remove_dir_all(&dir)?;
    }
    std::fs::create_dir_all(&dir)?;
    Ok(dir)
}

async fn read_http_request(stream: &mut TcpStream) -> std::io::Result<String> {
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

async fn write_sse_response(stream: &mut TcpStream, body: &str) -> std::io::Result<()> {
    let response = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(response.as_bytes()).await?;
    stream.shutdown().await
}

fn assert_smoke_outcome(
    first_req: &str,
    second_req: &str,
    written: &str,
    db_path: &std::path::Path,
    stderr: &[u8],
    events: &[Value],
    raw_output: &str,
) {
    assert!(
        first_req.contains("\"write\""),
        "first model request must expose coding-std write tool"
    );
    assert!(
        second_req.contains("wrote 14 bytes to hello.txt"),
        "second model request must contain tool result from write tool, got: {second_req}"
    );
    assert_eq!(written, "hello skeleton", "write tool must persist file");
    assert!(db_path.exists(), "SQLite session database must be created");
    assert!(stderr.is_empty(), "expected empty stderr on happy path");
    assert!(
        events.len() >= 3,
        "expected session_started, assistant_message, and turn_completed events, got: {raw_output}"
    );
    assert_eq!(
        events
            .first()
            .and_then(|v| v.get("type"))
            .and_then(Value::as_str),
        Some("session_started"),
        "first event must be session_started"
    );
    assert_eq!(
        events
            .last()
            .and_then(|v| v.get("type"))
            .and_then(Value::as_str),
        Some("turn_completed"),
        "last event must be turn_completed"
    );
    assert_eq!(
        events
            .last()
            .and_then(|v| v.get("text"))
            .and_then(Value::as_str),
        Some("Created hello.txt."),
        "turn_completed must include final assistant text"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_executes_write_tool_and_emits_json_events() -> Result<(), Box<dyn std::error::Error>> {
    let workspace = temp_dir("smoke")?;
    let db_path = workspace.join("session.sqlite");

    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;

    let server = tokio::spawn(async move {
        let (mut first_sock, _) = listener.accept().await?;
        let first_req = read_http_request(&mut first_sock).await?;
        write_sse_response(&mut first_sock, SSE_TURN_1_WRITE).await?;

        let (mut second_sock, _) = listener.accept().await?;
        let second_req = read_http_request(&mut second_sock).await?;
        write_sse_response(&mut second_sock, SSE_TURN_2_DONE).await?;
        Ok::<(String, String), std::io::Error>((first_req, second_req))
    });

    let config = OpenAiConfig::new(format!("http://{addr}/v1"), None, "openai/gpt-4o-mini")?;
    let args = CliArgs {
        prompt: Some("Create hello.txt".to_owned()),
        mode: OutputMode::Json,
        cwd: workspace.clone(),
        db: Some(db_path.clone()),
        trust: true,
        ..CliArgs::default()
    };

    let mut stdout = Vec::new();
    let mut stderr = Vec::new();
    run_with_openai_config_and_io(&args, config, &mut stdout, &mut stderr).await?;
    let (first_req, second_req) = server.await??;

    let written = std::fs::read_to_string(workspace.join("hello.txt"))?;
    let output = String::from_utf8(stdout)?;
    let events: Vec<Value> = output
        .lines()
        .map(serde_json::from_str)
        .collect::<Result<_, _>>()?;
    assert_smoke_outcome(
        &first_req,
        &second_req,
        &written,
        &db_path,
        &stderr,
        &events,
        &output,
    );

    let _ignored = std::fs::remove_dir_all(&workspace);
    Ok(())
}
