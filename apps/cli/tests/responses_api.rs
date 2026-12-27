use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use pcode_cli::{CliArgs, OutputMode, parse_args, run_with_openai_config_and_io};
use pcode_model_providers::{OpenAiApiMode, OpenAiConfig};
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

static TEST_DIR_SEQ: AtomicU64 = AtomicU64::new(0);

const RESPONSES_TURN_1_WRITE: &str = concat!(
    "event: response.created\n",
    "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_1\",\"model\":\"gpt-6-luna\"}}\n\n",
    "event: response.output_item.added\n",
    "data: {\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{\"id\":\"msg_1\",\"type\":\"message\",\"role\":\"assistant\",\"content\":[]}}\n\n",
    "event: response.output_text.delta\n",
    "data: {\"type\":\"response.output_text.delta\",\"output_index\":0,\"delta\":\"Writing \"}\n\n",
    "event: response.output_item.done\n",
    "data: {\"type\":\"response.output_item.done\",\"output_index\":0,\"item\":{\"id\":\"msg_1\",\"type\":\"message\",\"role\":\"assistant\",\"status\":\"completed\",\"content\":[{\"type\":\"output_text\",\"text\":\"Writing \"}]}}\n\n",
    "event: response.output_item.added\n",
    "data: {\"type\":\"response.output_item.added\",\"output_index\":1,\"item\":{\"id\":\"fc_1\",\"call_id\":\"call_resp_write_1\",\"type\":\"function_call\",\"name\":\"write\",\"arguments\":\"\"}}\n\n",
    "event: response.function_call_arguments.delta\n",
    "data: {\"type\":\"response.function_call_arguments.delta\",\"output_index\":1,\"delta\":\"{\\\"path\\\":\\\"resp.txt\\\",\\\"content\\\":\\\"via responses\\\"}\"}\n\n",
    "event: response.output_item.done\n",
    "data: {\"type\":\"response.output_item.done\",\"output_index\":1,\"item\":{\"id\":\"fc_1\",\"call_id\":\"call_resp_write_1\",\"type\":\"function_call\",\"name\":\"write\",\"arguments\":\"{\\\"path\\\":\\\"resp.txt\\\",\\\"content\\\":\\\"via responses\\\"}\"}}\n\n",
    "event: response.completed\n",
    "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_1\",\"model\":\"gpt-6-luna\",\"status\":\"completed\",\"output\":[],\"usage\":{\"input_tokens\":14,\"output_tokens\":9,\"total_tokens\":23}}}\n\n"
);

const RESPONSES_TURN_2_DONE: &str = concat!(
    "event: response.created\n",
    "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_2\",\"model\":\"gpt-6-luna\"}}\n\n",
    "event: response.output_item.added\n",
    "data: {\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{\"id\":\"msg_2\",\"type\":\"message\",\"role\":\"assistant\",\"content\":[]}}\n\n",
    "event: response.output_text.delta\n",
    "data: {\"type\":\"response.output_text.delta\",\"output_index\":0,\"delta\":\"Created resp.txt \"}\n\n",
    "event: response.output_text.delta\n",
    "data: {\"type\":\"response.output_text.delta\",\"output_index\":0,\"delta\":\"via Responses API.\"}\n\n",
    "event: response.output_item.done\n",
    "data: {\"type\":\"response.output_item.done\",\"output_index\":0,\"item\":{\"id\":\"msg_2\",\"type\":\"message\",\"role\":\"assistant\",\"status\":\"completed\",\"content\":[{\"type\":\"output_text\",\"text\":\"Created resp.txt via Responses API.\"}]}}\n\n",
    "event: response.completed\n",
    "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_2\",\"model\":\"gpt-6-luna\",\"status\":\"completed\",\"output\":[],\"usage\":{\"input_tokens\":28,\"output_tokens\":7,\"total_tokens\":35}}}\n\n"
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

fn assert_responses_outcome(
    first_req: &str,
    second_req: &str,
    written: &str,
    stderr: &[u8],
    events: &[Value],
    raw_output: &str,
) {
    assert!(
        first_req.starts_with("POST /v1/responses "),
        "first request must hit /v1/responses, got: {}",
        first_req.lines().next().unwrap_or("")
    );
    assert!(
        second_req.starts_with("POST /v1/responses "),
        "second request must hit /v1/responses, got: {}",
        second_req.lines().next().unwrap_or("")
    );
    assert!(
        first_req.contains("\"write\""),
        "first responses request must expose write tool"
    );
    assert!(
        second_req.contains("function_call_output")
            && second_req.contains("wrote 13 bytes to resp.txt"),
        "second responses request must carry tool result output, got: {second_req}"
    );
    assert_eq!(written, "via responses", "write tool must persist file");
    assert!(stderr.is_empty(), "expected empty stderr on happy path");
    assert!(
        events.len() >= 3,
        "expected session_started, streamed/message, and turn_completed events, got: {raw_output}"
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
        Some("Created resp.txt via Responses API."),
        "turn_completed must contain final streamed assistant text"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_executes_write_tool_over_responses_api() -> Result<(), Box<dyn std::error::Error>> {
    let workspace = temp_dir("responses")?;
    let db_path = workspace.join("session.sqlite");

    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;

    let server = tokio::spawn(async move {
        let (mut first_sock, _) = listener.accept().await?;
        let first_req = read_http_request(&mut first_sock).await?;
        write_sse_response(&mut first_sock, RESPONSES_TURN_1_WRITE).await?;

        let (mut second_sock, _) = listener.accept().await?;
        let second_req = read_http_request(&mut second_sock).await?;
        write_sse_response(&mut second_sock, RESPONSES_TURN_2_DONE).await?;
        Ok::<(String, String), std::io::Error>((first_req, second_req))
    });

    let config = OpenAiConfig::new(format!("http://{addr}/v1"), None, "openai/gpt-6-luna")?
        .with_api_mode(OpenAiApiMode::Completions);
    let args = CliArgs {
        prompt: Some("Create resp.txt".to_owned()),
        mode: OutputMode::Json,
        api_mode: Some(OpenAiApiMode::Responses),
        cwd: workspace.clone(),
        db: Some(db_path),
        trust: true,
        ..CliArgs::default()
    };

    let mut stdout = Vec::new();
    let mut stderr = Vec::new();
    run_with_openai_config_and_io(&args, config, &mut stdout, &mut stderr).await?;
    let (first_req, second_req) = server.await??;

    let written = std::fs::read_to_string(workspace.join("resp.txt"))?;
    let output = String::from_utf8(stdout)?;
    let events: Vec<Value> = output
        .lines()
        .map(serde_json::from_str)
        .collect::<Result<_, _>>()?;
    assert_responses_outcome(&first_req, &second_req, &written, &stderr, &events, &output);

    let _ignored = std::fs::remove_dir_all(&workspace);
    Ok(())
}

fn assert_api_modes(
    resp: Option<OpenAiApiMode>,
    comp: Option<OpenAiApiMode>,
    invalid_is_err: bool,
) {
    assert_eq!(
        resp,
        Some(OpenAiApiMode::Responses),
        "--api responses must select OpenAiApiMode::Responses"
    );
    assert_eq!(
        comp,
        Some(OpenAiApiMode::Completions),
        "--api=completions must select OpenAiApiMode::Completions"
    );
    assert!(
        invalid_is_err,
        "unsupported --api value must fail argument parsing"
    );
}

#[test]
fn cli_api_flag_parses_supported_modes() -> Result<(), Box<dyn std::error::Error>> {
    let resp = parse_args(["--api", "responses", "-p", "hi"])?;
    let comp = parse_args(["--api=completions", "-p", "hi"])?;
    let invalid = parse_args(["--api", "invalid", "-p", "hi"]);
    assert_api_modes(resp.api_mode, comp.api_mode, invalid.is_err());
    Ok(())
}
