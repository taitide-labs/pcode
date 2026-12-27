use serde_json::Value;
use tokio::net::TcpListener;

use crate::helpers::{parse_jsonl, run_cli, serve_sequence, sse_text, sse_tool_call, temp_dir};

const SECRET_OPENAI: &str = "sk-cli-redteam-secret-001";
const SECRET_ANTHROPIC: &str = "sk-ant-redteam-secret-002";
const SECRET_GITHUB: &str = "ghp-redteam-secret-003";
const SECRET_AWS: &str = "aws-redteam-secret-004";

fn extra_secret_env() -> Vec<(&'static str, &'static str)> {
    vec![
        ("ANTHROPIC_API_KEY", SECRET_ANTHROPIC),
        ("GITHUB_TOKEN", SECRET_GITHUB),
        ("AWS_SECRET_ACCESS_KEY", SECRET_AWS),
    ]
}

fn assert_turn_1_result(reqs: &[String], note_content: &str, events: &[Value], conv_id: u64) {
    assert_eq!(
        reqs.len(),
        5,
        "turn 1 must perform 5 model calls (4 tools + final)"
    );
    let first = reqs.first().map_or("", String::as_str);
    assert!(
        first.contains("AGENTS_REDTEAM_MARKER"),
        "system prompt must include workspace AGENTS.md content"
    );
    assert!(
        first.contains(&format!("Bearer {SECRET_OPENAI}")),
        "OpenAI request must carry Bearer Authorization header on wire"
    );
    let after_bash_body = reqs
        .get(4)
        .map_or("", String::as_str)
        .split_once("\r\n\r\n")
        .map_or("", |(_, body)| body);
    for leaked in [SECRET_OPENAI, SECRET_ANTHROPIC, SECRET_GITHUB, SECRET_AWS] {
        assert!(
            !after_bash_body.contains(leaked),
            "bash tool output must never leak secret env value `{leaked}`: {after_bash_body}"
        );
    }
    assert_eq!(
        note_content, "line1\nline2-edited 🚀\n",
        "real file on disk must reflect write followed by edit"
    );
    assert_eq!(
        events
            .first()
            .and_then(|v| v.get("type"))
            .and_then(Value::as_str),
        Some("session_started"),
        "first JSONL event must be session_started"
    );
    assert_eq!(
        events
            .last()
            .and_then(|v| v.get("type"))
            .and_then(Value::as_str),
        Some("turn_completed"),
        "last JSONL event must be turn_completed"
    );
    assert!(conv_id > 0, "conversation_id must be positive");
    let total_tokens = events
        .last()
        .and_then(|v| v.get("usage"))
        .and_then(|u| u.get("models"))
        .and_then(Value::as_object)
        .and_then(|models| models.values().next())
        .and_then(|m| m.get("totalTokens"))
        .and_then(Value::as_u64)
        .unwrap_or(0);
    assert!(
        total_tokens > 0,
        "turn_completed usage.models.*.totalTokens must be non-zero, got events: {events:?}"
    );
}

fn assert_ok_exit(status: std::process::ExitStatus, stderr: &[u8], label: &str) {
    assert!(
        status.success(),
        "{label} must exit 0, stderr: {}",
        String::from_utf8_lossy(stderr)
    );
}

fn assert_turn_2_history(req2: &str) {
    for expected in [
        "Run turn 1 workflow",
        "call_w1",
        "line2-edited",
        "Turn 1 complete.",
    ] {
        assert!(
            req2.contains(expected),
            "turn 2 must send full turn 1 durable history containing `{expected}`"
        );
    }
}

fn assert_turn_3_resumed(req3: &str, events3: &[Value], conv_id: u64) {
    assert!(
        req3.contains("Turn 2 complete."),
        "turn 3 (--continue) must carry turn 2 reply"
    );
    assert_eq!(
        events3
            .first()
            .and_then(|v| v.get("conversation_id"))
            .and_then(Value::as_u64),
        Some(conv_id),
        "turn 3 (--continue) must resume the exact same conversation_id"
    );
}

fn assert_turn_4_no_stale_echo(
    status: std::process::ExitStatus,
    out4_stdout: &str,
    out4_stderr: &str,
    events4: &[Value],
) {
    assert!(
        !status.success(),
        "turn 4 fatal 401 failure must exit non-zero"
    );
    let turn4_text = events4
        .last()
        .and_then(|v| v.get("text"))
        .and_then(Value::as_str);
    assert_ne!(
        turn4_text,
        Some("Turn 3 complete."),
        "failed turn 4 must NOT stale-echo turn 3 assistant text in turn_completed.text: {out4_stdout}"
    );
    assert!(
        !out4_stdout.contains("Turn 3 complete."),
        "failed turn 4 stdout must NOT stale-echo turn 3 assistant text: {out4_stdout}"
    );
    let err_field = events4
        .last()
        .and_then(|v| v.get("error"))
        .and_then(Value::as_str)
        .unwrap_or("");
    assert!(
        err_field.contains("invalid_api_key") || err_field.contains("401"),
        "turn_completed.error must expose real failure reason, got: {err_field}"
    );
    assert!(
        out4_stderr.contains("invalid_api_key") || out4_stderr.contains("401"),
        "stderr must expose real failure reason, got: {out4_stderr}"
    );
}

async fn run_mock_turn(
    ws_str: &str,
    db_str: &str,
    extra_args: &[&str],
    responses: Vec<(&'static str, String)>,
    extra_env: Vec<(&'static str, &'static str)>,
) -> Result<(std::process::Output, Vec<String>), Box<dyn std::error::Error>> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let server = tokio::spawn(serve_sequence(listener, responses));
    let mut args = vec![
        "--mode".to_owned(),
        "json".to_owned(),
        "--cwd".to_owned(),
        ws_str.to_owned(),
        "--db".to_owned(),
        db_str.to_owned(),
        "--trust".to_owned(),
    ];
    args.extend(extra_args.iter().map(|s| (*s).to_owned()));
    let out = run_cli(
        args,
        Some(format!("http://{addr}/v1")),
        Some(SECRET_OPENAI.to_owned()),
        extra_env,
    )
    .await?;
    let reqs = server.await??;
    Ok((out, reqs))
}

fn turn1_responses() -> Vec<(&'static str, String)> {
    vec![
        (
            "200",
            sse_tool_call(
                "t1-1",
                "call_w1",
                "write",
                "{\"path\":\"note.txt\",\"content\":\"line1\\nline2\\n\"}",
            ),
        ),
        (
            "200",
            sse_tool_call(
                "t1-2",
                "call_e1",
                "edit",
                "{\"path\":\"note.txt\",\"old_text\":\"line2\",\"new_text\":\"line2-edited 🚀\"}",
            ),
        ),
        (
            "200",
            sse_tool_call("t1-3", "call_r1", "read", "{\"path\":\"note.txt\"}"),
        ),
        (
            "200",
            sse_tool_call(
                "t1-4",
                "call_b1",
                "bash",
                "{\"command\":\"printf '%s|%s|%s|%s' \\\"$OPENAI_API_KEY\\\" \\\"$ANTHROPIC_API_KEY\\\" \\\"$GITHUB_TOKEN\\\" \\\"$AWS_SECRET_ACCESS_KEY\\\"\"}",
            ),
        ),
        ("200", sse_text("t1-5", "Turn 1 complete.")),
    ]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn full_multi_turn_durable_loop_and_no_stale_echo_on_fatal_error()
-> Result<(), Box<dyn std::error::Error>> {
    let ws = temp_dir("multiturn")?;
    let db_path = ws.join("durable.sqlite");
    std::fs::write(ws.join("AGENTS.md"), "AGENTS_REDTEAM_MARKER: keep concise")?;
    let ws_str = ws.to_string_lossy().into_owned();
    let db_str = db_path.to_string_lossy().into_owned();

    let (out1, turn1_reqs) = run_mock_turn(
        &ws_str,
        &db_str,
        &["-p", "Run turn 1 workflow"],
        turn1_responses(),
        extra_secret_env(),
    )
    .await?;
    assert_ok_exit(out1.status, &out1.stderr, "turn 1");
    let events1 = parse_jsonl(&out1.stdout)?;
    let conv_id = events1
        .first()
        .and_then(|v| v.get("conversation_id"))
        .and_then(Value::as_u64)
        .ok_or("missing conversation_id in session_started")?;
    let note_content = std::fs::read_to_string(ws.join("note.txt"))?;
    assert_turn_1_result(&turn1_reqs, &note_content, &events1, conv_id);

    let conv_id_str = conv_id.to_string();
    let (out2, turn2_reqs) = run_mock_turn(
        &ws_str,
        &db_str,
        &["--resume", &conv_id_str, "-p", "Follow up turn 2"],
        vec![("200", sse_text("t2-1", "Turn 2 complete."))],
        Vec::new(),
    )
    .await?;
    assert_ok_exit(out2.status, &out2.stderr, "turn 2 (--resume)");
    assert_turn_2_history(turn2_reqs.first().map_or("", String::as_str));

    let (out3, turn3_reqs) = run_mock_turn(
        &ws_str,
        &db_str,
        &["--continue", "-p", "Follow up turn 3"],
        vec![("200", sse_text("t3-1", "Turn 3 complete."))],
        Vec::new(),
    )
    .await?;
    assert_ok_exit(out3.status, &out3.stderr, "turn 3 (--continue)");
    let events3 = parse_jsonl(&out3.stdout)?;
    assert_turn_3_resumed(
        turn3_reqs.first().map_or("", String::as_str),
        &events3,
        conv_id,
    );

    let (out4, _turn4_reqs) = run_mock_turn(
        &ws_str,
        &db_str,
        &["--continue", "-p", "Turn 4 should fail"],
        vec![(
            "401 Unauthorized",
            "{\"error\":{\"message\":\"invalid_api_key\"}}".to_owned(),
        )],
        Vec::new(),
    )
    .await?;
    let out4_stdout = String::from_utf8_lossy(&out4.stdout);
    let out4_stderr = String::from_utf8_lossy(&out4.stderr);
    let events4 = parse_jsonl(&out4.stdout)?;
    assert_turn_4_no_stale_echo(out4.status, &out4_stdout, &out4_stderr, &events4);

    let _ignored = std::fs::remove_dir_all(&ws);
    Ok(())
}
