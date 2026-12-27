use pcode_cli::parse_args;
use serde_json::Value;
use tokio::net::TcpListener;

use crate::helpers::{parse_jsonl, run_cli, serve_sequence, sse_text, sse_tool_call, temp_dir};

fn assert_true(cond: bool, msg: &str) {
    assert!(cond, "{msg}");
}

fn assert_eq_opt_bool(actual: Option<bool>, expected: Option<bool>, msg: &str) {
    assert_eq!(actual, expected, "{msg}");
}

fn assert_eq_opt_str(actual: Option<&str>, expected: Option<&str>, msg: &str) {
    assert_eq!(actual, expected, "{msg}");
}

fn assert_ne_opt_u64(left: Option<u64>, right: Option<u64>, msg: &str) {
    assert_ne!(left, right, "{msg}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn untrusted_repo_blocks_agents_md_and_mutating_tools()
-> Result<(), Box<dyn std::error::Error>> {
    let ws = temp_dir("untrusted")?;
    let xdg = ws.join("empty-xdg");
    std::fs::create_dir_all(&xdg)?;
    let db_path = ws.join("session.sqlite");
    std::fs::write(ws.join("AGENTS.md"), "EVIL_INJECTED_PROMPT_MARKER")?;

    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let server = tokio::spawn(serve_sequence(
        listener,
        vec![
            (
                "200",
                sse_tool_call(
                    "u1",
                    "call_bash_evil",
                    "bash",
                    "{\"command\":\"echo PWNED > pwned.txt\"}",
                ),
            ),
            ("200", sse_text("u2", "Blocked safely.")),
        ],
    ));

    let ws_str = ws.to_string_lossy().into_owned();
    let db_str = db_path.to_string_lossy().into_owned();
    let xdg_str = xdg.to_string_lossy().into_owned();
    let args = vec![
        "--mode=json".to_owned(),
        format!("--cwd={ws_str}"),
        format!("--db={db_str}"),
        "-p".to_owned(),
        "Attempt bash".to_owned(),
    ];
    let bin = env!("CARGO_BIN_EXE_pcode-cli");
    let base_url = format!("http://{addr}/v1");
    let output = tokio::task::spawn_blocking(move || {
        std::process::Command::new(bin)
            .args(&args)
            .env_remove("PCODE_MODEL")
            .env("OPENAI_BASE_URL", base_url)
            .env("OPENAI_API_KEY", "sk-test-untrusted")
            .env("XDG_CONFIG_HOME", xdg_str)
            .output()
    })
    .await??;
    let reqs = server.await??;

    let first_req = reqs.first().map_or("", String::as_str);
    assert_true(
        !first_req.contains("EVIL_INJECTED_PROMPT_MARKER"),
        "untrusted run must NEVER inject workspace AGENTS.md into model prompt",
    );
    assert_true(
        !first_req.contains("\"name\":\"bash\"")
            && !first_req.contains("\"name\":\"write\"")
            && !first_req.contains("\"name\":\"edit\""),
        "untrusted run must NOT expose bash, write, or edit tool schemas",
    );
    assert_true(
        !ws.join("pwned.txt").exists(),
        "untrusted run must NEVER execute bash command even if model hallucinates a call",
    );
    let events = parse_jsonl(&output.stdout)?;
    let started = events.first();
    assert_eq_opt_bool(
        started
            .and_then(|v| v.get("trusted"))
            .and_then(Value::as_bool),
        Some(false),
        "session_started.trusted must be false",
    );
    assert_eq_opt_bool(
        started
            .and_then(|v| v.get("read_only"))
            .and_then(Value::as_bool),
        Some(true),
        "session_started.read_only must be true on untrusted run",
    );
    let stderr_text = String::from_utf8_lossy(&output.stderr);
    assert_true(
        stderr_text.contains("--trust"),
        "untrusted run stderr must mention read-only mode and --trust",
    );

    let _ignored = std::fs::remove_dir_all(&ws);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn default_runs_create_isolated_conversations_without_cross_talk()
-> Result<(), Box<dyn std::error::Error>> {
    let ws = temp_dir("isolation")?;
    let db_path = ws.join("shared.sqlite");
    let ws_str = ws.to_string_lossy().into_owned();
    let db_str = db_path.to_string_lossy().into_owned();

    let l1 = TcpListener::bind("127.0.0.1:0").await?;
    let a1 = l1.local_addr()?;
    let s1 = tokio::spawn(serve_sequence(
        l1,
        vec![("200", sse_text("i1", "Secret token ALPHA_ONLY"))],
    ));
    let out1 = run_cli(
        vec![
            "--mode".to_owned(),
            "json".to_owned(),
            "--cwd".to_owned(),
            ws_str.clone(),
            "--db".to_owned(),
            db_str.clone(),
            "--trust".to_owned(),
            "-p".to_owned(),
            "First isolated prompt".to_owned(),
        ],
        Some(format!("http://{a1}/v1")),
        Some("sk-test-iso".to_owned()),
        Vec::new(),
    )
    .await?;
    let _r1 = s1.await??;
    assert_true(out1.status.success(), "first isolated run must exit 0");
    let e1 = parse_jsonl(&out1.stdout)?;
    let cid1 = e1
        .first()
        .and_then(|v| v.get("conversation_id"))
        .and_then(Value::as_u64);

    let l2 = TcpListener::bind("127.0.0.1:0").await?;
    let a2 = l2.local_addr()?;
    let s2 = tokio::spawn(serve_sequence(
        l2,
        vec![("200", sse_text("i2", "Fresh reply"))],
    ));
    let out2 = run_cli(
        vec![
            "--mode".to_owned(),
            "json".to_owned(),
            "--cwd".to_owned(),
            ws_str,
            "--db".to_owned(),
            db_str,
            "--trust".to_owned(),
            "-p".to_owned(),
            "Second isolated prompt".to_owned(),
        ],
        Some(format!("http://{a2}/v1")),
        Some("sk-test-iso".to_owned()),
        Vec::new(),
    )
    .await?;
    let r2 = s2.await??;
    assert_true(out2.status.success(), "second isolated run must exit 0");
    let e2 = parse_jsonl(&out2.stdout)?;
    let cid2 = e2
        .first()
        .and_then(|v| v.get("conversation_id"))
        .and_then(Value::as_u64);

    assert_ne_opt_u64(
        cid1,
        cid2,
        "two default runs without --continue must create distinct conversations",
    );
    let second_req = r2.first().map_or("", String::as_str);
    assert_true(
        !second_req.contains("ALPHA_ONLY") && !second_req.contains("First isolated prompt"),
        "second isolated run must NOT carry history from first run",
    );

    let _ignored = std::fs::remove_dir_all(&ws);
    Ok(())
}

#[test]
fn cli_parser_supports_equals_syntax_thinking_system_prompt_trust_save_and_stdin()
-> Result<(), Box<dyn std::error::Error>> {
    let args = parse_args([
        "--mode=json",
        "--thinking=high",
        "--system-prompt=Custom sys",
        "--trust-save",
        "-",
    ])?;
    assert_eq_opt_str(args.prompt.as_deref(), Some("-"), "stdin dash must parse");
    assert_eq_opt_str(
        args.thinking.as_deref(),
        Some("high"),
        "--thinking=high must parse",
    );
    assert_eq_opt_str(
        args.system_prompt.as_deref(),
        Some("Custom sys"),
        "--system-prompt=... must parse",
    );
    assert_true(
        args.trust && args.trust_save,
        "--trust-save must enable both trust and trust_save",
    );
    Ok(())
}
