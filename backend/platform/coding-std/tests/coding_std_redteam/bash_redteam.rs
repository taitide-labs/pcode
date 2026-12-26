use std::sync::Arc;
use std::time::{Duration, Instant};

use pcode_coding_std::STRIPPED_ENV_VARS;
use pcode_contracts_core::{CancelSignal, CancelToken};
use pcode_delta::JsonValue;

use crate::helpers::{
    ManualCancel, StubToolCtx, exec_tool, make_ext, obj, temp_workspace, unpack_result,
};

fn assert_env_denylist_and_output(text: &str, is_error: bool) {
    for required in [
        "OPENAI_API_KEY",
        "ANTHROPIC_API_KEY",
        "GITHUB_TOKEN",
        "AWS_SECRET_ACCESS_KEY",
    ] {
        assert!(
            STRIPPED_ENV_VARS.contains(&required),
            "STRIPPED_ENV_VARS must include `{required}`"
        );
    }
    assert!(!is_error, "env command should succeed: {text}");
    for secret_var in [
        "OPENAI_API_KEY=",
        "ANTHROPIC_API_KEY=",
        "GITHUB_TOKEN=",
        "AWS_SECRET_ACCESS_KEY=",
    ] {
        assert!(
            !text.contains(secret_var),
            "bash output must not expose `{secret_var}`: {text}"
        );
    }
}

fn assert_utf8_exact(text: &str, expected: &str, is_error: bool) {
    assert!(!is_error, "cat utf8.txt should succeed");
    assert!(
        !text.contains('\u{FFFD}'),
        "bash streaming must not corrupt multi-byte UTF-8 across 8192-byte pipe reads"
    );
    assert_eq!(
        text, expected,
        "bash output must preserve exact 4000 multi-byte characters"
    );
}

fn assert_bash_cancelled(
    res: &Result<pcode_extension::ToolExecutionOutput, pcode_extension::ExtensionError>,
    elapsed: Duration,
) {
    assert!(
        res.as_ref()
            .is_err_and(|e| e.to_string().to_ascii_lowercase().contains("cancel")),
        "cancelled bash command must return cancellation error, got: {res:?}"
    );
    assert!(
        elapsed < Duration::from_secs(2),
        "bash cancellation must terminate in <2s, took {elapsed:?}"
    );
}

fn assert_bash_timeout(text: &str, details: Option<&JsonValue>, is_error: bool, elapsed: Duration) {
    assert!(is_error, "timed-out bash command must set is_error = true");
    assert!(
        text.contains("timed out"),
        "timed-out bash output must mention timeout: {text}"
    );
    assert_eq!(
        details
            .and_then(|d| d.get("timedOut"))
            .and_then(JsonValue::as_bool),
        Some(true),
        "timed-out bash details must record timedOut = true"
    );
    assert!(
        elapsed < Duration::from_secs(2),
        "bash timeout must terminate in <2s, took {elapsed:?}"
    );
}

fn assert_bash_nonzero_exit(
    text: &str,
    details: Option<&JsonValue>,
    is_error: bool,
    chunks: &[String],
) {
    assert!(is_error, "exit 42 must set is_error = true");
    assert_eq!(
        details
            .and_then(|d| d.get("exitCode"))
            .and_then(JsonValue::as_i64),
        Some(42),
        "details must preserve exitCode = 42"
    );
    assert!(
        text.contains("before-fail") && text.contains("err-line") && text.contains("42"),
        "output must preserve stdout, stderr, and exit code: {text}"
    );
    assert!(
        !chunks.is_empty(),
        "bash tool must stream output via report_output"
    );
}

#[tokio::test]
async fn bash_denylist_includes_secrets_and_env_command_runs()
-> Result<(), Box<dyn std::error::Error>> {
    let ws = temp_workspace("bash-env")?;
    let ext = make_ext(&ws)?;
    let ctx = StubToolCtx::default();

    let (text, _details, is_error) = unpack_result(
        exec_tool(
            &ext,
            "bash",
            obj(&[("command", JsonValue::String("env".to_owned()))]),
            &ctx,
        )
        .await?,
    );
    assert_env_denylist_and_output(&text, is_error);

    let _ignored = std::fs::remove_dir_all(&ws);
    Ok(())
}

#[tokio::test]
async fn bash_multibyte_utf8_across_pipe_boundary() -> Result<(), Box<dyn std::error::Error>> {
    let ws = temp_workspace("bash-utf8")?;
    let ext = make_ext(&ws)?;
    let ctx = StubToolCtx::default();
    let expected = "中".repeat(4000);
    std::fs::write(ws.join("utf8.txt"), &expected)?;

    let (text, _details, is_error) = unpack_result(
        exec_tool(
            &ext,
            "bash",
            obj(&[("command", JsonValue::String("cat utf8.txt".to_owned()))]),
            &ctx,
        )
        .await?,
    );
    assert_utf8_exact(&text, &expected, is_error);

    let _ignored = std::fs::remove_dir_all(&ws);
    Ok(())
}

#[tokio::test]
async fn bash_cancel_token_terminates_promptly() -> Result<(), Box<dyn std::error::Error>> {
    let ws = temp_workspace("bash-cancel")?;
    let ext = make_ext(&ws)?;
    let manual = Arc::new(ManualCancel::default());
    let trigger = Arc::clone(&manual);
    let signal: Arc<dyn CancelSignal> = manual;
    let cancel = CancelToken::from_signal(signal);
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(100)).await;
        trigger.cancel();
    });
    let ctx = StubToolCtx::new(cancel);
    let started = Instant::now();
    let res = exec_tool(
        &ext,
        "bash",
        obj(&[("command", JsonValue::String("sleep 30".to_owned()))]),
        &ctx,
    )
    .await;
    let elapsed = started.elapsed();
    assert_bash_cancelled(&res, elapsed);

    let _ignored = std::fs::remove_dir_all(&ws);
    Ok(())
}

#[tokio::test]
async fn bash_timeout_terminates_promptly_and_marks_error() -> Result<(), Box<dyn std::error::Error>>
{
    let ws = temp_workspace("bash-timeout")?;
    let ext = make_ext(&ws)?;
    let ctx = StubToolCtx::default();
    let started = Instant::now();
    let (text, details, is_error) = unpack_result(
        exec_tool(
            &ext,
            "bash",
            obj(&[
                ("command", JsonValue::String("sleep 10".to_owned())),
                ("timeout_ms", JsonValue::from(200_u64)),
            ]),
            &ctx,
        )
        .await?,
    );
    let elapsed = started.elapsed();
    assert_bash_timeout(&text, details.as_ref(), is_error, elapsed);

    let _ignored = std::fs::remove_dir_all(&ws);
    Ok(())
}

#[tokio::test]
async fn bash_nonzero_exit_preserves_output_and_streams_chunks()
-> Result<(), Box<dyn std::error::Error>> {
    let ws = temp_workspace("bash-exit")?;
    let ext = make_ext(&ws)?;
    let ctx = StubToolCtx::default();

    let (text, details, is_error) = unpack_result(
        exec_tool(
            &ext,
            "bash",
            obj(&[(
                "command",
                JsonValue::String("echo before-fail; echo err-line >&2; exit 42".to_owned()),
            )]),
            &ctx,
        )
        .await?,
    );
    assert_bash_nonzero_exit(&text, details.as_ref(), is_error, &ctx.chunks());

    let _ignored = std::fs::remove_dir_all(&ws);
    Ok(())
}
