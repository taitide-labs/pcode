use std::fmt::Write as _;
use std::sync::Arc;
use std::time::Duration;

use pcode_delta::{JsonObject, JsonValue};
use pcode_extension::{
    BoxFuture, ExtensionError, OutputRetain, ReplayPolicy, ToolControl, ToolDescriptor,
    ToolExecutionContext, ToolExecutionOutput, ToolHandler, ToolOutputLimits, ToolSubjectOutcome,
};
use pcode_model::ToolResultContentBlock;
use serde_json::json;
use tokio::io::AsyncReadExt;
use tokio::process::{Child, ChildStderr, ChildStdout};

use crate::env::LocalExecutionEnv;
use crate::tools::error_result;

const READ_BUF_SIZE: usize = 8192;

#[derive(Debug)]
pub(crate) struct BashTool {
    env: Arc<LocalExecutionEnv>,
    default_timeout_ms: u64,
    max_timeout_ms: u64,
    max_bytes: usize,
    max_lines: usize,
}

impl BashTool {
    pub(crate) const fn new(
        env: Arc<LocalExecutionEnv>,
        default_timeout_ms: u64,
        max_timeout_ms: u64,
        max_bytes: usize,
        max_lines: usize,
    ) -> Self {
        Self {
            env,
            default_timeout_ms,
            max_timeout_ms,
            max_bytes,
            max_lines,
        }
    }
}

impl ToolHandler for BashTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "bash".to_owned(),
            description: "Executes a shell command in the workspace root with streaming output, timeout, and cancellation support.".to_owned(),
            parameters_schema: json!({
                "type": "object",
                "required": ["command"],
                "properties": {
                    "command": { "type": "string", "description": "Shell command to execute." },
                    "timeout_ms": { "type": "integer", "minimum": 1, "description": "Optional timeout in milliseconds." }
                }
            }),
            replay_policy: ReplayPolicy::Unsafe,
            output_limits: Some(ToolOutputLimits {
                max_bytes: Some(self.max_bytes),
                max_lines: Some(self.max_lines),
                retain: OutputRetain::Tail,
            }),
            ..ToolDescriptor::default()
        }
    }

    fn execute<'a>(
        &'a self,
        arguments: &'a JsonObject,
        ctx: &'a ToolExecutionContext<'a>,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        let env = Arc::clone(&self.env);
        let default_timeout_ms = self.default_timeout_ms;
        let max_timeout_ms = self.max_timeout_ms;
        let raw_command = arguments
            .get("command")
            .and_then(JsonValue::as_str)
            .map(str::to_owned);
        let requested_timeout = arguments.get("timeout_ms").and_then(JsonValue::as_u64);

        Box::pin(async move {
            let Some(command) = raw_command else {
                return Ok(error_result("missing required string argument `command`"));
            };
            if command.trim().is_empty() {
                return Ok(error_result("`command` must not be empty"));
            }
            let timeout_ms = requested_timeout
                .unwrap_or(default_timeout_ms)
                .clamp(1, max_timeout_ms.max(1));
            ctx.report_details(json!({
                "command": command,
                "timeoutMs": timeout_ms,
                "phase": "running",
            }))
            .await?;

            let mut child = match env.spawn_shell(&command) {
                Ok(child) => child,
                Err(err) => return Ok(error_result(err.to_string())),
            };

            let stdout = child.stdout.take();
            let stderr = child.stderr.take();
            let outcome = stream_and_wait(&mut child, stdout, stderr, timeout_ms, ctx).await?;
            Ok(outcome)
        })
    }

    fn subject(
        &self,
        arguments: &JsonObject,
        _outcome: Option<&ToolSubjectOutcome>,
    ) -> Option<JsonObject> {
        let command = arguments.get("command")?.clone();
        let mut out = JsonObject::new();
        out.insert("command".to_owned(), command);
        Some(out)
    }
}

async fn stream_and_wait(
    child: &mut Child,
    stdout: Option<ChildStdout>,
    stderr: Option<ChildStderr>,
    timeout_ms: u64,
    ctx: &ToolExecutionContext<'_>,
) -> Result<ToolExecutionOutput, ExtensionError> {
    let deadline = tokio::time::sleep(Duration::from_millis(timeout_ms));
    tokio::pin!(deadline);

    let cancel_token = ctx.cancel_token();
    let mut out_reader = stdout;
    let mut err_reader = stderr;
    let mut out_buf = vec![0_u8; READ_BUF_SIZE];
    let mut err_buf = vec![0_u8; READ_BUF_SIZE];
    let mut out_pending = Vec::new();
    let mut err_pending = Vec::new();
    let mut exit_status = None;

    loop {
        if out_reader.is_none() && err_reader.is_none() && exit_status.is_some() {
            break;
        }
        tokio::select! {
            biased;
            () = cancel_token.cancelled() => {
                terminate_child(child).await;
                return Err(ExtensionError::execution("bash command cancelled"));
            }
            () = &mut deadline => {
                terminate_child(child).await;
                flush_pending(&mut out_pending, ctx).await?;
                flush_pending(&mut err_pending, ctx).await?;
                let mut text = ctx.retained_output().text;
                if !text.is_empty() && !text.ends_with('\n') {
                    text.push('\n');
                }
                let _ignored = write!(text, "[command timed out after {timeout_ms}ms]");
                return Ok(ToolExecutionOutput::Result {
                    output: Some(vec![ToolResultContentBlock::text(text)]),
                    structured_output: None,
                    details: Some(json!({ "timedOut": true, "timeoutMs": timeout_ms })),
                    diagnostics: Vec::new(),
                    usage: None,
                    is_error: true,
                    control: ToolControl::default(),
                });
            }
            res = read_optional_stdout(&mut out_reader, &mut out_buf), if out_reader.is_some() => {
                handle_chunk(res, &mut out_reader, &out_buf, &mut out_pending, ctx).await?;
            }
            res = read_optional_stderr(&mut err_reader, &mut err_buf), if err_reader.is_some() => {
                handle_chunk(res, &mut err_reader, &err_buf, &mut err_pending, ctx).await?;
            }
            res = child.wait(), if exit_status.is_none() => {
                let status = res.map_err(|err| ExtensionError::execution(format!("failed waiting on shell process: {err}")))?;
                exit_status = Some(status);
            }
        }
    }

    flush_pending(&mut out_pending, ctx).await?;
    flush_pending(&mut err_pending, ctx).await?;

    let status = exit_status
        .ok_or_else(|| ExtensionError::execution("shell process exited without status"))?;
    let exit_code = status.code();
    let is_error = !status.success();
    let retained = ctx.retained_output();
    let output_text = if is_error {
        let mut text = retained.text;
        if !text.is_empty() && !text.ends_with('\n') {
            text.push('\n');
        }
        match exit_code {
            Some(code) => {
                let _ignored = write!(text, "[exit code: {code}]");
            }
            None => text.push_str("[terminated by signal]"),
        }
        Some(vec![ToolResultContentBlock::text(text)])
    } else if retained.text.is_empty() {
        None
    } else {
        Some(vec![ToolResultContentBlock::text(retained.text)])
    };

    Ok(ToolExecutionOutput::Result {
        output: output_text,
        structured_output: None,
        details: Some(json!({
            "exitCode": exit_code,
            "truncated": retained.truncated,
            "phase": "completed",
        })),
        diagnostics: Vec::new(),
        usage: None,
        is_error,
        control: ToolControl::default(),
    })
}

async fn read_optional_stdout(
    reader: &mut Option<ChildStdout>,
    buf: &mut [u8],
) -> std::io::Result<usize> {
    match reader {
        Some(stdout) => stdout.read(buf).await,
        None => Ok(0),
    }
}

async fn read_optional_stderr(
    reader: &mut Option<ChildStderr>,
    buf: &mut [u8],
) -> std::io::Result<usize> {
    match reader {
        Some(stderr) => stderr.read(buf).await,
        None => Ok(0),
    }
}

async fn handle_chunk<R>(
    res: std::io::Result<usize>,
    reader: &mut Option<R>,
    buf: &[u8],
    pending: &mut Vec<u8>,
    ctx: &ToolExecutionContext<'_>,
) -> Result<(), ExtensionError> {
    match res {
        Ok(0) | Err(_) => {
            *reader = None;
            Ok(())
        }
        Ok(n) => {
            if let Some(slice) = buf.get(..n) {
                pending.extend_from_slice(slice);
                emit_valid_utf8(pending, ctx).await?;
            }
            Ok(())
        }
    }
}

async fn emit_valid_utf8(
    pending: &mut Vec<u8>,
    ctx: &ToolExecutionContext<'_>,
) -> Result<(), ExtensionError> {
    match std::str::from_utf8(pending) {
        Ok(valid) => {
            if !valid.is_empty() {
                let chunk = valid.to_owned();
                pending.clear();
                ctx.report_output(chunk, None).await?;
            }
        }
        Err(err) => {
            let valid_len = err.valid_up_to();
            if valid_len > 0
                && let Some(bytes) = pending.get(..valid_len)
                && let Ok(valid) = std::str::from_utf8(bytes)
            {
                let chunk = valid.to_owned();
                drop(pending.drain(..valid_len));
                ctx.report_output(chunk, None).await?;
            }
        }
    }
    Ok(())
}

async fn flush_pending(
    pending: &mut Vec<u8>,
    ctx: &ToolExecutionContext<'_>,
) -> Result<(), ExtensionError> {
    if !pending.is_empty() {
        let text = String::from_utf8_lossy(pending).into_owned();
        pending.clear();
        ctx.report_output(text, None).await?;
    }
    Ok(())
}

async fn terminate_child(child: &mut Child) {
    let _ignored = child.kill().await;
    let _ignored = child.wait().await;
}
