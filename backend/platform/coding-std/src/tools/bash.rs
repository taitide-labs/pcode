use std::fmt::Write as _;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use pcode_delta::{JsonObject, JsonValue};
use pcode_extension::{
    BoxFuture, ExtensionError, OutputRetain, ReplayPolicy, ToolControl, ToolDescriptor,
    ToolExecutionContext, ToolExecutionOutput, ToolHandler, ToolOutputLimits, ToolSubjectOutcome,
};
use pcode_model::ToolResultContentBlock;
use serde_json::json;
use tokio::fs::OpenOptions;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::{Child, ChildStderr, ChildStdout};

use crate::env::ExecutionEnv;
use crate::tools::error_result;

const READ_BUF_SIZE: usize = 8192;
const EXIT_STDIO_GRACE_MS: u64 = 100;
static SPILL_SEQ: AtomicU64 = AtomicU64::new(0);

#[derive(Debug)]
pub(crate) struct BashTool {
    env: Arc<dyn ExecutionEnv>,
    default_timeout_ms: u64,
    max_timeout_ms: u64,
    max_bytes: usize,
    max_lines: usize,
}

impl BashTool {
    pub(crate) fn new(
        env: Arc<dyn ExecutionEnv>,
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
            description: "Executes a shell command in the workspace root with streaming output, process-group timeout/cancellation cleanup, and automatic temp-file spilling for large outputs.".to_owned(),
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
        let max_bytes = self.max_bytes;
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
            stream_and_wait(
                env.as_ref(),
                &mut child,
                stdout,
                stderr,
                timeout_ms,
                max_bytes,
                ctx,
            )
            .await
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

struct Utf8StreamDecoder {
    pending: Vec<u8>,
}

impl Utf8StreamDecoder {
    const fn new() -> Self {
        Self {
            pending: Vec::new(),
        }
    }

    fn push(&mut self, bytes: &[u8]) -> String {
        self.pending.extend_from_slice(bytes);
        let mut out = String::new();
        loop {
            match std::str::from_utf8(&self.pending) {
                Ok(valid) => {
                    if !valid.is_empty() {
                        out.push_str(valid);
                    }
                    self.pending.clear();
                    break;
                }
                Err(err) => {
                    let valid_len = err.valid_up_to();
                    if valid_len > 0
                        && let Some(slice) = self.pending.get(..valid_len)
                        && let Ok(valid) = std::str::from_utf8(slice)
                    {
                        out.push_str(valid);
                    }
                    if let Some(bad_len) = err.error_len() {
                        out.push('\u{FFFD}');
                        let consume = valid_len.saturating_add(bad_len).min(self.pending.len());
                        drop(self.pending.drain(..consume));
                    } else {
                        drop(self.pending.drain(..valid_len));
                        break;
                    }
                }
            }
        }
        out
    }

    fn flush(&mut self) -> String {
        if self.pending.is_empty() {
            return String::new();
        }
        let text = String::from_utf8_lossy(&self.pending).into_owned();
        self.pending.clear();
        text
    }
}

struct SpillBuffer {
    max_bytes: usize,
    total_bytes: usize,
    prefix: Vec<u8>,
    file: Option<tokio::fs::File>,
    path: Option<PathBuf>,
}

impl SpillBuffer {
    const fn new(max_bytes: usize) -> Self {
        Self {
            max_bytes,
            total_bytes: 0,
            prefix: Vec::new(),
            file: None,
            path: None,
        }
    }

    async fn record(&mut self, bytes: &[u8]) {
        self.total_bytes = self.total_bytes.saturating_add(bytes.len());
        if let Some(ref mut file) = self.file {
            let _ignored = file.write_all(bytes).await;
            return;
        }
        if self.total_bytes <= self.max_bytes {
            self.prefix.extend_from_slice(bytes);
            return;
        }
        let seq = SPILL_SEQ.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        let path = std::env::temp_dir().join(format!("pcode-bash-{pid}-{seq}.log"));
        if let Ok(mut file) = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
            .await
        {
            let _ignored = file.write_all(&self.prefix).await;
            let _ignored = file.write_all(bytes).await;
            self.prefix.clear();
            self.prefix.shrink_to_fit();
            self.file = Some(file);
            self.path = Some(path);
        } else {
            self.prefix.clear();
        }
    }

    async fn finish(&mut self) -> Option<String> {
        if let Some(mut file) = self.file.take() {
            let _ignored = file.flush().await;
        }
        self.path.as_ref().map(|p| p.to_string_lossy().into_owned())
    }
}

struct StreamState {
    stdout: Option<ChildStdout>,
    stderr: Option<ChildStderr>,
    out_dec: Utf8StreamDecoder,
    err_dec: Utf8StreamDecoder,
    spill: SpillBuffer,
    exit_status: Option<std::process::ExitStatus>,
}

async fn stream_and_wait(
    env: &dyn ExecutionEnv,
    child: &mut Child,
    stdout: Option<ChildStdout>,
    stderr: Option<ChildStderr>,
    timeout_ms: u64,
    max_bytes: usize,
    ctx: &ToolExecutionContext<'_>,
) -> Result<ToolExecutionOutput, ExtensionError> {
    let deadline = tokio::time::sleep(Duration::from_millis(timeout_ms));
    tokio::pin!(deadline);
    let grace = tokio::time::sleep(Duration::from_millis(EXIT_STDIO_GRACE_MS));
    tokio::pin!(grace);

    let cancel_token = ctx.cancel_token();
    let mut out_buf = vec![0_u8; READ_BUF_SIZE];
    let mut err_buf = vec![0_u8; READ_BUF_SIZE];
    let mut state = StreamState {
        stdout,
        stderr,
        out_dec: Utf8StreamDecoder::new(),
        err_dec: Utf8StreamDecoder::new(),
        spill: SpillBuffer::new(max_bytes),
        exit_status: None,
    };

    loop {
        if state.stdout.is_none() && state.stderr.is_none() && state.exit_status.is_some() {
            break;
        }
        let exited = state.exit_status.is_some();
        tokio::select! {
            biased;
            () = cancel_token.cancelled() => {
                env.terminate_shell(child).await;
                return Err(ExtensionError::execution("bash command cancelled"));
            }
            () = &mut deadline => {
                env.terminate_shell(child).await;
                return finish_timeout(&mut state, timeout_ms, ctx).await;
            }
            () = &mut grace, if exited => {
                state.stdout = None;
                state.stderr = None;
                break;
            }
            res = read_optional_stdout(&mut state.stdout, &mut out_buf), if state.stdout.is_some() => {
                handle_chunk(res, &mut state.stdout, &out_buf, &mut state.out_dec, &mut state.spill, ctx).await?;
                if exited {
                    grace.as_mut().reset(tokio::time::Instant::now() + Duration::from_millis(EXIT_STDIO_GRACE_MS));
                }
            }
            res = read_optional_stderr(&mut state.stderr, &mut err_buf), if state.stderr.is_some() => {
                handle_chunk(res, &mut state.stderr, &err_buf, &mut state.err_dec, &mut state.spill, ctx).await?;
                if exited {
                    grace.as_mut().reset(tokio::time::Instant::now() + Duration::from_millis(EXIT_STDIO_GRACE_MS));
                }
            }
            res = child.wait(), if state.exit_status.is_none() => {
                let status = res.map_err(|err| ExtensionError::execution(format!("failed waiting on shell process: {err}")))?;
                state.exit_status = Some(status);
                grace.as_mut().reset(tokio::time::Instant::now() + Duration::from_millis(EXIT_STDIO_GRACE_MS));
            }
        }
    }

    finish_completed(&mut state, ctx).await
}

async fn finish_timeout(
    state: &mut StreamState,
    timeout_ms: u64,
    ctx: &ToolExecutionContext<'_>,
) -> Result<ToolExecutionOutput, ExtensionError> {
    flush_decoder(&mut state.out_dec, ctx).await?;
    flush_decoder(&mut state.err_dec, ctx).await?;
    let spill_path = state.spill.finish().await;
    let mut text = ctx.retained_output().text;
    if !text.is_empty() && !text.ends_with('\n') {
        text.push('\n');
    }
    let _ignored = write!(text, "[command timed out after {timeout_ms}ms]");
    if let Some(ref path) = spill_path {
        let _ignored = write!(text, "\n[full output saved to {path}]");
    }
    Ok(ToolExecutionOutput::Result {
        output: Some(vec![ToolResultContentBlock::text(text)]),
        structured_output: None,
        details: Some(json!({
            "timedOut": true,
            "timeoutMs": timeout_ms,
            "fullOutputPath": spill_path,
        })),
        diagnostics: Vec::new(),
        usage: None,
        is_error: true,
        control: ToolControl::default(),
    })
}

async fn finish_completed(
    state: &mut StreamState,
    ctx: &ToolExecutionContext<'_>,
) -> Result<ToolExecutionOutput, ExtensionError> {
    flush_decoder(&mut state.out_dec, ctx).await?;
    flush_decoder(&mut state.err_dec, ctx).await?;
    let spill_path = state.spill.finish().await;
    let status = state
        .exit_status
        .ok_or_else(|| ExtensionError::execution("shell process exited without status"))?;
    let exit_code = status.code();
    let is_error = !status.success();
    let retained = ctx.retained_output();
    let truncated = retained.truncated || spill_path.is_some();

    let mut text = retained.text;
    if let Some(ref path) = spill_path {
        if !text.is_empty() && !text.ends_with('\n') {
            text.push('\n');
        }
        let _ignored = write!(text, "[truncated: full output saved to {path}]");
    }
    if is_error {
        if !text.is_empty() && !text.ends_with('\n') {
            text.push('\n');
        }
        match exit_code {
            Some(code) => {
                let _ignored = write!(text, "[exit code: {code}]");
            }
            None => text.push_str("[terminated by signal]"),
        }
    }
    let output = if text.is_empty() {
        None
    } else {
        Some(vec![ToolResultContentBlock::text(text)])
    };
    Ok(ToolExecutionOutput::Result {
        output,
        structured_output: None,
        details: Some(json!({
            "exitCode": exit_code,
            "truncated": truncated,
            "fullOutputPath": spill_path,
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
    decoder: &mut Utf8StreamDecoder,
    spill: &mut SpillBuffer,
    ctx: &ToolExecutionContext<'_>,
) -> Result<(), ExtensionError> {
    match res {
        Ok(0) | Err(_) => {
            *reader = None;
            Ok(())
        }
        Ok(n) => {
            if let Some(slice) = buf.get(..n) {
                spill.record(slice).await;
                let chunk = decoder.push(slice);
                if !chunk.is_empty() {
                    ctx.report_output(chunk, None).await?;
                }
            }
            Ok(())
        }
    }
}

async fn flush_decoder(
    decoder: &mut Utf8StreamDecoder,
    ctx: &ToolExecutionContext<'_>,
) -> Result<(), ExtensionError> {
    let text = decoder.flush();
    if !text.is_empty() {
        ctx.report_output(text, None).await?;
    }
    Ok(())
}
