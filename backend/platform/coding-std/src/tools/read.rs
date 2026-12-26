use std::fmt::Write;
use std::sync::Arc;

use pcode_delta::{JsonObject, JsonValue};
use pcode_extension::{
    BoxFuture, ExtensionError, OutputRetain, ReplayPolicy, ToolDescriptor, ToolExecutionContext,
    ToolExecutionOutput, ToolHandler, ToolOutputLimits, ToolSubjectOutcome,
};
use serde_json::json;
use tokio::fs::File;
use tokio::io::{AsyncBufReadExt, BufReader};

use crate::env::LocalExecutionEnv;
use crate::tools::{error_result, path_subject, text_result_with_details};

#[derive(Debug)]
pub(crate) struct ReadTool {
    env: Arc<LocalExecutionEnv>,
    max_bytes: usize,
    max_lines: usize,
}

impl ReadTool {
    pub(crate) const fn new(
        env: Arc<LocalExecutionEnv>,
        max_bytes: usize,
        max_lines: usize,
    ) -> Self {
        Self {
            env,
            max_bytes,
            max_lines,
        }
    }
}

impl ToolHandler for ReadTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "read".to_owned(),
            description:
                "Reads a UTF-8 text file inside the workspace with optional line offset and limit."
                    .to_owned(),
            parameters_schema: json!({
                "type": "object",
                "required": ["path"],
                "properties": {
                    "path": { "type": "string", "description": "File path relative to workspace root or inside workspace." },
                    "offset": { "type": "integer", "minimum": 1, "description": "1-based starting line number." },
                    "limit": { "type": "integer", "minimum": 1, "description": "Maximum number of lines to return." }
                }
            }),
            replay_policy: ReplayPolicy::Safe,
            output_limits: Some(ToolOutputLimits {
                max_bytes: Some(self.max_bytes),
                max_lines: Some(self.max_lines),
                retain: OutputRetain::Head,
            }),
            ..ToolDescriptor::default()
        }
    }

    fn execute<'a>(
        &'a self,
        arguments: &'a JsonObject,
        _ctx: &'a ToolExecutionContext<'a>,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        let env = Arc::clone(&self.env);
        let max_bytes = self.max_bytes;
        let max_lines = self.max_lines;
        let raw_path = arguments
            .get("path")
            .and_then(JsonValue::as_str)
            .map(str::to_owned);
        let offset = arguments
            .get("offset")
            .and_then(JsonValue::as_u64)
            .and_then(|val| usize::try_from(val).ok());
        let limit = arguments
            .get("limit")
            .and_then(JsonValue::as_u64)
            .and_then(|val| usize::try_from(val).ok());

        Box::pin(async move {
            let Some(requested) = raw_path else {
                return Ok(error_result("missing required string argument `path`"));
            };
            let resolved = match env.resolve_path(&requested) {
                Ok(path) => path,
                Err(err) => return Ok(error_result(err.to_string())),
            };
            let start_line = offset.unwrap_or(1).max(1);
            let line_limit = limit.map_or(max_lines, |val| val.min(max_lines));
            let file = match File::open(&resolved).await {
                Ok(file) => file,
                Err(err) => {
                    return Ok(error_result(format!("failed to open `{requested}`: {err}")));
                }
            };
            let rel = env.display_relative(&resolved);
            match read_slice(file, start_line, line_limit, max_bytes).await {
                Ok((content, lines_returned, truncated)) => Ok(text_result_with_details(
                    content,
                    json!({
                        "path": rel,
                        "offset": start_line,
                        "linesReturned": lines_returned,
                        "truncated": truncated,
                    }),
                    false,
                )),
                Err(err) => Ok(error_result(format!("failed to read UTF-8 file: {err}"))),
            }
        })
    }

    fn subject(
        &self,
        arguments: &JsonObject,
        _outcome: Option<&ToolSubjectOutcome>,
    ) -> Option<JsonObject> {
        path_subject(arguments)
    }
}

async fn read_slice(
    file: File,
    start_line: usize,
    line_limit: usize,
    max_bytes: usize,
) -> std::io::Result<(String, usize, bool)> {
    let mut reader = BufReader::new(file);
    let mut line_buf = String::new();
    let mut current_line = 0_usize;
    let mut lines_returned = 0_usize;
    let mut out = String::new();
    let mut truncated = false;

    loop {
        line_buf.clear();
        let bytes = reader.read_line(&mut line_buf).await?;
        if bytes == 0 {
            break;
        }
        current_line = current_line.saturating_add(1);
        if current_line < start_line {
            continue;
        }
        if lines_returned >= line_limit || out.len() >= max_bytes {
            truncated = true;
            break;
        }
        let cleaned = line_buf.trim_end_matches(['\r', '\n']);
        let formatted_len = cleaned.len().saturating_add(16);
        if lines_returned > 0 && out.len().saturating_add(formatted_len) > max_bytes {
            truncated = true;
            break;
        }
        let _ignored = writeln!(out, "{current_line}: {cleaned}");
        lines_returned = lines_returned.saturating_add(1);
    }

    if truncated {
        let next_line = start_line.saturating_add(lines_returned);
        let _ignored = write!(out, "[truncated: continue with offset={next_line}]");
    }

    Ok((out, lines_returned, truncated))
}
