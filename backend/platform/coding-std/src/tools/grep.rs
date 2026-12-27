use std::fmt::Write as _;
use std::sync::Arc;

use pcode_delta::{JsonObject, JsonValue};
use pcode_extension::{
    BoxFuture, ExtensionError, OutputRetain, ReplayPolicy, ToolDescriptor, ToolExecutionContext,
    ToolExecutionOutput, ToolHandler, ToolOutputLimits, ToolSubjectOutcome,
};
use serde_json::json;
use tokio::io::AsyncReadExt;

use crate::env::ExecutionEnv;
use crate::tools::walk::{collect_workspace_files, matches_glob_target, to_posix_rel};
use crate::tools::{error_result, path_subject, text_result_with_details};

const DEFAULT_MAX_MATCHES: usize = 200;
const DEFAULT_MAX_BYTES: usize = 64 * 1024;
const MAX_SCAN_FILES: usize = 4_000;
const MAX_FILE_READ_BYTES: u64 = 1024 * 1024;
const BINARY_SNIFF_LEN: usize = 8 * 1024;

#[derive(Debug)]
pub(crate) struct GrepTool {
    env: Arc<dyn ExecutionEnv>,
}

impl GrepTool {
    pub(crate) fn new(env: Arc<dyn ExecutionEnv>) -> Self {
        Self { env }
    }
}

impl ToolHandler for GrepTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "grep".to_owned(),
            description: "Searches workspace files for a literal text pattern, skipping sensitive paths, binary files, .git, target, and node_modules.".to_owned(),
            parameters_schema: json!({
                "type": "object",
                "required": ["pattern"],
                "properties": {
                    "pattern": { "type": "string", "description": "Literal text pattern to search for." },
                    "path": { "type": "string", "description": "Optional directory or file path relative to workspace root." },
                    "glob": { "type": "string", "description": "Optional glob filter (e.g. '*.rs' or 'src/**/*.ts')." },
                    "case_insensitive": { "type": "boolean", "description": "Match case-insensitively." },
                    "max_matches": { "type": "integer", "minimum": 1, "description": "Maximum number of matches to return (default 200)." }
                }
            }),
            replay_policy: ReplayPolicy::Safe,
            output_limits: Some(ToolOutputLimits {
                max_bytes: Some(DEFAULT_MAX_BYTES),
                max_lines: Some(DEFAULT_MAX_MATCHES.saturating_add(16)),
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
        let pattern = arguments
            .get("pattern")
            .and_then(JsonValue::as_str)
            .map(str::to_owned);
        let raw_path = arguments
            .get("path")
            .and_then(JsonValue::as_str)
            .unwrap_or(".")
            .to_owned();
        let glob = arguments
            .get("glob")
            .and_then(JsonValue::as_str)
            .map(str::to_owned);
        let case_insensitive = arguments
            .get("case_insensitive")
            .and_then(JsonValue::as_bool)
            .unwrap_or(false);
        let max_matches = arguments
            .get("max_matches")
            .and_then(JsonValue::as_u64)
            .and_then(|v| usize::try_from(v).ok())
            .map_or(DEFAULT_MAX_MATCHES, |v| v.clamp(1, 2_000));

        Box::pin(async move {
            let Some(needle) = pattern else {
                return Ok(error_result("missing required string argument `pattern`"));
            };
            if needle.is_empty() {
                return Ok(error_result("`pattern` must not be empty"));
            }
            let target = match env.resolve_path(&raw_path) {
                Ok(path) => path,
                Err(err) => return Ok(error_result(err.to_string())),
            };
            let meta = match env.metadata(&target).await {
                Ok(meta) => meta,
                Err(err) => {
                    return Ok(error_result(format!("failed to stat `{raw_path}`: {err}")));
                }
            };
            let files = if meta.is_file {
                vec![target]
            } else {
                collect_workspace_files(env.as_ref(), &target, MAX_SCAN_FILES).await
            };

            let req = SearchRequest {
                needle: if case_insensitive {
                    needle.to_lowercase()
                } else {
                    needle
                },
                glob,
                case_insensitive,
                max_matches,
            };
            let outcome = run_grep(env.as_ref(), &files, &req).await;
            let text = if outcome.output.is_empty() {
                "no matches found".to_owned()
            } else {
                outcome.output
            };
            Ok(text_result_with_details(
                text,
                json!({
                    "matches": outcome.matches,
                    "filesScanned": outcome.files_scanned,
                    "truncated": outcome.truncated,
                }),
                false,
            ))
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

struct SearchRequest {
    needle: String,
    glob: Option<String>,
    case_insensitive: bool,
    max_matches: usize,
}

struct SearchOutcome {
    output: String,
    matches: usize,
    files_scanned: usize,
    truncated: bool,
}

async fn run_grep(
    env: &dyn ExecutionEnv,
    files: &[std::path::PathBuf],
    req: &SearchRequest,
) -> SearchOutcome {
    let mut output = String::new();
    let mut matches = 0_usize;
    let mut files_scanned = 0_usize;
    let mut truncated = false;

    for file_path in files {
        if matches >= req.max_matches || output.len() >= DEFAULT_MAX_BYTES {
            truncated = true;
            break;
        }
        let rel = to_posix_rel(env, file_path);
        if let Some(ref pattern) = req.glob
            && !matches_glob_target(pattern, &rel)
        {
            continue;
        }
        let Some(bytes) = read_non_binary_file(env, file_path).await else {
            continue;
        };
        files_scanned = files_scanned.saturating_add(1);
        let text = String::from_utf8_lossy(&bytes);
        for (idx, line) in text.lines().enumerate() {
            if matches >= req.max_matches || output.len() >= DEFAULT_MAX_BYTES {
                truncated = true;
                break;
            }
            let hit = if req.case_insensitive {
                line.to_lowercase().contains(&req.needle)
            } else {
                line.contains(&req.needle)
            };
            if hit {
                let line_no = idx.saturating_add(1);
                let _ignored = writeln!(output, "{rel}:{line_no}: {line}");
                matches = matches.saturating_add(1);
            }
        }
    }
    if truncated {
        let _ignored = write!(output, "[truncated at {matches} matches]");
    }
    SearchOutcome {
        output,
        matches,
        files_scanned,
        truncated,
    }
}

async fn read_non_binary_file(env: &dyn ExecutionEnv, path: &std::path::Path) -> Option<Vec<u8>> {
    let reader = env.open_read(path).await.ok()?;
    let mut buf = Vec::new();
    reader
        .take(MAX_FILE_READ_BYTES)
        .read_to_end(&mut buf)
        .await
        .ok()?;
    let sniff = buf.get(..buf.len().min(BINARY_SNIFF_LEN)).unwrap_or(&buf);
    if sniff.contains(&0) {
        return None;
    }
    Some(buf)
}
