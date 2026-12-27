use std::fmt::Write as _;
use std::sync::Arc;

use pcode_delta::{JsonObject, JsonValue};
use pcode_extension::{
    BoxFuture, ExtensionError, OutputRetain, ReplayPolicy, ToolDescriptor, ToolExecutionContext,
    ToolExecutionOutput, ToolHandler, ToolOutputLimits, ToolSubjectOutcome,
};
use serde_json::json;

use crate::env::ExecutionEnv;
use crate::tools::{error_result, path_subject, text_result_with_details};

const DEFAULT_MAX_ENTRIES: usize = 500;
const DEFAULT_MAX_BYTES: usize = 64 * 1024;

#[derive(Debug)]
pub(crate) struct LsTool {
    env: Arc<dyn ExecutionEnv>,
}

impl LsTool {
    pub(crate) fn new(env: Arc<dyn ExecutionEnv>) -> Self {
        Self { env }
    }
}

impl ToolHandler for LsTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "ls".to_owned(),
            description: "Lists directory entries inside the workspace, marking directories with `/` and skipping sensitive paths.".to_owned(),
            parameters_schema: json!({
                "type": "object",
                "properties": {
                    "path": { "type": "string", "description": "Directory path relative to workspace root (default '.')." },
                    "max_entries": { "type": "integer", "minimum": 1, "description": "Maximum number of entries to return (default 500)." }
                }
            }),
            replay_policy: ReplayPolicy::Safe,
            output_limits: Some(ToolOutputLimits {
                max_bytes: Some(DEFAULT_MAX_BYTES),
                max_lines: Some(DEFAULT_MAX_ENTRIES.saturating_add(16)),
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
        let raw_path = arguments
            .get("path")
            .and_then(JsonValue::as_str)
            .unwrap_or(".")
            .to_owned();
        let max_entries = arguments
            .get("max_entries")
            .and_then(JsonValue::as_u64)
            .and_then(|v| usize::try_from(v).ok())
            .map_or(DEFAULT_MAX_ENTRIES, |v| v.clamp(1, 5_000));

        Box::pin(async move {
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
            if !meta.is_dir {
                return Ok(error_result(format!("`{raw_path}` is not a directory")));
            }
            let mut entries = match env.read_dir(&target).await {
                Ok(entries) => entries,
                Err(err) => {
                    return Ok(error_result(format!(
                        "failed to read directory `{raw_path}`: {err}"
                    )));
                }
            };
            entries.sort_by(|a, b| a.name.cmp(&b.name));

            let mut out = String::new();
            let mut count = 0_usize;
            let mut truncated = false;
            for entry in entries {
                let rel = entry
                    .path
                    .strip_prefix(env.root())
                    .unwrap_or(entry.path.as_path());
                if env.is_sensitive(rel) {
                    continue;
                }
                let display = if entry.is_dir {
                    format!("{}/", entry.name)
                } else {
                    entry.name
                };
                if count >= max_entries
                    || out.len().saturating_add(display.len()) >= DEFAULT_MAX_BYTES
                {
                    truncated = true;
                    break;
                }
                let _ignored = writeln!(out, "{display}");
                count = count.saturating_add(1);
            }
            if truncated {
                let _ignored = write!(out, "[truncated at {count} entries]");
            }
            let text = if out.is_empty() {
                "(empty directory)".to_owned()
            } else {
                out
            };
            Ok(text_result_with_details(
                text,
                json!({
                    "path": env.display_relative(&target),
                    "count": count,
                    "truncated": truncated,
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
