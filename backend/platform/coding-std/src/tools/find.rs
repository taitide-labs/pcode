use std::fmt::Write as _;
use std::sync::Arc;

use pcode_delta::{JsonObject, JsonValue};
use pcode_extension::{
    BoxFuture, ExtensionError, OutputRetain, ReplayPolicy, ToolDescriptor, ToolExecutionContext,
    ToolExecutionOutput, ToolHandler, ToolOutputLimits, ToolSubjectOutcome,
};
use serde_json::json;

use crate::env::ExecutionEnv;
use crate::tools::walk::{collect_workspace_files, matches_glob_target, to_posix_rel};
use crate::tools::{error_result, path_subject, text_result_with_details};

const DEFAULT_MAX_RESULTS: usize = 500;
const DEFAULT_MAX_BYTES: usize = 64 * 1024;
const MAX_SCAN_FILES: usize = 10_000;

#[derive(Debug)]
pub(crate) struct FindTool {
    env: Arc<dyn ExecutionEnv>,
}

impl FindTool {
    pub(crate) fn new(env: Arc<dyn ExecutionEnv>) -> Self {
        Self { env }
    }
}

impl ToolHandler for FindTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "find".to_owned(),
            description: "Finds files in the workspace matching a glob pattern, skipping sensitive paths, .git, target, and node_modules.".to_owned(),
            parameters_schema: json!({
                "type": "object",
                "properties": {
                    "pattern": { "type": "string", "description": "Glob pattern such as '*.rs' or 'src/**/*.md' (default '*')." },
                    "path": { "type": "string", "description": "Optional directory path relative to workspace root." },
                    "max_results": { "type": "integer", "minimum": 1, "description": "Maximum number of paths to return (default 500)." }
                }
            }),
            replay_policy: ReplayPolicy::Safe,
            output_limits: Some(ToolOutputLimits {
                max_bytes: Some(DEFAULT_MAX_BYTES),
                max_lines: Some(DEFAULT_MAX_RESULTS.saturating_add(16)),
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
            .unwrap_or("*")
            .to_owned();
        let raw_path = arguments
            .get("path")
            .and_then(JsonValue::as_str)
            .unwrap_or(".")
            .to_owned();
        let max_results = arguments
            .get("max_results")
            .and_then(JsonValue::as_u64)
            .and_then(|v| usize::try_from(v).ok())
            .map_or(DEFAULT_MAX_RESULTS, |v| v.clamp(1, 5_000));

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
            let files = collect_workspace_files(env.as_ref(), &target, MAX_SCAN_FILES).await;
            let mut matched: Vec<String> = files
                .iter()
                .map(|p| to_posix_rel(env.as_ref(), p))
                .filter(|rel| matches_glob_target(&pattern, rel))
                .collect();
            matched.sort();

            let mut out = String::new();
            let mut count = 0_usize;
            let mut truncated = false;
            for rel in &matched {
                if count >= max_results || out.len().saturating_add(rel.len()) >= DEFAULT_MAX_BYTES
                {
                    truncated = true;
                    break;
                }
                let _ignored = writeln!(out, "{rel}");
                count = count.saturating_add(1);
            }
            if truncated {
                let _ignored = write!(out, "[truncated: showing {count} of {}]", matched.len());
            }
            let text = if out.is_empty() {
                "no files matched".to_owned()
            } else {
                out
            };
            Ok(text_result_with_details(
                text,
                json!({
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
