use std::sync::Arc;

use pcode_delta::{JsonObject, JsonValue};
use pcode_extension::{
    BoxFuture, ExtensionError, ReplayPolicy, ToolDescriptor, ToolExecutionContext,
    ToolExecutionOutput, ToolHandler, ToolSubjectOutcome,
};
use serde_json::json;

use crate::env::LocalExecutionEnv;
use crate::mutation_queue::FileMutationQueue;
use crate::tools::{error_result, path_subject, text_result_with_details, write_file_atomic};

#[derive(Debug)]
pub(crate) struct WriteTool {
    env: Arc<LocalExecutionEnv>,
    mutation_queue: Arc<FileMutationQueue>,
}

impl WriteTool {
    pub(crate) const fn new(
        env: Arc<LocalExecutionEnv>,
        mutation_queue: Arc<FileMutationQueue>,
    ) -> Self {
        Self {
            env,
            mutation_queue,
        }
    }
}

impl ToolHandler for WriteTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "write".to_owned(),
            description: "Writes UTF-8 content to a file inside the workspace, creating parent directories if needed.".to_owned(),
            parameters_schema: json!({
                "type": "object",
                "required": ["path", "content"],
                "properties": {
                    "path": { "type": "string", "description": "Destination file path inside the workspace." },
                    "content": { "type": "string", "description": "Full UTF-8 content to write." }
                }
            }),
            replay_policy: ReplayPolicy::Unsafe,
            ..ToolDescriptor::default()
        }
    }

    fn execute<'a>(
        &'a self,
        arguments: &'a JsonObject,
        _ctx: &'a ToolExecutionContext<'a>,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        let env = Arc::clone(&self.env);
        let mutation_queue = Arc::clone(&self.mutation_queue);
        let raw_path = arguments
            .get("path")
            .and_then(JsonValue::as_str)
            .map(str::to_owned);
        let content = arguments
            .get("content")
            .and_then(JsonValue::as_str)
            .map(str::to_owned);

        Box::pin(async move {
            let Some(requested) = raw_path else {
                return Ok(error_result("missing required string argument `path`"));
            };
            let Some(body) = content else {
                return Ok(error_result("missing required string argument `content`"));
            };
            let resolved = match env.resolve_path(&requested) {
                Ok(path) => path,
                Err(err) => return Ok(error_result(err.to_string())),
            };

            let _guard = mutation_queue.lock(&resolved).await;
            let bytes = body.len();
            if let Err(err) = write_file_atomic(&resolved, body.as_bytes()).await {
                return Ok(error_result(format!(
                    "failed to write `{requested}`: {err}"
                )));
            }
            let rel = env.display_relative(&resolved);
            Ok(text_result_with_details(
                format!("wrote {bytes} bytes to {rel}"),
                json!({
                    "path": rel,
                    "bytes": bytes,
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
