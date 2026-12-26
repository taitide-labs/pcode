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
pub(crate) struct EditTool {
    env: Arc<LocalExecutionEnv>,
    mutation_queue: Arc<FileMutationQueue>,
}

impl EditTool {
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

impl ToolHandler for EditTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "edit".to_owned(),
            description: "Replaces one unique exact occurrence of old_text with new_text in a UTF-8 file inside the workspace, preserving line endings.".to_owned(),
            parameters_schema: json!({
                "type": "object",
                "required": ["path", "old_text", "new_text"],
                "properties": {
                    "path": { "type": "string", "description": "File path inside the workspace." },
                    "old_text": { "type": "string", "description": "Exact unique text to replace." },
                    "new_text": { "type": "string", "description": "Replacement text." }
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
        let old_text = arguments
            .get("old_text")
            .and_then(JsonValue::as_str)
            .map(str::to_owned);
        let new_text = arguments
            .get("new_text")
            .and_then(JsonValue::as_str)
            .map(str::to_owned);

        Box::pin(async move {
            let Some(requested) = raw_path else {
                return Ok(error_result("missing required string argument `path`"));
            };
            let Some(needle) = old_text else {
                return Ok(error_result("missing required string argument `old_text`"));
            };
            let Some(replacement) = new_text else {
                return Ok(error_result("missing required string argument `new_text`"));
            };
            if needle.is_empty() {
                return Ok(error_result("`old_text` must not be empty"));
            }

            let resolved = match env.resolve_path(&requested) {
                Ok(path) => path,
                Err(err) => return Ok(error_result(err.to_string())),
            };

            let _guard = mutation_queue.lock(&resolved).await;
            let content = match tokio::fs::read_to_string(&resolved).await {
                Ok(text) => text,
                Err(err) => {
                    return Ok(error_result(format!("failed to read `{requested}`: {err}")));
                }
            };

            let updated = match apply_unique_edit(&content, &needle, &replacement) {
                Ok(next) => next,
                Err(err) => return Ok(error_result(err.to_string())),
            };

            if let Err(err) = write_file_atomic(&resolved, updated.as_bytes()).await {
                return Ok(error_result(format!(
                    "failed to write `{requested}`: {err}"
                )));
            }

            let rel = env.display_relative(&resolved);
            Ok(text_result_with_details(
                format!("edited {rel}"),
                json!({
                    "path": rel,
                    "bytes": updated.len(),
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

#[derive(Debug, thiserror::Error)]
enum EditMatchError {
    #[error("`old_text` matched {count} times; provide more surrounding context")]
    Ambiguous { count: usize },

    #[error("`old_text` was not found in file")]
    NotFound,
}

fn apply_unique_edit(
    content: &str,
    old_text: &str,
    new_text: &str,
) -> Result<String, EditMatchError> {
    let has_crlf = content.contains("\r\n");
    let direct_count = content.match_indices(old_text).count();
    if direct_count == 1 {
        let replacement = if has_crlf && (old_text.contains("\r\n") || new_text.contains("\r\n")) {
            normalize_to_crlf(new_text)
        } else {
            new_text.to_owned()
        };
        return Ok(content.replacen(old_text, &replacement, 1));
    }
    if direct_count > 1 {
        return Err(EditMatchError::Ambiguous {
            count: direct_count,
        });
    }

    if has_crlf {
        let crlf_needle = normalize_to_crlf(old_text);
        if crlf_needle != old_text {
            let crlf_count = content.match_indices(&crlf_needle).count();
            if crlf_count == 1 {
                let crlf_replacement = normalize_to_crlf(new_text);
                return Ok(content.replacen(&crlf_needle, &crlf_replacement, 1));
            }
            if crlf_count > 1 {
                return Err(EditMatchError::Ambiguous { count: crlf_count });
            }
        }
    }

    Err(EditMatchError::NotFound)
}

fn normalize_to_crlf(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut prev_cr = false;
    for ch in input.chars() {
        if ch == '\n' && !prev_cr {
            out.push('\r');
        }
        out.push(ch);
        prev_cr = ch == '\r';
    }
    out
}
