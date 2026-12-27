use std::sync::Arc;

use pcode_delta::{JsonObject, JsonValue};
use pcode_extension::{
    BoxFuture, ExtensionError, ReplayPolicy, ToolDescriptor, ToolExecutionContext,
    ToolExecutionOutput, ToolHandler, ToolSubjectOutcome,
};
use serde_json::json;

use crate::env::ExecutionEnv;
use crate::mutation_queue::FileMutationQueue;
use crate::tools::edit_diff::{
    LineEnding, detect_line_ending, generate_unified_diff, normalize_to_crlf, restore_line_ending,
    strip_bom,
};
use crate::tools::{error_result, path_subject, text_result_with_details};

#[derive(Debug)]
pub(crate) struct EditTool {
    env: Arc<dyn ExecutionEnv>,
    mutation_queue: Arc<FileMutationQueue>,
}

impl EditTool {
    pub(crate) fn new(env: Arc<dyn ExecutionEnv>, mutation_queue: Arc<FileMutationQueue>) -> Self {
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
            description: "Applies one unique exact edit (old_text/new_text) or multiple atomic non-overlapping edits (edits: [{old_text, new_text}]) to a UTF-8 file, preserving BOM and line endings and returning a unified diff.".to_owned(),
            parameters_schema: json!({
                "type": "object",
                "required": ["path"],
                "properties": {
                    "path": { "type": "string", "description": "File path inside the workspace." },
                    "old_text": { "type": "string", "description": "Exact unique text to replace (legacy single-edit form)." },
                    "new_text": { "type": "string", "description": "Replacement text (legacy single-edit form)." },
                    "edits": {
                        "type": "array",
                        "minItems": 1,
                        "description": "Atomic non-overlapping replacements matched against the original file.",
                        "items": {
                            "type": "object",
                            "required": ["old_text", "new_text"],
                            "properties": {
                                "old_text": { "type": "string" },
                                "new_text": { "type": "string" }
                            }
                        }
                    }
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
        let parsed_edits = parse_edits(arguments);

        Box::pin(async move {
            let Some(requested) = raw_path else {
                return Ok(error_result("missing required string argument `path`"));
            };
            let edits = match parsed_edits {
                Ok(edits) => edits,
                Err(err) => return Ok(error_result(err.to_string())),
            };

            let resolved = match env.resolve_path(&requested) {
                Ok(path) => path,
                Err(err) => return Ok(error_result(err.to_string())),
            };

            let _guard = mutation_queue.lock(&resolved).await;
            let raw_content = match env.read_to_string(&resolved).await {
                Ok(text) => text,
                Err(err) => {
                    return Ok(error_result(format!("failed to read `{requested}`: {err}")));
                }
            };

            let (has_bom, body) = strip_bom(&raw_content);
            let ending = detect_line_ending(body);
            let updated_body = match apply_atomic_edits(body, &edits, ending) {
                Ok(next) => next,
                Err(err) => return Ok(error_result(err.to_string())),
            };
            let updated = if has_bom {
                format!("\u{FEFF}{updated_body}")
            } else {
                updated_body.clone()
            };

            if let Err(err) = env.write_file_atomic(&resolved, updated.as_bytes()).await {
                return Ok(error_result(format!(
                    "failed to write `{requested}`: {err}"
                )));
            }

            let rel = env.display_relative(&resolved);
            let diff = generate_unified_diff(&rel, body, &updated_body);
            let edit_count = edits.len();
            let summary = if diff.unified.is_empty() {
                format!("edited {rel} ({edit_count} edit(s))")
            } else {
                format!("edited {rel} ({edit_count} edit(s))\n{}", diff.unified)
            };
            Ok(text_result_with_details(
                summary,
                json!({
                    "path": rel,
                    "bytes": updated.len(),
                    "editsApplied": edit_count,
                    "firstChangedLine": diff.first_changed_line,
                    "diff": diff.unified,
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

struct EditSpec {
    old_text: String,
    new_text: String,
}

struct MatchedSpan {
    index: usize,
    start: usize,
    end: usize,
    replacement: String,
}

#[derive(Debug, thiserror::Error)]
enum EditMatchError {
    #[error("edit[{index}] `old_text` matched {count} times; provide more surrounding context")]
    Ambiguous { index: usize, count: usize },

    #[error("edit[{index}] `old_text` was not found in file")]
    NotFound { index: usize },

    #[error("edit[{first}] and edit[{second}] overlap")]
    Overlapping { first: usize, second: usize },

    #[error("edits produced no change to file")]
    NoChange,
}

#[derive(Debug, thiserror::Error)]
enum EditParseError {
    #[error("edits[{index}] must be an object")]
    NotObject { index: usize },

    #[error("edits[{index}] missing string `{field}`")]
    MissingField { index: usize, field: &'static str },

    #[error("edits[{index}].old_text must not be empty")]
    EmptyIndexedOldText { index: usize },

    #[error("`old_text` must not be empty")]
    EmptyLegacyOldText,

    #[error("missing required string argument `{field}`")]
    MissingLegacyField { field: &'static str },

    #[error("provide either `edits` array or `old_text`/`new_text`")]
    NoEditsProvided,
}

fn parse_edits(arguments: &JsonObject) -> Result<Vec<EditSpec>, EditParseError> {
    let mut edits = Vec::new();
    if let Some(arr) = arguments.get("edits").and_then(JsonValue::as_array) {
        for (index, item) in arr.iter().enumerate() {
            let Some(obj) = item.as_object() else {
                return Err(EditParseError::NotObject { index });
            };
            let old = obj
                .get("old_text")
                .or_else(|| obj.get("oldText"))
                .and_then(JsonValue::as_str)
                .ok_or(EditParseError::MissingField {
                    index,
                    field: "old_text",
                })?;
            let new = obj
                .get("new_text")
                .or_else(|| obj.get("newText"))
                .and_then(JsonValue::as_str)
                .ok_or(EditParseError::MissingField {
                    index,
                    field: "new_text",
                })?;
            if old.is_empty() {
                return Err(EditParseError::EmptyIndexedOldText { index });
            }
            edits.push(EditSpec {
                old_text: old.to_owned(),
                new_text: new.to_owned(),
            });
        }
    }

    let legacy_old = arguments.get("old_text").and_then(JsonValue::as_str);
    let legacy_new = arguments.get("new_text").and_then(JsonValue::as_str);
    match (legacy_old, legacy_new) {
        (Some(old), Some(new)) => {
            if old.is_empty() {
                return Err(EditParseError::EmptyLegacyOldText);
            }
            edits.push(EditSpec {
                old_text: old.to_owned(),
                new_text: new.to_owned(),
            });
        }
        (Some(_), None) => {
            return Err(EditParseError::MissingLegacyField { field: "new_text" });
        }
        (None, Some(_)) => {
            return Err(EditParseError::MissingLegacyField { field: "old_text" });
        }
        (None, None) => {}
    }

    if edits.is_empty() {
        return Err(EditParseError::NoEditsProvided);
    }
    Ok(edits)
}

fn apply_atomic_edits(
    content: &str,
    edits: &[EditSpec],
    ending: LineEnding,
) -> Result<String, EditMatchError> {
    let mut spans = Vec::with_capacity(edits.len());
    for (index, edit) in edits.iter().enumerate() {
        let span = find_unique_span(content, edit, index, ending)?;
        spans.push(span);
    }

    spans.sort_by_key(|span| span.start);
    for pair in spans.windows(2) {
        if let [first, second] = pair
            && first.end > second.start
        {
            return Err(EditMatchError::Overlapping {
                first: first.index,
                second: second.index,
            });
        }
    }

    let mut out = content.to_owned();
    for span in spans.into_iter().rev() {
        if span.start <= span.end && span.end <= out.len() {
            out.replace_range(span.start..span.end, &span.replacement);
        }
    }
    if out == content {
        return Err(EditMatchError::NoChange);
    }
    Ok(out)
}

fn find_unique_span(
    content: &str,
    edit: &EditSpec,
    index: usize,
    ending: LineEnding,
) -> Result<MatchedSpan, EditMatchError> {
    let direct: Vec<(usize, &str)> = content.match_indices(&edit.old_text).collect();
    if let [(start, matched)] = direct.as_slice() {
        let replacement = restore_line_ending(&edit.new_text, ending);
        return Ok(MatchedSpan {
            index,
            start: *start,
            end: start.saturating_add(matched.len()),
            replacement,
        });
    }
    if direct.len() > 1 {
        return Err(EditMatchError::Ambiguous {
            index,
            count: direct.len(),
        });
    }

    if ending == LineEnding::Crlf || content.contains("\r\n") {
        let crlf_needle = normalize_to_crlf(&edit.old_text);
        if crlf_needle != edit.old_text {
            let crlf_matches: Vec<(usize, &str)> = content.match_indices(&crlf_needle).collect();
            if let [(start, matched)] = crlf_matches.as_slice() {
                let replacement = normalize_to_crlf(&edit.new_text);
                return Ok(MatchedSpan {
                    index,
                    start: *start,
                    end: start.saturating_add(matched.len()),
                    replacement,
                });
            }
            if crlf_matches.len() > 1 {
                return Err(EditMatchError::Ambiguous {
                    index,
                    count: crlf_matches.len(),
                });
            }
        }
    }

    Err(EditMatchError::NotFound { index })
}
