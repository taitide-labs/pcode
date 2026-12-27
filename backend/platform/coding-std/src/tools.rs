mod bash;
mod edit;
mod edit_diff;
mod find;
mod grep;
mod ls;
mod read;
mod read_image;
mod walk;
mod write;

use std::sync::Arc;

use pcode_delta::{JsonObject, JsonValue};
use pcode_extension::{ToolControl, ToolExecutionOutput, ToolHandler};
use pcode_model::ToolResultContentBlock;

use crate::CodingStdConfig;
use crate::env::ExecutionEnv;
use crate::mutation_queue::FileMutationQueue;

pub const READ_ONLY_TOOL_NAMES: &[&str] = &["read", "grep", "find", "ls"];
pub const ALL_TOOL_NAMES: &[&str] = &["read", "write", "edit", "bash", "grep", "find", "ls"];

pub(crate) fn build_standard_tools(
    env: &Arc<dyn ExecutionEnv>,
    mutation_queue: &Arc<FileMutationQueue>,
    config: &CodingStdConfig,
) -> Vec<Arc<dyn ToolHandler>> {
    let mut tools: Vec<Arc<dyn ToolHandler>> = vec![Arc::new(read::ReadTool::new(
        Arc::clone(env),
        config.max_read_bytes,
        config.max_read_lines,
        config.max_image_bytes,
    ))];
    if !config.read_only {
        tools.push(Arc::new(write::WriteTool::new(
            Arc::clone(env),
            Arc::clone(mutation_queue),
        )));
        tools.push(Arc::new(edit::EditTool::new(
            Arc::clone(env),
            Arc::clone(mutation_queue),
        )));
        tools.push(Arc::new(bash::BashTool::new(
            Arc::clone(env),
            config.default_bash_timeout_ms,
            config.max_bash_timeout_ms,
            config.max_bash_bytes,
            config.max_bash_lines,
        )));
    }
    tools.push(Arc::new(grep::GrepTool::new(Arc::clone(env))));
    tools.push(Arc::new(find::FindTool::new(Arc::clone(env))));
    tools.push(Arc::new(ls::LsTool::new(Arc::clone(env))));
    tools
}

pub(crate) fn error_result(message: impl Into<String>) -> ToolExecutionOutput {
    ToolExecutionOutput::Result {
        output: Some(vec![ToolResultContentBlock::text(message)]),
        structured_output: None,
        details: None,
        diagnostics: Vec::new(),
        usage: None,
        is_error: true,
        control: ToolControl::default(),
    }
}

pub(crate) fn text_result_with_details(
    text: impl Into<String>,
    details: JsonValue,
    is_error: bool,
) -> ToolExecutionOutput {
    ToolExecutionOutput::Result {
        output: Some(vec![ToolResultContentBlock::text(text)]),
        structured_output: None,
        details: Some(details),
        diagnostics: Vec::new(),
        usage: None,
        is_error,
        control: ToolControl::default(),
    }
}

pub(crate) fn path_subject(arguments: &JsonObject) -> Option<JsonObject> {
    let path = arguments.get("path")?.clone();
    let mut out = JsonObject::new();
    out.insert("path".to_owned(), path);
    Some(out)
}
