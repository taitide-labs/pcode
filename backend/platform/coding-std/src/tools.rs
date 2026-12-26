mod bash;
mod edit;
mod read;
mod write;

use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use pcode_delta::{JsonObject, JsonValue};
use pcode_extension::{ToolControl, ToolExecutionOutput, ToolHandler};
use pcode_model::ToolResultContentBlock;
use tokio::fs::OpenOptions;
use tokio::io::AsyncWriteExt;

use crate::CodingStdConfig;
use crate::env::LocalExecutionEnv;
use crate::mutation_queue::FileMutationQueue;

static TEMP_FILE_SEQ: AtomicU64 = AtomicU64::new(0);

pub(crate) fn build_standard_tools(
    env: &Arc<LocalExecutionEnv>,
    mutation_queue: &Arc<FileMutationQueue>,
    config: &CodingStdConfig,
) -> Vec<Arc<dyn ToolHandler>> {
    vec![
        Arc::new(read::ReadTool::new(
            Arc::clone(env),
            config.max_read_bytes,
            config.max_read_lines,
        )),
        Arc::new(write::WriteTool::new(
            Arc::clone(env),
            Arc::clone(mutation_queue),
        )),
        Arc::new(edit::EditTool::new(
            Arc::clone(env),
            Arc::clone(mutation_queue),
        )),
        Arc::new(bash::BashTool::new(
            Arc::clone(env),
            config.default_bash_timeout_ms,
            config.max_bash_timeout_ms,
            config.max_bash_bytes,
            config.max_bash_lines,
        )),
    ]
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

pub(crate) async fn write_file_atomic(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let parent = path
        .parent()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "target path has no parent"))?;
    tokio::fs::create_dir_all(parent).await?;

    let tmp_path = next_temp_path(parent);
    let write_res = async {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp_path)
            .await?;
        file.write_all(bytes).await?;
        file.sync_all().await?;
        drop(file);
        tokio::fs::rename(&tmp_path, path).await
    }
    .await;

    if write_res.is_err() {
        let _ignored = tokio::fs::remove_file(&tmp_path).await;
    }
    write_res
}

fn next_temp_path(parent: &Path) -> PathBuf {
    let seq = TEMP_FILE_SEQ.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id();
    parent.join(format!(".pcode-tmp-{pid}-{seq}"))
}
