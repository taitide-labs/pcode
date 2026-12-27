use pcode_delta::{JsonObject, JsonValue};
use pcode_extension::{
    BoxFuture, ExtensionBundle, ExtensionError, ExtensionMetadata, ReplayPolicy, ToolControl,
    ToolDescriptor, ToolExecutionContext, ToolExecutionOutput, ToolHandler, ToolSubjectOutcome,
};
use pcode_model::ToolResultContentBlock;
use serde_json::json;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

#[derive(Debug)]
pub struct CodingToolsExtension {
    files: Arc<Mutex<BTreeMap<String, String>>>,
}

impl CodingToolsExtension {
    #[must_use]
    pub fn new(initial: BTreeMap<String, String>) -> Self {
        Self {
            files: Arc::new(Mutex::new(initial)),
        }
    }

    #[must_use]
    pub fn read_workspace(&self, path: &str) -> Option<String> {
        self.files.lock().ok().and_then(|m| m.get(path).cloned())
    }
}

struct ReadFileTool(Arc<Mutex<BTreeMap<String, String>>>);

impl ToolHandler for ReadFileTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "read_file".to_owned(),
            description: "Reads a UTF-8 file from workspace".to_owned(),
            parameters_schema: json!({
                "type": "object",
                "required": ["path"],
                "properties": { "path": { "type": "string" } }
            }),
            replay_policy: ReplayPolicy::Safe,
            ..ToolDescriptor::default()
        }
    }

    fn execute<'a>(
        &'a self,
        arguments: &'a JsonObject,
        _ctx: &'a ToolExecutionContext<'a>,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        let path = arguments
            .get("path")
            .and_then(JsonValue::as_str)
            .unwrap_or("")
            .to_owned();
        let files = Arc::clone(&self.0);
        Box::pin(async move {
            let content = files
                .lock()
                .ok()
                .and_then(|m| m.get(&path).cloned())
                .ok_or_else(|| ExtensionError::execution(format!("file not found: {path}")))?;
            Ok(ToolExecutionOutput::Result {
                output: Some(vec![ToolResultContentBlock::text(content)]),
                structured_output: None,
                details: Some(json!({ "path": path })),
                diagnostics: Vec::new(),
                usage: None,
                is_error: false,
                control: ToolControl::default(),
            })
        })
    }

    fn subject(
        &self,
        arguments: &JsonObject,
        _outcome: Option<&ToolSubjectOutcome>,
    ) -> Option<JsonObject> {
        let path = arguments.get("path")?.clone();
        let mut out = JsonObject::new();
        out.insert("path".to_owned(), path);
        Some(out)
    }
}

struct WriteFileTool(Arc<Mutex<BTreeMap<String, String>>>);

impl ToolHandler for WriteFileTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "write_file".to_owned(),
            description: "Writes a UTF-8 file to workspace".to_owned(),
            parameters_schema: json!({
                "type": "object",
                "required": ["path", "content"],
                "properties": {
                    "path": { "type": "string" },
                    "content": { "type": "string" }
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
        let path = arguments
            .get("path")
            .and_then(JsonValue::as_str)
            .unwrap_or("")
            .to_owned();
        let content = arguments
            .get("content")
            .and_then(JsonValue::as_str)
            .unwrap_or("")
            .to_owned();
        let files = Arc::clone(&self.0);
        Box::pin(async move {
            if let Ok(mut guard) = files.lock() {
                guard.insert(path.clone(), content);
            }
            Ok(ToolExecutionOutput::text(format!("wrote {path}")))
        })
    }
}

impl ExtensionBundle for CodingToolsExtension {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: "coding-tools".to_owned(),
            version: 1,
            mandatory: false,
        }
    }

    fn tools(&self) -> Vec<Arc<dyn ToolHandler>> {
        vec![
            Arc::new(ReadFileTool(Arc::clone(&self.files))),
            Arc::new(WriteFileTool(Arc::clone(&self.files))),
        ]
    }
}
