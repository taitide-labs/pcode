use std::collections::BTreeMap;
use std::num::NonZeroU64;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use pcode_coding_std::{CodingStdConfig, CodingStdExtension};
use pcode_contracts_core::{
    BoxFuture, CancelSignal, CancelToken, ConversationId, DocumentAddress, EntryId, EntryPageQuery,
    EntryRecord, Page, SignalSpec, SignalState, SubmissionId, TaskId,
};
use pcode_delta::{JsonObject, JsonValue};
use pcode_extension::{
    AgentSnapshot, ExtensionBundle, ExtensionError, ExtensionSubmitDraft, HookContext, OutputSkip,
    PromptInput, RetainedOutput, ToolExecutionOutput, ToolWrapContext, WrappedToolChain,
};
use pcode_model::ToolResultContentBlock;
use tokio::sync::Notify;

#[derive(Debug, Default)]
pub(crate) struct ManualCancel {
    cancelled: AtomicBool,
    notify: Notify,
}

impl ManualCancel {
    pub(crate) fn cancel(&self) {
        self.cancelled.store(true, Ordering::SeqCst);
        self.notify.notify_waiters();
    }
}

impl CancelSignal for ManualCancel {
    fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst)
    }

    fn cancelled(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            loop {
                if self.cancelled.load(Ordering::SeqCst) {
                    return;
                }
                let notified = self.notify.notified();
                if self.cancelled.load(Ordering::SeqCst) {
                    return;
                }
                notified.await;
            }
        })
    }
}

static TEST_DIR_SEQ: AtomicU64 = AtomicU64::new(0);

pub(crate) fn temp_workspace(label: &str) -> Result<PathBuf, Box<dyn std::error::Error>> {
    let seq = TEST_DIR_SEQ.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id();
    let dir = std::env::temp_dir().join(format!("pcode-coding-std-rt-{label}-{pid}-{seq}"));
    if dir.exists() {
        std::fs::remove_dir_all(&dir)?;
    }
    std::fs::create_dir_all(&dir)?;
    Ok(dir)
}

#[derive(Debug, Default)]
pub(crate) struct StubToolCtx {
    pub(crate) cancel: CancelToken,
    pub(crate) output_chunks: Arc<Mutex<Vec<String>>>,
    pub(crate) retained: Arc<Mutex<String>>,
    pub(crate) details: Arc<Mutex<Vec<JsonValue>>>,
}

impl StubToolCtx {
    pub(crate) fn new(cancel: CancelToken) -> Self {
        Self {
            cancel,
            output_chunks: Arc::new(Mutex::new(Vec::new())),
            retained: Arc::new(Mutex::new(String::new())),
            details: Arc::new(Mutex::new(Vec::new())),
        }
    }

    pub(crate) fn chunks(&self) -> Vec<String> {
        self.output_chunks
            .lock()
            .map_or_else(|_| Vec::new(), |g| g.clone())
    }
}

impl HookContext for StubToolCtx {
    fn conversation_id(&self) -> ConversationId {
        ConversationId::from(NonZeroU64::MIN)
    }

    fn task_id(&self) -> TaskId {
        TaskId::from(NonZeroU64::MIN)
    }

    fn now_ms(&self) -> u64 {
        0
    }

    fn cancel_token(&self) -> CancelToken {
        self.cancel.clone()
    }

    fn read_signal<'a>(
        &'a self,
        _spec: &'a SignalSpec,
        _key: &'a str,
    ) -> BoxFuture<'a, Result<Option<SignalState>, ExtensionError>> {
        Box::pin(async { Ok(None) })
    }

    fn memo_put<'a>(
        &'a self,
        _name: &'a str,
        candidate: JsonValue,
    ) -> BoxFuture<'a, Result<JsonValue, ExtensionError>> {
        Box::pin(async move { Ok(candidate) })
    }

    fn snapshot_doc<'a>(
        &'a self,
        _address: &'a DocumentAddress,
    ) -> BoxFuture<'a, Result<Option<Arc<JsonObject>>, ExtensionError>> {
        Box::pin(async { Ok(None) })
    }

    fn get_entry(
        &self,
        _entry_id: EntryId,
    ) -> BoxFuture<'_, Result<Option<EntryRecord>, ExtensionError>> {
        Box::pin(async { Ok(None) })
    }

    fn list_entries<'a>(
        &'a self,
        _query: &'a EntryPageQuery,
    ) -> BoxFuture<'a, Result<Page<EntryRecord>, ExtensionError>> {
        Box::pin(async {
            Ok(Page {
                items: Vec::new(),
                next: None,
            })
        })
    }

    fn agent_snapshot(&self) -> BoxFuture<'_, Result<AgentSnapshot, ExtensionError>> {
        Box::pin(async { Ok(AgentSnapshot::default()) })
    }
}

impl ToolWrapContext for StubToolCtx {
    fn call_id(&self) -> &'static str {
        "call-rt-1"
    }

    fn checkpoint(&self) -> Option<&JsonValue> {
        None
    }

    fn report_output(
        &self,
        chunk: String,
        _skipped: Option<OutputSkip>,
    ) -> BoxFuture<'_, Result<(), ExtensionError>> {
        let chunks = Arc::clone(&self.output_chunks);
        let retained = Arc::clone(&self.retained);
        Box::pin(async move {
            if let Ok(mut guard) = chunks.lock() {
                guard.push(chunk.clone());
            }
            if let Ok(mut guard) = retained.lock() {
                guard.push_str(&chunk);
            }
            Ok(())
        })
    }

    fn retained_output(&self) -> RetainedOutput {
        let text = self
            .retained
            .lock()
            .map_or_else(|_| String::new(), |g| g.clone());
        RetainedOutput {
            text,
            truncated: false,
        }
    }

    fn report_details(&self, value: JsonValue) -> BoxFuture<'_, Result<(), ExtensionError>> {
        let details = Arc::clone(&self.details);
        Box::pin(async move {
            if let Ok(mut guard) = details.lock() {
                guard.push(value);
            }
            Ok(())
        })
    }

    fn create_owned_conversation(
        &self,
        _agent_patch: Option<pcode_extension::AgentPatch>,
    ) -> BoxFuture<'_, Result<ConversationId, ExtensionError>> {
        Box::pin(async { Err(ExtensionError::unsupported("not used")) })
    }

    fn submit(
        &self,
        _conversation_id: ConversationId,
        _draft: ExtensionSubmitDraft,
    ) -> BoxFuture<'_, Result<SubmissionId, ExtensionError>> {
        Box::pin(async { Err(ExtensionError::unsupported("not used")) })
    }
}

pub(crate) async fn exec_tool(
    ext: &CodingStdExtension,
    name: &str,
    args: JsonObject,
    ctx: &StubToolCtx,
) -> Result<ToolExecutionOutput, ExtensionError> {
    let tool = ext
        .tools()
        .into_iter()
        .find(|t| t.descriptor().name == name)
        .ok_or_else(|| ExtensionError::execution(format!("missing tool `{name}`")))?;
    let chain = WrappedToolChain::new(tool);
    chain.execute(&args, ctx).await
}

pub(crate) fn unpack_result(output: ToolExecutionOutput) -> (String, Option<JsonValue>, bool) {
    match output {
        ToolExecutionOutput::Result {
            output,
            details,
            is_error,
            ..
        } => {
            let text = output
                .unwrap_or_default()
                .into_iter()
                .filter_map(|block| match block {
                    ToolResultContentBlock::Text(t) => Some(t.text),
                    ToolResultContentBlock::Image(_) | _ => None,
                })
                .collect::<String>();
            (text, details, is_error)
        }
        other @ ToolExecutionOutput::Park(_) => {
            (format!("unexpected output: {other:?}"), None, true)
        }
    }
}

pub(crate) fn obj(pairs: &[(&str, JsonValue)]) -> JsonObject {
    let mut map = JsonObject::new();
    for (k, v) in pairs {
        map.insert((*k).to_owned(), v.clone());
    }
    map
}

pub(crate) fn prompt_input() -> PromptInput {
    PromptInput {
        conversation_id: ConversationId::from(NonZeroU64::MIN),
        agent: AgentSnapshot::default(),
        shown_sections: BTreeMap::new(),
        latest_entry_id: None,
    }
}

pub(crate) fn make_ext(
    root: &std::path::Path,
) -> Result<CodingStdExtension, Box<dyn std::error::Error>> {
    Ok(CodingStdExtension::new(CodingStdConfig::new(root))?)
}
