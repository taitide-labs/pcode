#![expect(
    clippy::expect_used,
    clippy::too_many_lines,
    reason = "red-team runtime tests assert loudly on invariant or contract violations"
)]

mod namespace_wait;
mod nested_and_schema;

use crate::spec_matrix::StrictReporter;
use pcode_backend_core::SimClock;
use pcode_contracts_core::BoxFuture;
use pcode_delta::JsonObject;
use pcode_durable_engine::Storage;
use pcode_extension::{
    ExtensionBundle, ExtensionCommitBatch, ExtensionError, ExtensionHooks, ExtensionMetadata,
    ExtensionNamespace, HookContext, NestedToolExecutionResult, NestedToolOutcome,
    NestedToolRequest, ToolDescriptor, ToolExecutionContext, ToolExecutionOutput, ToolHandler,
};
use pcode_harness_adapters::{FakeModelProvider, Harness, HarnessHostOptions};
use pcode_harness_public::HarnessSettings;
use serde_json::json;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

pub(super) fn bind_matrix_case(id: &str) {
    assert_ne!(id, "", "matrix case ID must be non-empty");
}

static DB_SEQ: AtomicU64 = AtomicU64::new(0);

pub(super) fn next_db_seq() -> u64 {
    DB_SEQ.fetch_add(1, Ordering::SeqCst)
}

pub(super) fn cleanup_db(path: &Path) {
    let _db = std::fs::remove_file(path);
    let _wal = std::fs::remove_file(path.with_extension("sqlite-wal"));
    let _shm = std::fs::remove_file(path.with_extension("sqlite-shm"));
}

pub(super) fn open_harness(
    storage: Arc<dyn Storage>,
    clock: Arc<SimClock>,
    provider: Arc<FakeModelProvider>,
    reporter: &StrictReporter,
) -> Harness {
    Harness::open_with_options(
        storage,
        clock,
        provider,
        HarnessSettings::default(),
        HarnessHostOptions {
            on_wake: None,
            on_report: Some(reporter.callback()),
        },
    )
    .expect("open harness")
}

pub(super) struct SimpleBundle {
    pub(super) name: &'static str,
    pub(super) tools: Vec<Arc<dyn ToolHandler>>,
    pub(super) namespaces: Vec<ExtensionNamespace>,
    pub(super) hook: Option<Arc<dyn ExtensionHooks>>,
}

impl ExtensionBundle for SimpleBundle {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata::new(self.name, 1)
    }

    fn tools(&self) -> Vec<Arc<dyn ToolHandler>> {
        self.tools.clone()
    }

    fn namespaces(&self) -> Vec<ExtensionNamespace> {
        self.namespaces.clone()
    }

    fn hooks(&self) -> Option<Arc<dyn ExtensionHooks>> {
        self.hook.clone()
    }
}

pub(super) struct SimpleTool {
    pub(super) name: &'static str,
    pub(super) namespace: Option<&'static str>,
    pub(super) response: &'static str,
    pub(super) is_error: bool,
    pub(super) return_err: bool,
}

impl ToolHandler for SimpleTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: self.name.to_owned(),
            description: self.name.to_owned(),
            parameters_schema: json!({ "type": "object" }),
            namespace: self.namespace.map(str::to_owned),
            ..ToolDescriptor::default()
        }
    }

    fn execute<'a>(
        &'a self,
        _arguments: &'a JsonObject,
        _ctx: &'a ToolExecutionContext<'a>,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        let resp = self.response;
        let is_err = self.is_error;
        let fail = self.return_err;
        Box::pin(async move {
            if fail {
                return Err(ExtensionError::execution(resp));
            }
            if is_err {
                return Ok(ToolExecutionOutput::error_text(resp));
            }
            Ok(ToolExecutionOutput::text(resp))
        })
    }
}

pub(super) struct NestedCallerTool {
    pub(super) name: &'static str,
    pub(super) target_tool: &'static str,
    pub(super) target_ns: Option<&'static str>,
    pub(super) key: &'static str,
    pub(super) observed: Arc<Mutex<Vec<NestedToolExecutionResult>>>,
}

impl ToolHandler for NestedCallerTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: self.name.to_owned(),
            description: self.name.to_owned(),
            parameters_schema: json!({ "type": "object" }),
            ..ToolDescriptor::default()
        }
    }

    fn execute<'a>(
        &'a self,
        _arguments: &'a JsonObject,
        ctx: &'a ToolExecutionContext<'a>,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        let target = self.target_tool;
        let ns = self.target_ns;
        let key = self.key;
        let obs = Arc::clone(&self.observed);
        Box::pin(async move {
            let outcome = ctx
                .execute_tool(NestedToolRequest {
                    key: Some(key.to_owned()),
                    tool_name: target.to_owned(),
                    arguments: JsonObject::new(),
                    namespace: ns.map(str::to_owned),
                    wait: true,
                    progress: Some(false),
                })
                .await?;
            if let NestedToolOutcome::Completed(res) = outcome {
                let is_err = res.is_error;
                let text = res.error_text.clone().unwrap_or_else(|| "ok".to_owned());
                if let Ok(mut g) = obs.lock() {
                    g.push(*res);
                }
                return Ok(if is_err {
                    ToolExecutionOutput::error_text(text)
                } else {
                    ToolExecutionOutput::text(text)
                });
            }
            Ok(ToolExecutionOutput::text("handle"))
        })
    }
}

pub(super) struct BatchOpTool {
    pub(super) name: &'static str,
    pub(super) ops:
        Arc<dyn Fn(pcode_durable_engine::ConversationId) -> ExtensionCommitBatch + Send + Sync>,
    pub(super) created_cids: Arc<Mutex<Vec<pcode_durable_engine::ConversationId>>>,
}

impl ToolHandler for BatchOpTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: self.name.to_owned(),
            description: self.name.to_owned(),
            parameters_schema: json!({ "type": "object" }),
            ..ToolDescriptor::default()
        }
    }

    fn execute<'a>(
        &'a self,
        _arguments: &'a JsonObject,
        ctx: &'a ToolExecutionContext<'a>,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        let batch = (self.ops)(ctx.conversation_id());
        let recorded = Arc::clone(&self.created_cids);
        Box::pin(async move {
            let receipt = ctx.commit_batch(batch).await?;
            if let Ok(mut g) = recorded.lock() {
                g.extend(receipt.created_conversations);
            }
            Ok(ToolExecutionOutput::text("committed"))
        })
    }
}

pub(super) struct RootCheckHook {
    pub(super) seen: Arc<Mutex<Vec<(pcode_durable_engine::ConversationId, bool)>>>,
}

impl ExtensionHooks for RootCheckHook {
    fn before_request<'a>(
        &'a self,
        messages: Vec<pcode_model::ModelMessage>,
        ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<Vec<pcode_model::ModelMessage>, ExtensionError>> {
        if let Ok(mut g) = self.seen.lock() {
            g.push((ctx.conversation_id(), ctx.is_root_conversation()));
        }
        Box::pin(async move { Ok(messages) })
    }
}
