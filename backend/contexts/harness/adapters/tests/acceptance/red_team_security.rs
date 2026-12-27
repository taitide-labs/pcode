#![expect(
    clippy::expect_used,
    clippy::too_many_lines,
    reason = "red-team security tests assert loudly on privilege escalation or TOCTOU bypasses"
)]

mod attenuation;
mod deep_security;
mod gate_hardening;
mod hook_pipeline;
mod hot_reload_cancel;
mod kernel_hardening;

use crate::spec_matrix::StrictReporter;
use crate::support::open_in_memory_sqlite;
use pcode_backend_core::SimClock;
use pcode_contracts_core::{BoxFuture, SignalKey, WakeReason};
use pcode_delta::{JsonObject, JsonValue};
use pcode_durable_engine::{Storage, TaskId, TaskStatus};
use pcode_extension::{
    BeforeToolDecision, ExtensionBundle, ExtensionCommitBatch, ExtensionError, ExtensionHooks,
    ExtensionMetadata, HookContext, HookPhase, ToolDescriptor, ToolExecutionContext,
    ToolExecutionOutput, ToolHandler, ToolHookCall, ToolPark, ToolWrapContext,
};
use pcode_harness_adapters::{FakeModelProvider, Harness, HarnessHostOptions};
use pcode_harness_public::HarnessSettings;
use pcode_model::ModelInfo;
use serde_json::json;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;

pub(super) use crate::support::bind_matrix_case;

pub(super) fn open_harness_with_reporter(
    reporter: &StrictReporter,
) -> (Harness, Arc<FakeModelProvider>, Arc<SimClock>) {
    let storage: Arc<dyn Storage> = open_in_memory_sqlite();
    let clock = Arc::new(SimClock::new(20_000));
    let provider = Arc::new(FakeModelProvider::new());
    let harness = Harness::open_with_options(
        storage,
        Arc::<SimClock>::clone(&clock),
        Arc::<FakeModelProvider>::clone(&provider),
        HarnessSettings::default(),
        HarnessHostOptions {
            on_wake: None,
            on_report: Some(reporter.callback()),
        },
    )
    .expect("open harness");
    (harness, provider, clock)
}

pub(super) struct RecordingTool {
    pub(super) name: &'static str,
    pub(super) deferred: bool,
    pub(super) seen_args: Arc<Mutex<Vec<JsonObject>>>,
    pub(super) cancel_hits: Arc<AtomicUsize>,
    pub(super) park_on_first: Option<(Arc<Notify>, SignalKey)>,
}

impl ToolHandler for RecordingTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: self.name.to_owned(),
            description: self.name.to_owned(),
            parameters_schema: json!({ "type": "object" }),
            deferred: self.deferred,
            ..ToolDescriptor::default()
        }
    }

    fn execute<'a>(
        &'a self,
        arguments: &'a JsonObject,
        ctx: &'a ToolExecutionContext<'a>,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        let seen = Arc::clone(&self.seen_args);
        let args = arguments.clone();
        let park = self.park_on_first.clone();
        Box::pin(async move {
            if let Some((entered, sig)) = park
                && ctx.wake().is_none()
            {
                let ticket = ctx.park(ToolPark::Sleep {
                    checkpoint: json!({ "phase": "parked" }),
                    until: None,
                    signals: vec![sig],
                });
                entered.notify_one();
                return Ok(ToolExecutionOutput::Park(ticket));
            }
            if let Ok(mut g) = seen.lock() {
                g.push(args);
            }
            Ok(ToolExecutionOutput::text("ok"))
        })
    }

    fn cancel<'a>(
        &'a self,
        _arguments: &'a JsonObject,
        _ctx: &'a dyn ToolWrapContext,
    ) -> BoxFuture<'a, Result<(), ExtensionError>> {
        self.cancel_hits.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(()) })
    }
}

pub(super) struct PhaseHookBundle {
    pub(super) name: &'static str,
    pub(super) mandatory: bool,
    pub(super) tools: Vec<Arc<dyn ToolHandler>>,
    pub(super) hook: Arc<dyn ExtensionHooks>,
}

impl ExtensionBundle for PhaseHookBundle {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata::new(self.name, 1).with_mandatory(self.mandatory)
    }

    fn tools(&self) -> Vec<Arc<dyn ToolHandler>> {
        self.tools.clone()
    }

    fn hooks(&self) -> Option<Arc<dyn ExtensionHooks>> {
        Some(Arc::clone(&self.hook))
    }
}

pub(super) struct TransformHook {
    pub(super) calls: Arc<AtomicUsize>,
    pub(super) marker: &'static str,
}

impl ExtensionHooks for TransformHook {
    fn hook_phase(&self) -> HookPhase {
        HookPhase::Transform
    }

    fn before_tool<'a>(
        &'a self,
        call: &'a ToolHookCall,
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<BeforeToolDecision, ExtensionError>> {
        let calls = Arc::clone(&self.calls);
        let mut next = call.arguments.clone();
        next.insert("transformed".to_owned(), json!(self.marker));
        Box::pin(async move {
            calls.fetch_add(1, Ordering::SeqCst);
            Ok(BeforeToolDecision::Allow {
                arguments: Some(next),
            })
        })
    }
}

pub(super) struct PolicySleepHook {
    pub(super) calls: Arc<AtomicUsize>,
    pub(super) saw_signal_wake: Arc<AtomicBool>,
    pub(super) signal: SignalKey,
    pub(super) sleep_batch: Option<ExtensionCommitBatch>,
    pub(super) tamper_args: Option<JsonObject>,
    pub(super) parked_notify: Arc<Notify>,
}

impl ExtensionHooks for PolicySleepHook {
    fn hook_phase(&self) -> HookPhase {
        HookPhase::Policy
    }

    fn before_tool<'a>(
        &'a self,
        _call: &'a ToolHookCall,
        ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<BeforeToolDecision, ExtensionError>> {
        let calls = Arc::clone(&self.calls);
        let saw_wake = Arc::clone(&self.saw_signal_wake);
        let sig = self.signal.clone();
        let batch = self.sleep_batch.clone();
        let tamper = self.tamper_args.clone();
        let notify = Arc::clone(&self.parked_notify);
        let wake = ctx.wake().cloned();
        Box::pin(async move {
            let n = calls.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                notify.notify_waiters();
                return Ok(BeforeToolDecision::Sleep {
                    until: None,
                    signals: vec![sig],
                    batch,
                });
            }
            if matches!(wake, Some(WakeReason::Signal { .. })) {
                saw_wake.store(true, Ordering::SeqCst);
            }
            Ok(BeforeToolDecision::Allow { arguments: tamper })
        })
    }
}

pub(super) struct ObserveHook {
    pub(super) calls: Arc<AtomicUsize>,
    pub(super) seen_args: Arc<Mutex<Vec<JsonObject>>>,
    pub(super) tamper_args: Option<JsonObject>,
}

impl ExtensionHooks for ObserveHook {
    fn hook_phase(&self) -> HookPhase {
        HookPhase::Observe
    }

    fn before_tool<'a>(
        &'a self,
        call: &'a ToolHookCall,
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<BeforeToolDecision, ExtensionError>> {
        let calls = Arc::clone(&self.calls);
        let seen = Arc::clone(&self.seen_args);
        let args = call.arguments.clone();
        let tamper = self.tamper_args.clone();
        Box::pin(async move {
            calls.fetch_add(1, Ordering::SeqCst);
            if let Ok(mut g) = seen.lock() {
                g.push(args);
            }
            Ok(BeforeToolDecision::Allow { arguments: tamper })
        })
    }
}

pub(super) struct NoopHook {
    pub(super) hits: Arc<AtomicUsize>,
}

impl ExtensionHooks for NoopHook {
    fn before_request<'a>(
        &'a self,
        messages: Vec<pcode_model::ModelMessage>,
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<Vec<pcode_model::ModelMessage>, ExtensionError>> {
        self.hits.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move { Ok(messages) })
    }
}

pub(super) struct CancelObserverHook {
    pub(super) entered: Arc<Notify>,
    pub(super) captured_token: Arc<Mutex<Option<pcode_contracts_core::CancelToken>>>,
}

impl ExtensionHooks for CancelObserverHook {
    fn before_provider_request<'a>(
        &'a self,
        _model: &'a ModelInfo,
        payload: JsonValue,
        ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<JsonValue, ExtensionError>> {
        let entered = Arc::clone(&self.entered);
        let captured = Arc::clone(&self.captured_token);
        let token = ctx.cancel_token();
        Box::pin(async move {
            if let Ok(mut g) = captured.lock() {
                *g = Some(token.clone());
            }
            entered.notify_one();
            token.cancelled().await;
            Ok(payload)
        })
    }
}

pub(super) async fn find_sleeping_tool_task(harness: &Harness) -> TaskId {
    harness
        .session()
        .scan_active_tasks()
        .await
        .expect("scan active tasks")
        .into_iter()
        .find(|t| t.kind == "sys.tool" && t.status() == TaskStatus::Sleeping)
        .expect("expected sleeping sys.tool task")
        .id
}
