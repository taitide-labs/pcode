use pcode_delta::{JsonObject, JsonValue};
use pcode_extension::{
    BatchConversationTarget, BoxFuture, CancelToken, CompactString, DocumentAddress,
    DocumentScopeKey, EntryDraft, ExtensionBundle, ExtensionCommitBatch, ExtensionError,
    ExtensionMetadata, ExtensionTaskHandler, ExtensionTaskRuntime, ExtensionTaskStep,
    ExtensionWriteOp, JoinPolicy, ReplayPolicy, SignalKey, SignalSpec, SignalState, TaskId,
    TaskOutcome, ToolControl, ToolDescriptor, ToolExecutionContext, ToolExecutionMode,
    ToolExecutionOutput, ToolHandler, ToolPark, WakeReason,
};
use pcode_model::ToolResultContentBlock;
use serde_json::json;
use std::future::poll_fn;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Poll, Waker};

#[derive(Debug, Default)]
struct BarrierState {
    arrived: usize,
    released: bool,
    wakers: Vec<Waker>,
}

#[derive(Debug, Clone)]
struct AsyncBarrier {
    parties: usize,
    state: Arc<Mutex<BarrierState>>,
    in_flight: Arc<AtomicUsize>,
    peak_concurrent: Arc<AtomicUsize>,
}

impl AsyncBarrier {
    fn new(parties: usize) -> Self {
        Self {
            parties,
            state: Arc::new(Mutex::new(BarrierState::default())),
            in_flight: Arc::new(AtomicUsize::new(0)),
            peak_concurrent: Arc::new(AtomicUsize::new(0)),
        }
    }

    fn peak_concurrent(&self) -> usize {
        self.peak_concurrent.load(Ordering::SeqCst)
    }

    fn wait(&self, cancel: CancelToken) -> BoxFuture<'_, Result<usize, ExtensionError>> {
        let state = Arc::clone(&self.state);
        let parties = self.parties;
        let in_flight = Arc::clone(&self.in_flight);
        let peak_concurrent = Arc::clone(&self.peak_concurrent);
        Box::pin(async move {
            let current = in_flight.fetch_add(1, Ordering::SeqCst).saturating_add(1);
            peak_concurrent.fetch_max(current, Ordering::SeqCst);

            let mut entered = false;
            let mut cancel_fut = cancel.cancelled();
            let result = poll_fn(move |cx| {
                if entered {
                    let Ok(mut guard) = state.lock() else {
                        return Poll::Ready(Err(ExtensionError::execution(
                            "barrier lock poisoned",
                        )));
                    };
                    if guard.released {
                        return Poll::Ready(Ok(guard.arrived));
                    }
                    guard.wakers.push(cx.waker().clone());
                } else {
                    let Ok(mut guard) = state.lock() else {
                        return Poll::Ready(Err(ExtensionError::execution(
                            "barrier lock poisoned",
                        )));
                    };
                    entered = true;
                    guard.arrived = guard.arrived.saturating_add(1);
                    if guard.arrived >= parties {
                        guard.released = true;
                        for waker in guard.wakers.drain(..) {
                            waker.wake();
                        }
                        return Poll::Ready(Ok(guard.arrived));
                    }
                    guard.wakers.push(cx.waker().clone());
                }
                if cancel_fut.as_mut().poll(cx).is_ready() {
                    return Poll::Ready(Err(ExtensionError::execution("barrier cancelled")));
                }
                Poll::Pending
            })
            .await;

            in_flight.fetch_sub(1, Ordering::SeqCst);
            result
        })
    }
}

#[derive(Debug)]
pub struct ParallelBarrierExtension {
    barrier: AsyncBarrier,
}

impl ParallelBarrierExtension {
    #[must_use]
    pub fn new(parties: usize) -> Self {
        Self {
            barrier: AsyncBarrier::new(parties),
        }
    }

    #[must_use]
    pub fn peak_concurrent(&self) -> usize {
        self.barrier.peak_concurrent()
    }
}

struct ParallelBarrierTool {
    barrier: AsyncBarrier,
}

impl ToolHandler for ParallelBarrierTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "parallel_barrier".to_owned(),
            description: "Synchronizes concurrent parallel tool invocations on an async barrier"
                .to_owned(),
            parameters_schema: json!({
                "type": "object",
                "required": ["label"],
                "properties": { "label": { "type": "string" } }
            }),
            replay_policy: ReplayPolicy::Safe,
            execution_mode: Some(ToolExecutionMode::Parallel),
            ..ToolDescriptor::default()
        }
    }

    fn execute<'a>(
        &'a self,
        arguments: &'a JsonObject,
        ctx: &'a ToolExecutionContext<'a>,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        let label = arguments
            .get("label")
            .and_then(JsonValue::as_str)
            .unwrap_or("")
            .to_owned();
        let barrier = self.barrier.clone();
        Box::pin(async move {
            let arrived = barrier.wait(ctx.cancel_token()).await?;
            Ok(ToolExecutionOutput::Result {
                output: Some(vec![ToolResultContentBlock::text(format!(
                    "barrier-passed:{label}:parties={arrived}"
                ))]),
                structured_output: None,
                details: Some(json!({ "label": label, "parties": arrived })),
                diagnostics: Vec::new(),
                usage: None,
                is_error: false,
                control: ToolControl::default(),
            })
        })
    }
}

impl ExtensionBundle for ParallelBarrierExtension {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: "parallel-barrier".to_owned(),
            version: 1,
            mandatory: false,
        }
    }

    fn tools(&self) -> Vec<Arc<dyn ToolHandler>> {
        vec![Arc::new(ParallelBarrierTool {
            barrier: self.barrier.clone(),
        })]
    }
}

#[derive(Debug)]
pub struct AtomicDocExtension {
    phase_invocations: Arc<AtomicUsize>,
}

impl AtomicDocExtension {
    pub const TASK_KIND: &'static str = "ext.atomic_doc";
    pub const DOC_KIND: &'static str = "app.atomic_doc";
    pub const AUDIT_ENTRY_KIND: &'static str = "app.atomic-audit";
    pub const SIGNAL_FINALIZE: &'static str = "atomic_finalize";
    pub const SIGNAL_FINALIZE_KEY: &'static str = "go";

    #[must_use]
    pub fn new() -> Self {
        Self {
            phase_invocations: Arc::new(AtomicUsize::new(0)),
        }
    }

    #[must_use]
    pub fn phase_invocations(&self) -> usize {
        self.phase_invocations.load(Ordering::SeqCst)
    }
}

impl Default for AtomicDocExtension {
    fn default() -> Self {
        Self::new()
    }
}

struct AtomicDocTask {
    phase_invocations: Arc<AtomicUsize>,
}

impl ExtensionTaskHandler for AtomicDocTask {
    fn kind(&self) -> &'static str {
        AtomicDocExtension::TASK_KIND
    }

    fn version(&self) -> u32 {
        1
    }

    fn initial_checkpoint(&self, input: &JsonValue) -> Result<JsonValue, ExtensionError> {
        let has_key = input
            .get("docKey")
            .and_then(JsonValue::as_str)
            .is_some_and(|s| !s.is_empty());
        if !has_key {
            return Err(ExtensionError::invalid_input(
                "ext.atomic_doc requires non-empty `docKey`",
            ));
        }
        Ok(json!({ "stage": "prepare" }))
    }

    fn run_phase<'a>(
        &'a self,
        input: &'a JsonValue,
        checkpoint: &'a JsonValue,
        _wake: Option<&'a WakeReason>,
        runtime: &'a dyn ExtensionTaskRuntime,
    ) -> BoxFuture<'a, Result<ExtensionTaskStep, ExtensionError>> {
        let doc_key = input
            .get("docKey")
            .and_then(JsonValue::as_str)
            .unwrap_or("")
            .to_owned();
        let base_value = input
            .get("value")
            .and_then(JsonValue::as_str)
            .unwrap_or("")
            .to_owned();
        let stage = checkpoint
            .get("stage")
            .and_then(JsonValue::as_str)
            .unwrap_or("prepare")
            .to_owned();
        let counter = Arc::clone(&self.phase_invocations);

        Box::pin(async move {
            counter.fetch_add(1, Ordering::SeqCst);
            let cid = runtime.conversation_id();
            let addr = DocumentAddress::try_new(
                AtomicDocExtension::DOC_KIND,
                DocumentScopeKey::Conversation(cid),
                Some(CompactString::from(doc_key.as_str())),
            )
            .map_err(|err| ExtensionError::invalid_input(err.to_string()))?;

            if stage == "prepare" {
                let mut doc = JsonObject::new();
                doc.insert("stage".to_owned(), json!("prepared"));
                doc.insert("docKey".to_owned(), json!(doc_key));
                doc.insert("value".to_owned(), json!(base_value));
                let mut batch = ExtensionCommitBatch::new();
                let _ = batch.upsert_custom_doc(addr, doc);
                let finalize_key = SignalKey::new(
                    AtomicDocExtension::SIGNAL_FINALIZE,
                    AtomicDocExtension::SIGNAL_FINALIZE_KEY,
                )
                .map_err(|err| ExtensionError::invalid_input(err.to_string()))?;
                let next_step = ExtensionTaskStep::Sleeping {
                    checkpoint: json!({ "stage": "finalize" }),
                    until: None,
                    signals: vec![finalize_key],
                };
                let _receipt = runtime.commit(batch, Some(next_step.clone())).await?;
                return Ok(next_step);
            }

            let spec = SignalSpec::new(
                AtomicDocExtension::SIGNAL_FINALIZE,
                1,
                Arc::new(|_| true),
                None,
            )
            .map_err(|err| ExtensionError::invalid_input(err.to_string()))?;
            let suffix = match runtime
                .read_signal(&spec, AtomicDocExtension::SIGNAL_FINALIZE_KEY)
                .await?
            {
                Some(SignalState::Value { value }) => value
                    .get("suffix")
                    .and_then(JsonValue::as_str)
                    .unwrap_or("")
                    .to_owned(),
                Some(SignalState::Expired) | None => String::new(),
            };
            let final_value = format!("{base_value}{suffix}");

            let mut doc = JsonObject::new();
            doc.insert("stage".to_owned(), json!("finalized"));
            doc.insert("docKey".to_owned(), json!(doc_key));
            doc.insert("value".to_owned(), json!(final_value));

            let mut batch = ExtensionCommitBatch::new();
            let _ = batch.upsert_custom_doc(addr, doc);
            let _ = batch.append_custom_entry(
                cid,
                EntryDraft {
                    kind: AtomicDocExtension::AUDIT_ENTRY_KIND.to_owned(),
                    model: None,
                    data: Some(json!({
                        "docKey": doc_key,
                        "value": final_value,
                    })),
                    head: None,
                    edits: Vec::new(),
                    by_task_id: None,
                },
            );

            let outcome = TaskOutcome::Completed {
                result: json!({
                    "docKey": doc_key,
                    "value": final_value,
                    "stage": "finalized",
                }),
            };
            let next_step = ExtensionTaskStep::Terminal { outcome };
            let _receipt = runtime.commit(batch, Some(next_step.clone())).await?;
            Ok(next_step)
        })
    }
}

struct SpawnAtomicDocTool;

impl ToolHandler for SpawnAtomicDocTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "spawn_atomic_doc".to_owned(),
            description: "Spawns an AtomicDocTask via ExtensionCommitBatch".to_owned(),
            parameters_schema: json!({
                "type": "object",
                "required": ["docKey", "value"],
                "properties": {
                    "docKey": { "type": "string" },
                    "value": { "type": "string" }
                }
            }),
            replay_policy: ReplayPolicy::Safe,
            ..ToolDescriptor::default()
        }
    }

    fn execute<'a>(
        &'a self,
        arguments: &'a JsonObject,
        ctx: &'a ToolExecutionContext<'a>,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        let doc_key = arguments
            .get("docKey")
            .and_then(JsonValue::as_str)
            .unwrap_or("")
            .to_owned();
        let value = arguments
            .get("value")
            .and_then(JsonValue::as_str)
            .unwrap_or("")
            .to_owned();
        Box::pin(async move {
            if let Some(cp) = ctx.checkpoint()
                && let Some(raw_tid) = cp.get("taskId").and_then(JsonValue::as_u64)
            {
                let tid = TaskId::new(raw_tid)
                    .ok_or_else(|| ExtensionError::invalid_input("invalid atomic taskId"))?;
                let outcomes = ctx.task_outcomes(&[tid]).await?;
                let summary = match outcomes.first() {
                    Some(TaskOutcome::Completed { result }) => result.to_string(),
                    other => {
                        return Err(ExtensionError::execution(format!(
                            "atomic task did not complete: {other:?}"
                        )));
                    }
                };
                return Ok(ToolExecutionOutput::Result {
                    output: Some(vec![ToolResultContentBlock::text(summary)]),
                    structured_output: None,
                    details: Some(json!({
                        "taskId": tid.get(),
                        "docKey": doc_key,
                    })),
                    diagnostics: Vec::new(),
                    usage: None,
                    is_error: false,
                    control: ToolControl::default(),
                });
            }

            let mut batch = ExtensionCommitBatch::new();
            let _ = batch.push(ExtensionWriteOp::CreateTask {
                key: Some(doc_key.clone()),
                conversation: BatchConversationTarget::Existing(ctx.conversation_id()),
                kind: AtomicDocExtension::TASK_KIND.to_owned(),
                input: json!({
                    "docKey": doc_key,
                    "value": value,
                }),
                background: false,
                abandon_on_restart: false,
            });
            let receipt = ctx.commit_batch(batch).await?;
            let task_id = receipt
                .created_tasks
                .first()
                .copied()
                .ok_or_else(|| ExtensionError::execution("atomic doc task id missing"))?;
            Ok(ToolExecutionOutput::Park(ctx.park(ToolPark::Wait {
                checkpoint: json!({
                    "taskId": task_id.get(),
                    "docKey": doc_key,
                }),
                on: vec![task_id],
                policy: JoinPolicy::AllSettled,
            })))
        })
    }
}

impl ExtensionBundle for AtomicDocExtension {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: "atomic-doc".to_owned(),
            version: 1,
            mandatory: false,
        }
    }

    fn tools(&self) -> Vec<Arc<dyn ToolHandler>> {
        vec![Arc::new(SpawnAtomicDocTool)]
    }

    fn tasks(&self) -> Vec<Arc<dyn ExtensionTaskHandler>> {
        vec![Arc::new(AtomicDocTask {
            phase_invocations: Arc::clone(&self.phase_invocations),
        })]
    }
}
