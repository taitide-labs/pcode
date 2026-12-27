use pcode_contracts_core::{
    BoxFuture, CancelToken, ConversationId, DocumentAddress, EntryId, EntryPageQuery, EntryRecord,
    Page, SignalSpec, SignalState, TaskId,
};
use pcode_delta::{JsonObject, JsonValue, Op};
use pcode_durable_engine::{
    CommitOptions, DocChange, DocumentId, Persistence, Session, SessionError, SignalMemoEntry,
    TaskStatus,
};
use pcode_extension::{AgentSnapshot, ExtensionError, HookContext};
use pcode_harness_domain::{
    DOC_AGENT, LiveGenerationMessage, LiveState, ModelMessage, apply_stream_event_with_ops,
    live_doc_spec, set_generation_message_with_ops,
};
use pcode_harness_public::AgentState;
use pcode_model::ModelRouter;
use std::sync::{Arc, Mutex};

const STREAM_FLUSH_INTERVAL_MS: u64 = 32;
const STREAM_FLUSH_MAX_BYTES: usize = 4_096;
const STREAM_FLUSH_MAX_EVENTS: usize = 32;

use crate::shared::doc_ops::{read_doc_typed, scan_visible_entries_page};
use crate::shared::model_types::{
    ModelInfo, ModelRef, ModelStreamEvent, ModelStreamSink, PayloadTransformFn, Reporter,
    ResolvedAgent,
};

use super::super::super::types::GenerationExtensionPort;

pub(super) struct OwnedGenerationHookContext {
    pub(super) session: Session,
    pub(super) extensions: Arc<dyn GenerationExtensionPort>,
    pub(super) conversation_id: ConversationId,
    pub(super) task_id: TaskId,
    pub(super) default_model: ModelRef,
    pub(super) cancel_token: CancelToken,
    pub(super) is_root_conversation: bool,
}

impl HookContext for OwnedGenerationHookContext {
    fn conversation_id(&self) -> ConversationId {
        self.conversation_id
    }

    fn task_id(&self) -> TaskId {
        self.task_id
    }

    fn now_ms(&self) -> u64 {
        self.session.clock().now_ms()
    }

    fn cancel_token(&self) -> CancelToken {
        self.cancel_token.clone()
    }

    fn is_root_conversation(&self) -> bool {
        self.is_root_conversation
    }

    fn read_signal<'a>(
        &'a self,
        spec: &'a SignalSpec,
        key: &'a str,
    ) -> BoxFuture<'a, Result<Option<SignalState>, ExtensionError>> {
        Box::pin(async move {
            let Some(record) = self
                .session
                .get_task_published(self.task_id)
                .await
                .map_err(|err| ExtensionError::unavailable(err.to_string()))?
            else {
                return Ok(None);
            };
            match record
                .get_signal_memo(spec.name(), key)
                .map_err(|err| ExtensionError::execution(err.to_string()))?
            {
                None => Ok(None),
                Some(SignalMemoEntry::Expired) => Ok(Some(SignalState::Expired)),
                Some(SignalMemoEntry::Value { version, value, .. }) => {
                    let migrated = spec
                        .migrate_value(value, version)
                        .map_err(|err| ExtensionError::execution(err.to_string()))?;
                    Ok(Some(SignalState::Value { value: migrated }))
                }
            }
        })
    }

    fn memo_put<'a>(
        &'a self,
        name: &'a str,
        candidate: JsonValue,
    ) -> BoxFuture<'a, Result<JsonValue, ExtensionError>> {
        let key = name.to_owned();
        let tid = self.task_id;
        Box::pin(async move {
            self.session
                .commit(CommitOptions::default(), move |tx| {
                    let Some(mut record) = tx.task(tid)? else {
                        return Err(SessionError::TaskNotFound { id: tid });
                    };
                    if matches!(
                        record.status(),
                        TaskStatus::Completing | TaskStatus::Terminal
                    ) || record.abort_requested
                    {
                        return Err(SessionError::InvocationEnded);
                    }
                    if let Some(existing) = record.memos.get(&key) {
                        return Ok(tx.read_only(existing.clone()));
                    }
                    Arc::make_mut(&mut record.memos).insert(key, candidate.clone());
                    tx.write(move |w| {
                        w.upsert_task(record)?;
                        Ok(candidate)
                    })
                })
                .await
                .map_err(|err| ExtensionError::execution(err.to_string()))
        })
    }

    fn snapshot_doc<'a>(
        &'a self,
        address: &'a DocumentAddress,
    ) -> BoxFuture<'a, Result<Option<Arc<JsonObject>>, ExtensionError>> {
        Box::pin(async move {
            self.session
                .snapshot_doc(address)
                .await
                .map_err(|err| ExtensionError::unavailable(err.to_string()))
        })
    }

    fn get_entry(
        &self,
        entry_id: EntryId,
    ) -> BoxFuture<'_, Result<Option<EntryRecord>, ExtensionError>> {
        Box::pin(async move {
            self.session
                .get_entry(entry_id)
                .await
                .map_err(|err| ExtensionError::unavailable(err.to_string()))
        })
    }

    fn list_entries<'a>(
        &'a self,
        query: &'a EntryPageQuery,
    ) -> BoxFuture<'a, Result<Page<EntryRecord>, ExtensionError>> {
        Box::pin(async move {
            scan_visible_entries_page(&self.session, self.conversation_id, query)
                .await
                .map_err(|err| ExtensionError::unavailable(err.to_string()))
        })
    }

    fn agent_snapshot(&self) -> BoxFuture<'_, Result<AgentSnapshot, ExtensionError>> {
        Box::pin(async move {
            let agent: AgentState = read_doc_typed(&self.session, self.conversation_id, DOC_AGENT)
                .await
                .map_err(|err| ExtensionError::unavailable(err.to_string()))?;
            let ceiling = crate::shared::doc_ops::resolve_agent_ceiling_session(
                &self.session,
                self.conversation_id,
            )
            .await
            .map_err(|err| ExtensionError::unavailable(err.to_string()))?;
            let resolved = self
                .extensions
                .resolve_agent_with_ceiling(&agent, ceiling.as_ref());
            let effective_model = agent
                .model
                .clone()
                .or_else(|| Some(self.default_model.clone()));
            Ok(resolved.to_agent_snapshot(&agent, effective_model))
        })
    }

    fn models(&self) -> Option<ModelRouter> {
        self.extensions.models()
    }
}

fn new_live_generation_message(
    model: &ModelRef,
    thinking_level: Option<&str>,
) -> LiveGenerationMessage {
    LiveGenerationMessage::new(
        "",
        model.provider(),
        model.model_id(),
        thinking_level.map(str::to_owned),
    )
}

fn apply_ops_to_change(change: &mut DocChange<'_>, ops: &[Op]) -> Result<(), SessionError> {
    if ops.is_empty() {
        return Ok(());
    }
    let all_appends = ops.iter().all(|op| matches!(op, Op::AppendString { .. }));
    if all_appends {
        for op in ops {
            if let Op::AppendString { path, text } = op {
                change.append_text(path, text)?;
            }
        }
        return Ok(());
    }
    change.apply_ops(ops)?;
    Ok(())
}

fn rebuild_live_state(
    change: &mut DocChange<'_>,
    has_live_msg: bool,
    event: &ModelStreamEvent,
    model: &ModelRef,
    thinking_level: Option<&str>,
) -> Result<LiveState, SessionError> {
    let mut live = LiveState::default();
    let mut msg = if has_live_msg {
        change
            .state()
            .get("generationMessage")
            .and_then(|val| serde_json::from_value::<LiveGenerationMessage>(val.clone()).ok())
            .unwrap_or_else(|| new_live_generation_message(model, thinking_level))
    } else {
        new_live_generation_message(model, thinking_level)
    };
    msg.apply_stream_event(event);
    if let Some(ops) = set_generation_message_with_ops(&mut live, Some(msg)) {
        apply_ops_to_change(change, &ops)?;
    }
    Ok(live)
}

fn apply_stream_event_to_change(
    change: &mut DocChange<'_>,
    local_live: &Mutex<Option<LiveState>>,
    event: &ModelStreamEvent,
    model: &ModelRef,
    thinking_level: Option<&str>,
) -> Result<(), SessionError> {
    let has_live_msg = change
        .get("generationMessage")
        .is_some_and(JsonValue::is_object);

    if let Ok(mut guard) = local_live.lock() {
        if has_live_msg
            && let Some(ref mut cached_live) = *guard
            && let Some(ops) = apply_stream_event_with_ops(cached_live, event)
            && apply_ops_to_change(change, &ops).is_ok()
        {
            return Ok(());
        }
        let live = rebuild_live_state(change, has_live_msg, event, model, thinking_level)?;
        *guard = Some(live);
        return Ok(());
    }

    let _live = rebuild_live_state(change, has_live_msg, event, model, thinking_level)?;
    Ok(())
}

#[derive(Default)]
struct StreamCoalescer {
    pending: Vec<ModelStreamEvent>,
    payload_bytes: usize,
    raw_events: usize,
    last_flush_ms: Option<u64>,
}

impl StreamCoalescer {
    fn push(&mut self, event: ModelStreamEvent, now_ms: u64, within_ms: u64) -> bool {
        let mut is_boundary = false;
        let mut added_bytes = 0usize;
        match (self.pending.last_mut(), event) {
            (
                Some(ModelStreamEvent::TextDelta {
                    content_index: pi,
                    delta: pd,
                }),
                ModelStreamEvent::TextDelta {
                    content_index,
                    delta,
                },
            ) if *pi == content_index => {
                added_bytes = delta.len();
                pd.push_str(&delta);
            }
            (
                Some(ModelStreamEvent::ThinkingDelta {
                    content_index: pi,
                    delta: pd,
                }),
                ModelStreamEvent::ThinkingDelta {
                    content_index,
                    delta,
                },
            ) if *pi == content_index => {
                added_bytes = delta.len();
                pd.push_str(&delta);
            }
            (
                Some(ModelStreamEvent::ToolCallDelta {
                    content_index: pi,
                    id: pid,
                    arguments_delta: pd,
                }),
                ModelStreamEvent::ToolCallDelta {
                    content_index,
                    id,
                    arguments_delta,
                },
            ) if *pi == content_index && *pid == id => {
                added_bytes = arguments_delta.len();
                pd.push_str(&arguments_delta);
            }
            (_, evt) => {
                match &evt {
                    ModelStreamEvent::TextDelta { delta, .. }
                    | ModelStreamEvent::ThinkingDelta { delta, .. } => added_bytes = delta.len(),
                    ModelStreamEvent::ToolCallDelta {
                        arguments_delta, ..
                    } => added_bytes = arguments_delta.len(),
                    ModelStreamEvent::TextEnd { .. }
                    | ModelStreamEvent::ThinkingSignature { .. }
                    | ModelStreamEvent::ThinkingEnd { .. }
                    | ModelStreamEvent::ToolCallStart { .. }
                    | ModelStreamEvent::ToolCallEnd { .. }
                    | _ => is_boundary = true,
                }
                self.pending.push(evt);
            }
        }
        self.raw_events = self.raw_events.saturating_add(1);
        self.payload_bytes = self.payload_bytes.saturating_add(added_bytes);
        let flush_interval_ms = within_ms.min(STREAM_FLUSH_INTERVAL_MS);
        // INVARIANT: First delta flushes immediately when last_flush_ms is None for 0ms added TTFT; subsequent deltas coalesce until interval, byte, event, or boundary thresholds trip.
        let interval_elapsed = self
            .last_flush_ms
            .is_none_or(|prev| now_ms.saturating_sub(prev) >= flush_interval_ms);
        is_boundary
            || within_ms == 0
            || self.raw_events >= STREAM_FLUSH_MAX_EVENTS
            || self.payload_bytes >= STREAM_FLUSH_MAX_BYTES
            || interval_elapsed
    }

    fn drain(&mut self, now_ms: u64) -> Vec<ModelStreamEvent> {
        if self.pending.is_empty() {
            return Vec::new();
        }
        self.payload_bytes = 0;
        self.raw_events = 0;
        self.last_flush_ms = Some(now_ms);
        std::mem::take(&mut self.pending)
    }
}

struct StreamSinkState {
    session: Session,
    live_addr: DocumentAddress,
    live_doc_id: Mutex<Option<DocumentId>>,
    model: ModelRef,
    thinking_level: Option<String>,
    within_ms: u64,
    spec: pcode_durable_engine::DocumentSpec,
    local_live: Arc<Mutex<Option<LiveState>>>,
    buffer: Mutex<StreamCoalescer>,
}

impl StreamSinkState {
    async fn flush(&self) {
        let events = {
            let now_ms = self.session.clock().now_ms();
            let Ok(mut buf) = self.buffer.lock() else {
                return;
            };
            buf.drain(now_ms)
        };
        if events.is_empty() {
            return;
        }
        let cached_doc_id = self.live_doc_id.lock().ok().and_then(|g| *g);
        let addr = cached_doc_id.is_none().then(|| self.live_addr.clone());
        let spec = self.spec.clone();
        let model = self.model.clone();
        let thinking = self.thinking_level.clone();
        let local_live = Arc::clone(&self.local_live);
        let result = self
            .session
            .commit(
                CommitOptions {
                    persistence: Persistence::Deferred {
                        within_ms: self.within_ms,
                    },
                },
                move |tx| {
                    let doc_id = if let Some(id) = cached_doc_id {
                        id
                    } else if let Some(ref lookup_addr) = addr
                        && let Some(found) = tx.find_doc_id(lookup_addr)?
                    {
                        found
                    } else {
                        return Ok(tx.read_only(None));
                    };
                    tx.write(move |w| {
                        w.change_doc(doc_id, &spec, move |change| {
                            for event in &events {
                                apply_stream_event_to_change(
                                    change,
                                    &local_live,
                                    event,
                                    &model,
                                    thinking.as_deref(),
                                )?;
                            }
                            Ok(())
                        })?;
                        Ok(Some(doc_id))
                    })
                },
            )
            .await;
        match result {
            Ok(Some(resolved_id)) => {
                if cached_doc_id.is_none()
                    && let Ok(mut guard) = self.live_doc_id.lock()
                {
                    *guard = Some(resolved_id);
                }
            }
            Err(_) => {
                if let Ok(mut guard) = self.live_doc_id.lock() {
                    *guard = None;
                }
            }
            Ok(None) => {}
        }
    }
}

pub(super) struct StreamSinkHandle {
    state: Arc<StreamSinkState>,
}

impl StreamSinkHandle {
    pub(super) async fn flush(&self) {
        self.state.flush().await;
    }
}

pub(super) fn build_stream_sink(
    session: Session,
    live_addr: DocumentAddress,
    model: ModelRef,
    thinking_level: Option<String>,
    within_ms: u64,
) -> (ModelStreamSink, StreamSinkHandle) {
    let state = Arc::new(StreamSinkState {
        session,
        live_addr,
        live_doc_id: Mutex::new(None),
        model,
        thinking_level,
        within_ms,
        spec: live_doc_spec(),
        local_live: Arc::new(Mutex::new(None)),
        buffer: Mutex::new(StreamCoalescer::default()),
    });
    let sink_state = Arc::clone(&state);
    let sink: ModelStreamSink = Arc::new(move |event: ModelStreamEvent| {
        let state = Arc::clone(&sink_state);
        Box::pin(async move {
            let now_ms = state.session.clock().now_ms();
            let should_flush = state
                .buffer
                .lock()
                .is_ok_and(|mut buf| buf.push(event, now_ms, state.within_ms));
            if should_flush {
                state.flush().await;
            }
        })
    });
    (sink, StreamSinkHandle { state })
}

pub(super) fn build_on_payload_transform(
    resolved: &ResolvedAgent,
    ctx: Arc<OwnedGenerationHookContext>,
    reporter: Reporter,
) -> Option<PayloadTransformFn> {
    if resolved.hooks.is_empty() {
        return None;
    }
    let hooks = resolved.hooks.clone();
    Some(Arc::new(move |info: &ModelInfo, mut payload: JsonValue| {
        let info_owned = info.clone();
        let hooks = hooks.clone();
        let ctx = Arc::clone(&ctx);
        let reporter = reporter.clone();
        Box::pin(async move {
            for hook in &hooks {
                match hook
                    .before_provider_request(&info_owned, payload.clone(), ctx.as_ref())
                    .await
                {
                    Ok(next) => payload = next,
                    Err(err) => reporter.emit_extension_error(
                        Some(ctx.conversation_id()),
                        Some(ctx.task_id()),
                        None,
                        format!("before_provider_request hook failed: {err}"),
                    ),
                }
            }
            Ok(payload)
        })
    }))
}

pub(super) async fn run_before_request_hooks(
    resolved: &ResolvedAgent,
    mut messages: Vec<ModelMessage>,
    hook_ctx: &dyn HookContext,
    reporter: &Reporter,
) -> Vec<ModelMessage> {
    if resolved.hooks.is_empty() {
        return messages;
    }
    for hook in &resolved.hooks {
        match hook.before_request(messages.clone(), hook_ctx).await {
            Ok(rewritten) => messages = rewritten,
            Err(err) => reporter.emit_extension_error(
                Some(hook_ctx.conversation_id()),
                Some(hook_ctx.task_id()),
                None,
                format!("before_request hook failed: {err}"),
            ),
        }
    }
    messages
}
