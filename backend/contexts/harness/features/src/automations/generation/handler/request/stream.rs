use pcode_contracts_core::{
    BoxFuture, ConversationId, DocumentAddress, EntryId, EntryPageQuery, EntryRecord, Page,
    SignalSpec, SignalState, TaskId,
};
use pcode_delta::{JsonObject, JsonValue, Op, apply};
use pcode_durable_engine::{
    CommitOptions, DocChange, Persistence, Session, SessionError, SignalMemoEntry, TaskStatus,
};
use pcode_extension::{AgentSnapshot, ExtensionError, HookContext};
use pcode_harness_domain::{
    DOC_AGENT, LiveGenerationMessage, LiveState, ModelMessage, apply_stream_event_with_ops,
    live_doc_spec, set_generation_message_with_ops,
};
use pcode_harness_public::AgentState;
use pcode_model::ModelRouter;
use std::sync::{Arc, Mutex};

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
            let resolved = self.extensions.resolve_agent(&agent);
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
    let next_val = apply(Some(change.state().clone()), ops)?;
    *change.state_mut() = next_val;
    Ok(())
}

fn apply_stream_event_to_change(
    change: &mut DocChange<'_>,
    local_live: &Mutex<Option<LiveState>>,
    event: &ModelStreamEvent,
    model: &ModelRef,
    thinking_level: Option<&str>,
) -> Result<(), SessionError> {
    let has_live_msg = change
        .state()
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
        *guard = Some(live);
        return Ok(());
    }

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
    Ok(())
}

pub(super) fn build_stream_sink(
    session: Session,
    live_addr: DocumentAddress,
    model: ModelRef,
    thinking_level: Option<String>,
    within_ms: u64,
) -> ModelStreamSink {
    let spec = live_doc_spec();
    let local_live: Arc<Mutex<Option<LiveState>>> = Arc::new(Mutex::new(None));
    Arc::new(move |event: ModelStreamEvent| {
        let session = session.clone();
        let model = model.clone();
        let thinking = thinking_level.clone();
        let addr = live_addr.clone();
        let spec = spec.clone();
        let local_live = Arc::clone(&local_live);
        Box::pin(async move {
            let _ignored = session
                .commit(
                    CommitOptions {
                        persistence: Persistence::Deferred { within_ms },
                    },
                    move |tx| {
                        let Some(doc_id) = tx.find_doc(&addr)?.map(|d| d.record.id) else {
                            return Ok(tx.read_only(()));
                        };
                        tx.write(move |w| {
                            w.change_doc(doc_id, &spec, move |change| {
                                apply_stream_event_to_change(
                                    change,
                                    &local_live,
                                    &event,
                                    &model,
                                    thinking.as_deref(),
                                )
                            })
                        })
                    },
                )
                .await;
        })
    })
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
