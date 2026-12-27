use pcode_delta::JsonValue;
use pcode_durable_core::BoxFuture;
use pcode_model::{
    AssistantContentBlock, AssistantMessage, AssistantStopReason, DeferredHandle,
    DeferredPollOutcome, ModelCallOptions, ModelInfo, ModelInputModality, ModelProvider,
    ModelProviderError, ModelRequest, ModelResponse, ModelStreamEvent, ModelStreamSink, ModelUsage,
};
use serde_json::json;
use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};

pub type MidRequestHook = Arc<dyn Fn() -> BoxFuture<'static, ()> + Send + Sync>;

struct ScriptedTurn {
    outcome: Result<ModelResponse, ModelProviderError>,
    events: Vec<ModelStreamEvent>,
    on_start: Option<MidRequestHook>,
    on_after_events: Option<MidRequestHook>,
}

#[derive(Clone)]
pub struct FakeModelProvider {
    queue: Arc<Mutex<VecDeque<ScriptedTurn>>>,
    requests: Arc<Mutex<Vec<ModelRequest>>>,
    payloads: Arc<Mutex<Vec<JsonValue>>>,
    model_infos: Arc<Mutex<BTreeMap<String, ModelInfo>>>,
    default_context_window: Arc<Mutex<usize>>,
    deferred_polls: Arc<Mutex<VecDeque<Result<DeferredPollOutcome, ModelProviderError>>>>,
    cancelled_handles: Arc<Mutex<Vec<DeferredHandle>>>,
}

impl Default for FakeModelProvider {
    fn default() -> Self {
        Self {
            queue: Arc::new(Mutex::new(VecDeque::new())),
            requests: Arc::new(Mutex::new(Vec::new())),
            payloads: Arc::new(Mutex::new(Vec::new())),
            model_infos: Arc::new(Mutex::new(BTreeMap::new())),
            default_context_window: Arc::new(Mutex::new(128_000)),
            deferred_polls: Arc::new(Mutex::new(VecDeque::new())),
            cancelled_handles: Arc::new(Mutex::new(Vec::new())),
        }
    }
}

impl std::fmt::Debug for FakeModelProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let pending = self.queue.lock().map_or(0, |q| q.len());
        f.debug_struct("FakeModelProvider")
            .field("pending_responses", &pending)
            .finish_non_exhaustive()
    }
}

impl FakeModelProvider {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    pub fn set_model_info(&self, info: ModelInfo) {
        if let Ok(mut map) = self.model_infos.lock() {
            map.insert(info.model_id.clone(), info);
        }
    }

    pub fn set_default_context_window(&self, context_window: usize) {
        if let Ok(mut window) = self.default_context_window.lock() {
            *window = context_window;
        }
    }

    pub fn push_response(&self, response: Result<ModelResponse, ModelProviderError>) {
        if let Ok(mut q) = self.queue.lock() {
            q.push_back(ScriptedTurn {
                outcome: response,
                events: Vec::new(),
                on_start: None,
                on_after_events: None,
            });
        }
    }

    pub fn push_streaming_events(&self, events: Vec<ModelStreamEvent>, response: ModelResponse) {
        if let Ok(mut q) = self.queue.lock() {
            q.push_back(ScriptedTurn {
                outcome: Ok(response),
                events,
                on_start: None,
                on_after_events: None,
            });
        }
    }

    pub fn push_streaming_response(&self, chunks: Vec<String>, response: ModelResponse) {
        let mut events: Vec<ModelStreamEvent> = chunks
            .into_iter()
            .map(|delta| ModelStreamEvent::TextDelta {
                content_index: 0,
                delta,
            })
            .collect();
        if !events.is_empty() {
            events.push(ModelStreamEvent::TextEnd { content_index: 0 });
        }
        self.push_streaming_events(events, response);
    }

    pub fn push_response_with_hook(
        &self,
        response: Result<ModelResponse, ModelProviderError>,
        hook: MidRequestHook,
    ) {
        if let Ok(mut q) = self.queue.lock() {
            q.push_back(ScriptedTurn {
                outcome: response,
                events: Vec::new(),
                on_start: Some(hook),
                on_after_events: None,
            });
        }
    }

    pub fn push_streaming_events_with_hook(
        &self,
        events: Vec<ModelStreamEvent>,
        response: Result<ModelResponse, ModelProviderError>,
        hook: MidRequestHook,
    ) {
        if let Ok(mut q) = self.queue.lock() {
            q.push_back(ScriptedTurn {
                outcome: response,
                events,
                on_start: Some(hook),
                on_after_events: None,
            });
        }
    }

    pub fn push_streaming_events_with_after_hook(
        &self,
        events: Vec<ModelStreamEvent>,
        response: Result<ModelResponse, ModelProviderError>,
        after_events: MidRequestHook,
    ) {
        if let Ok(mut q) = self.queue.lock() {
            q.push_back(ScriptedTurn {
                outcome: response,
                events,
                on_start: None,
                on_after_events: Some(after_events),
            });
        }
    }

    pub fn push_deferred_poll(&self, outcome: Result<DeferredPollOutcome, ModelProviderError>) {
        if let Ok(mut q) = self.deferred_polls.lock() {
            q.push_back(outcome);
        }
    }

    #[must_use]
    pub fn cancelled_deferred_handles(&self) -> Vec<String> {
        self.cancelled_handles
            .lock()
            .map_or_else(|_| Vec::new(), |c| c.iter().map(|h| h.id.clone()).collect())
    }

    #[must_use]
    pub fn cancelled_deferred_records(&self) -> Vec<DeferredHandle> {
        self.cancelled_handles
            .lock()
            .map_or_else(|_| Vec::new(), |c| c.clone())
    }

    #[must_use]
    pub fn recorded_requests(&self) -> Vec<ModelRequest> {
        self.requests
            .lock()
            .map_or_else(|_| Vec::new(), |r| r.clone())
    }

    #[must_use]
    pub fn recorded_payloads(&self) -> Vec<JsonValue> {
        self.payloads
            .lock()
            .map_or_else(|_| Vec::new(), |p| p.clone())
    }

    fn resolve_info(&self, provider: &str, model_id: &str) -> ModelInfo {
        if let Ok(map) = self.model_infos.lock()
            && let Some(found) = map.get(model_id)
        {
            return found.clone();
        }
        let context_window = self.default_context_window.lock().map_or(128_000, |w| *w);
        ModelInfo {
            api: "fake-api".to_owned(),
            provider: provider.to_owned(),
            model_id: model_id.to_owned(),
            context_window,
            max_output_tokens: 4_096,
            supports_reasoning: true,
            input_modalities: vec![ModelInputModality::Text, ModelInputModality::Image],
        }
    }

    async fn prepare_wire_payload(
        &self,
        request: &ModelRequest,
        options: &ModelCallOptions,
    ) -> Result<(), ModelProviderError> {
        if options.cancel.is_cancelled() {
            return Err(ModelProviderError::Cancelled);
        }
        let synthetic_payload = json!({
            "provider": request.model.provider(),
            "model": request.model.model_id(),
            "messages": request.messages,
            "tools": request.tools,
            "maxTokens": request.max_tokens,
            "temperature": request.temperature,
            "thinkingLevel": request.thinking_level,
            "sessionId": request.session_id,
            "headers": request.headers,
            "samplingParams": request.sampling_params,
        });
        let info = self.resolve_info(request.model.provider(), request.model.model_id());
        let final_payload = match options.on_payload {
            Some(ref transform) => {
                let fut = transform(&info, synthetic_payload);
                tokio::select! {
                    biased;
                    () = options.cancel.cancelled() => return Err(ModelProviderError::Cancelled),
                    res = fut => res?,
                }
            }
            None => synthetic_payload,
        };
        if let Ok(mut reqs) = self.requests.lock() {
            reqs.push(request.clone());
        }
        if let Ok(mut payloads) = self.payloads.lock() {
            payloads.push(final_payload);
        }
        Ok(())
    }
}

async fn yield_once() {
    let mut yielded = false;
    std::future::poll_fn(|cx| {
        if yielded {
            std::task::Poll::Ready(())
        } else {
            yielded = true;
            cx.waker().wake_by_ref();
            std::task::Poll::Pending
        }
    })
    .await;
}

fn default_ok_response(provider: &str, model_id: &str) -> ModelResponse {
    ModelResponse {
        message: AssistantMessage {
            api: "fake-api".to_owned(),
            provider: provider.to_owned(),
            model: model_id.to_owned(),
            content: vec![AssistantContentBlock::text("ok")],
            usage: ModelUsage {
                input_tokens: 10,
                output_tokens: 5,
                total_tokens: 15,
                ..ModelUsage::default()
            },
            stop_reason: AssistantStopReason::Stop,
            thinking_level: None,
            deferred: None,
            error_message: None,
            duration_ms: None,
        },
    }
}

fn normalize_response_identity(
    mut response: ModelResponse,
    request: &ModelRequest,
) -> ModelResponse {
    if response.message.api.is_empty() {
        "fake-api".clone_into(&mut response.message.api);
    }
    if response.message.provider.is_empty() {
        request
            .model
            .provider()
            .clone_into(&mut response.message.provider);
    }
    if response.message.model.is_empty() {
        request
            .model
            .model_id()
            .clone_into(&mut response.message.model);
    }
    response
}

async fn run_hook_cancellable(
    hook: MidRequestHook,
    options: &ModelCallOptions,
) -> Result<(), ModelProviderError> {
    tokio::select! {
        biased;
        () = options.cancel.cancelled() => Err(ModelProviderError::Cancelled),
        () = hook() => Ok(()),
    }
}

impl ModelProvider for FakeModelProvider {
    fn model_info(&self, model_id: &str) -> Option<ModelInfo> {
        Some(self.resolve_info("default", model_id))
    }

    fn complete<'a>(
        &'a self,
        request: &'a ModelRequest,
        options: &'a ModelCallOptions,
    ) -> BoxFuture<'a, Result<ModelResponse, ModelProviderError>> {
        Box::pin(async move {
            self.prepare_wire_payload(request, options).await?;
            let turn = self.queue.lock().ok().and_then(|mut q| q.pop_front());
            match turn {
                Some(t) => {
                    if let Some(hook) = t.on_start {
                        run_hook_cancellable(hook, options).await?;
                    }
                    if options.cancel.is_cancelled() {
                        return Err(ModelProviderError::Cancelled);
                    }
                    t.outcome
                        .map(|resp| normalize_response_identity(resp, request))
                }
                None => Ok(default_ok_response(
                    request.model.provider(),
                    request.model.model_id(),
                )),
            }
        })
    }

    fn complete_streaming<'a>(
        &'a self,
        request: &'a ModelRequest,
        options: &'a ModelCallOptions,
        sink: ModelStreamSink,
    ) -> BoxFuture<'a, Result<ModelResponse, ModelProviderError>> {
        Box::pin(async move {
            self.prepare_wire_payload(request, options).await?;
            let turn = self.queue.lock().ok().and_then(|mut q| q.pop_front());
            if let Some(t) = turn {
                if let Some(hook) = t.on_start {
                    run_hook_cancellable(hook, options).await?;
                }
                for event in t.events {
                    if options.cancel.is_cancelled() {
                        return Err(ModelProviderError::Cancelled);
                    }
                    tokio::select! {
                        biased;
                        () = options.cancel.cancelled() => return Err(ModelProviderError::Cancelled),
                        () = sink(event) => {}
                    }
                    yield_once().await;
                }
                if let Some(after_hook) = t.on_after_events {
                    run_hook_cancellable(after_hook, options).await?;
                }
                if options.cancel.is_cancelled() {
                    return Err(ModelProviderError::Cancelled);
                }
                t.outcome
                    .map(|resp| normalize_response_identity(resp, request))
            } else {
                let resp = default_ok_response(request.model.provider(), request.model.model_id());
                let text = resp.message.text_content();
                if !text.is_empty() {
                    sink(ModelStreamEvent::TextDelta {
                        content_index: 0,
                        delta: text,
                    })
                    .await;
                    sink(ModelStreamEvent::TextEnd { content_index: 0 }).await;
                }
                Ok(resp)
            }
        })
    }

    fn fetch_deferred<'a>(
        &'a self,
        handle: &'a DeferredHandle,
        options: &'a ModelCallOptions,
    ) -> BoxFuture<'a, Result<DeferredPollOutcome, ModelProviderError>> {
        Box::pin(async move {
            if options.cancel.is_cancelled() {
                return Err(ModelProviderError::Cancelled);
            }
            let next = self
                .deferred_polls
                .lock()
                .ok()
                .and_then(|mut q| q.pop_front());
            next.unwrap_or_else(|| {
                Ok(DeferredPollOutcome::Ready(Box::new(default_ok_response(
                    &handle.provider,
                    &handle.model_id,
                ))))
            })
        })
    }

    fn cancel_deferred<'a>(
        &'a self,
        handle: &'a DeferredHandle,
        _options: &'a ModelCallOptions,
    ) -> BoxFuture<'a, Result<(), ModelProviderError>> {
        if let Ok(mut cancelled) = self.cancelled_handles.lock() {
            cancelled.push(handle.clone());
        }
        Box::pin(async { Ok(()) })
    }
}
