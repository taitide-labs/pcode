//! Deterministic scripted [`ModelProvider`] fake supporting streaming chunks, typed error
//! injection, and mid-request async hooks for concurrency testing.

use pcode_harness_domain::AssistantStopReason;
use pcode_harness_features::{
    ModelProvider, ModelProviderError, ModelRequest, ModelResponse, ModelStreamSink, ModelUsage,
};
use pcode_session::BoxFuture;
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

/// Optional async hook executed during a scripted model call (e.g., to inject concurrent submissions).
pub type MidRequestHook = Arc<dyn Fn() -> BoxFuture<'static, ()> + Send + Sync>;

struct ScriptedTurn {
    outcome: Result<ModelResponse, ModelProviderError>,
    chunks: Vec<String>,
    on_start: Option<MidRequestHook>,
}

/// Deterministic scripted [`ModelProvider`] fake for unit, integration, and concurrency DST tests.
#[derive(Clone, Default)]
pub struct FakeModelProvider {
    queue: Arc<Mutex<VecDeque<ScriptedTurn>>>,
    requests: Arc<Mutex<Vec<ModelRequest>>>,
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
    /// Creates an empty scripted fake provider.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Enqueues one scripted response or typed [`ModelProviderError`].
    pub fn push_response(&self, response: Result<ModelResponse, ModelProviderError>) {
        if let Ok(mut q) = self.queue.lock() {
            q.push_back(ScriptedTurn {
                outcome: response,
                chunks: Vec::new(),
                on_start: None,
            });
        }
    }

    /// Enqueues a streaming response emitting `chunks` in order before completing with `response`.
    pub fn push_streaming_response(&self, chunks: Vec<String>, response: ModelResponse) {
        if let Ok(mut q) = self.queue.lock() {
            q.push_back(ScriptedTurn {
                outcome: Ok(response),
                chunks,
                on_start: None,
            });
        }
    }

    /// Enqueues a response that runs `hook` mid-flight before returning `response`.
    pub fn push_response_with_hook(
        &self,
        response: Result<ModelResponse, ModelProviderError>,
        hook: MidRequestHook,
    ) {
        if let Ok(mut q) = self.queue.lock() {
            q.push_back(ScriptedTurn {
                outcome: response,
                chunks: Vec::new(),
                on_start: Some(hook),
            });
        }
    }

    /// Returns all recorded [`ModelRequest`]s in call order.
    #[must_use]
    pub fn recorded_requests(&self) -> Vec<ModelRequest> {
        self.requests
            .lock()
            .map_or_else(|_| Vec::new(), |r| r.clone())
    }
}

fn default_ok_response() -> ModelResponse {
    ModelResponse {
        content: "ok".to_owned(),
        tool_calls: Vec::new(),
        stop_reason: AssistantStopReason::Stop,
        usage: ModelUsage {
            input_tokens: 10,
            output_tokens: 5,
        },
    }
}

impl ModelProvider for FakeModelProvider {
    fn complete<'a>(
        &'a self,
        request: &'a ModelRequest,
    ) -> BoxFuture<'a, Result<ModelResponse, ModelProviderError>> {
        let req_clone = request.clone();
        Box::pin(async move {
            if let Ok(mut reqs) = self.requests.lock() {
                reqs.push(req_clone);
            }
            let turn = self.queue.lock().ok().and_then(|mut q| q.pop_front());
            match turn {
                Some(t) => {
                    if let Some(hook) = t.on_start {
                        hook().await;
                    }
                    t.outcome
                }
                None => Ok(default_ok_response()),
            }
        })
    }

    fn complete_streaming<'a>(
        &'a self,
        request: &'a ModelRequest,
        on_chunk: ModelStreamSink,
    ) -> BoxFuture<'a, Result<ModelResponse, ModelProviderError>> {
        let req_clone = request.clone();
        Box::pin(async move {
            if let Ok(mut reqs) = self.requests.lock() {
                reqs.push(req_clone);
            }
            let turn = self.queue.lock().ok().and_then(|mut q| q.pop_front());
            match turn {
                Some(t) => {
                    if let Some(hook) = t.on_start {
                        hook().await;
                    }
                    for chunk in t.chunks {
                        on_chunk(chunk).await;
                    }
                    t.outcome
                }
                None => {
                    let resp = default_ok_response();
                    on_chunk(resp.content.clone()).await;
                    Ok(resp)
                }
            }
        })
    }
}
