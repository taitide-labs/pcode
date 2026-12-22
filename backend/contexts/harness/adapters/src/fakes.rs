use pcode_harness_domain::AssistantStopReason;
use pcode_harness_features::{
    DeferredPollOutcome, ModelProvider, ModelProviderError, ModelRequest, ModelResponse,
    ModelStreamSink, ModelUsage,
};
use pcode_session::BoxFuture;
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

pub type MidRequestHook = Arc<dyn Fn() -> BoxFuture<'static, ()> + Send + Sync>;

struct ScriptedTurn {
    outcome: Result<ModelResponse, ModelProviderError>,
    chunks: Vec<String>,
    on_start: Option<MidRequestHook>,
}

#[derive(Clone, Default)]
pub struct FakeModelProvider {
    queue: Arc<Mutex<VecDeque<ScriptedTurn>>>,
    requests: Arc<Mutex<Vec<ModelRequest>>>,
    deferred_polls: Arc<Mutex<VecDeque<Result<DeferredPollOutcome, ModelProviderError>>>>,
    cancelled_handles: Arc<Mutex<Vec<String>>>,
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

    pub fn push_response(&self, response: Result<ModelResponse, ModelProviderError>) {
        if let Ok(mut q) = self.queue.lock() {
            q.push_back(ScriptedTurn {
                outcome: response,
                chunks: Vec::new(),
                on_start: None,
            });
        }
    }

    pub fn push_streaming_response(&self, chunks: Vec<String>, response: ModelResponse) {
        if let Ok(mut q) = self.queue.lock() {
            q.push_back(ScriptedTurn {
                outcome: Ok(response),
                chunks,
                on_start: None,
            });
        }
    }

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

    pub fn push_deferred_poll(&self, outcome: Result<DeferredPollOutcome, ModelProviderError>) {
        if let Ok(mut q) = self.deferred_polls.lock() {
            q.push_back(outcome);
        }
    }

    #[must_use]
    pub fn cancelled_deferred_handles(&self) -> Vec<String> {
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

fn default_ok_response() -> ModelResponse {
    ModelResponse {
        content: "ok".to_owned(),
        tool_calls: Vec::new(),
        stop_reason: AssistantStopReason::Stop,
        usage: ModelUsage {
            input_tokens: 10,
            output_tokens: 5,
        },
        deferred_handle: None,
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
                        yield_once().await;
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

    fn fetch_deferred<'a>(
        &'a self,
        _handle: &'a str,
    ) -> BoxFuture<'a, Result<DeferredPollOutcome, ModelProviderError>> {
        let next = self
            .deferred_polls
            .lock()
            .ok()
            .and_then(|mut q| q.pop_front());
        Box::pin(async move {
            next.unwrap_or_else(|| Ok(DeferredPollOutcome::Ready(default_ok_response())))
        })
    }

    fn cancel_deferred<'a>(&'a self, handle: &'a str) -> BoxFuture<'a, Result<(), String>> {
        if let Ok(mut cancelled) = self.cancelled_handles.lock() {
            cancelled.push(handle.to_owned());
        }
        Box::pin(async { Ok(()) })
    }
}
