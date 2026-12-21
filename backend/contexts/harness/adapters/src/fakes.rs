//! Deterministic scriptable [`ModelProvider`] fake for fast offline tests and simulations.

use pcode_harness_domain::HarnessError;
use pcode_harness_features::{ModelProvider, ModelRequest, ModelResponse};
use pcode_session::BoxFuture;
use std::collections::VecDeque;
use std::sync::Mutex;

/// Scriptable FIFO [`ModelProvider`] recording every request it receives.
#[derive(Debug, Default)]
pub struct FakeModelProvider {
    responses: Mutex<VecDeque<Result<ModelResponse, HarnessError>>>,
    requests: Mutex<Vec<ModelRequest>>,
}

impl FakeModelProvider {
    /// Creates an empty fake provider.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Enqueues a scripted response to be returned by the next [`Self::complete`] call.
    pub fn push_response(&self, response: Result<ModelResponse, HarnessError>) {
        if let Ok(mut guard) = self.responses.lock() {
            guard.push_back(response);
        }
    }

    /// Returns a snapshot of all [`ModelRequest`]s recorded so far.
    #[must_use]
    pub fn recorded_requests(&self) -> Vec<ModelRequest> {
        self.requests
            .lock()
            .map_or_else(|_| Vec::new(), |g| g.clone())
    }
}

impl ModelProvider for FakeModelProvider {
    fn complete<'a>(
        &'a self,
        request: &'a ModelRequest,
    ) -> BoxFuture<'a, Result<ModelResponse, HarnessError>> {
        if let Ok(mut log) = self.requests.lock() {
            log.push(request.clone());
        }
        let next = self.responses.lock().ok().and_then(|mut q| q.pop_front());
        Box::pin(async move {
            match next {
                Some(res) => res,
                None => Err(HarnessError::ModelProvider {
                    detail: "fake model provider queue exhausted".to_owned(),
                }),
            }
        })
    }
}
