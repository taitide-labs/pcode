use pcode_durable_engine::BoxFuture;
use pcode_harness_features::{
    CompactionModelPort, DeferredPollOutcome, GenerationModelPort, ModelProviderError,
    ModelRequest, ModelResponse, ModelStreamSink,
};
use std::sync::Arc;

pub trait ModelProvider: Send + Sync {
    fn complete<'a>(
        &'a self,
        request: &'a ModelRequest,
    ) -> BoxFuture<'a, Result<ModelResponse, ModelProviderError>>;

    fn complete_streaming<'a>(
        &'a self,
        request: &'a ModelRequest,
        on_chunk: ModelStreamSink,
    ) -> BoxFuture<'a, Result<ModelResponse, ModelProviderError>> {
        Box::pin(async move {
            let response = self.complete(request).await?;
            if !response.content.is_empty() {
                on_chunk(response.content.clone()).await;
            }
            Ok(response)
        })
    }

    fn fetch_deferred<'a>(
        &'a self,
        _handle: &'a str,
    ) -> BoxFuture<'a, Result<DeferredPollOutcome, ModelProviderError>> {
        Box::pin(async {
            Err(ModelProviderError::Fatal {
                detail: "provider does not support deferred polling".to_owned(),
            })
        })
    }

    fn cancel_deferred<'a>(
        &'a self,
        _handle: &'a str,
    ) -> BoxFuture<'a, Result<(), ModelProviderError>> {
        Box::pin(async { Ok(()) })
    }
}

pub(crate) struct ModelPortAdapter {
    provider: Arc<dyn ModelProvider>,
}

impl ModelPortAdapter {
    pub(crate) const fn new(provider: Arc<dyn ModelProvider>) -> Self {
        Self { provider }
    }
}

impl GenerationModelPort for ModelPortAdapter {
    fn complete_streaming<'a>(
        &'a self,
        request: &'a ModelRequest,
        on_chunk: ModelStreamSink,
    ) -> BoxFuture<'a, Result<ModelResponse, ModelProviderError>> {
        self.provider.complete_streaming(request, on_chunk)
    }

    fn fetch_deferred<'a>(
        &'a self,
        handle: &'a str,
    ) -> BoxFuture<'a, Result<DeferredPollOutcome, ModelProviderError>> {
        self.provider.fetch_deferred(handle)
    }

    fn cancel_deferred<'a>(
        &'a self,
        handle: &'a str,
    ) -> BoxFuture<'a, Result<(), ModelProviderError>> {
        self.provider.cancel_deferred(handle)
    }
}

impl CompactionModelPort for ModelPortAdapter {
    fn complete<'a>(
        &'a self,
        request: &'a ModelRequest,
    ) -> BoxFuture<'a, Result<ModelResponse, ModelProviderError>> {
        self.provider.complete(request)
    }
}
