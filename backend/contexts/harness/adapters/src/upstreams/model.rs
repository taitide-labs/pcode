use crate::fakes::FakeModelProvider;
use pcode_durable_engine::BoxFuture;
use pcode_harness_domain::HarnessError;
use pcode_harness_features::{CompactionModelPort, GenerationModelPort};
use std::sync::Arc;

pub use pcode_model::{
    DeferredHandle, DeferredPollOutcome, ModelCallOptions, ModelCost, ModelInfo,
    ModelInputModality, ModelMessage, ModelProvider, ModelProviderError, ModelRef, ModelRequest,
    ModelResponse, ModelRouter, ModelStreamEvent, ModelStreamSink, ModelToolDeclaration,
    ModelUsage, PayloadTransformFn,
};

pub trait IntoModelRouter {
    fn into_model_router(self, default_provider: &str) -> Result<ModelRouter, HarnessError>;
}

impl IntoModelRouter for ModelRouter {
    fn into_model_router(self, _default_provider: &str) -> Result<ModelRouter, HarnessError> {
        Ok(self)
    }
}

fn router_for_single_provider(
    provider: Arc<dyn ModelProvider>,
    default_provider: &str,
) -> Result<ModelRouter, HarnessError> {
    let router = ModelRouter::new();
    let _prev = router
        .register(default_provider, Arc::clone(&provider))
        .map_err(|err| HarnessError::ModelProvider {
            detail: err.to_string(),
        })?;
    if default_provider != "default" {
        let _prev_default =
            router
                .register("default", provider)
                .map_err(|err| HarnessError::ModelProvider {
                    detail: err.to_string(),
                })?;
    }
    Ok(router)
}

impl IntoModelRouter for Arc<dyn ModelProvider> {
    fn into_model_router(self, default_provider: &str) -> Result<ModelRouter, HarnessError> {
        router_for_single_provider(self, default_provider)
    }
}

impl IntoModelRouter for Arc<FakeModelProvider> {
    fn into_model_router(self, default_provider: &str) -> Result<ModelRouter, HarnessError> {
        let provider: Arc<dyn ModelProvider> = self;
        router_for_single_provider(provider, default_provider)
    }
}

pub(crate) struct ModelPortAdapter {
    router: ModelRouter,
}

impl ModelPortAdapter {
    pub(crate) const fn new(router: ModelRouter) -> Self {
        Self { router }
    }
}

impl GenerationModelPort for ModelPortAdapter {
    fn model_info(&self, model: &ModelRef) -> Option<ModelInfo> {
        self.router.model_info(model).ok().flatten()
    }

    fn complete_streaming<'a>(
        &'a self,
        request: &'a ModelRequest,
        options: &'a ModelCallOptions,
        on_event: ModelStreamSink,
    ) -> BoxFuture<'a, Result<ModelResponse, ModelProviderError>> {
        Box::pin(async move {
            self.router
                .complete_streaming(request, options, on_event)
                .await
        })
    }

    fn fetch_deferred<'a>(
        &'a self,
        handle: &'a DeferredHandle,
        options: &'a ModelCallOptions,
    ) -> BoxFuture<'a, Result<DeferredPollOutcome, ModelProviderError>> {
        Box::pin(async move { self.router.fetch_deferred(handle, options).await })
    }

    fn cancel_deferred<'a>(
        &'a self,
        handle: &'a DeferredHandle,
        options: &'a ModelCallOptions,
    ) -> BoxFuture<'a, Result<(), ModelProviderError>> {
        Box::pin(async move { self.router.cancel_deferred(handle, options).await })
    }
}

impl CompactionModelPort for ModelPortAdapter {
    fn complete<'a>(
        &'a self,
        request: &'a ModelRequest,
        options: &'a ModelCallOptions,
    ) -> BoxFuture<'a, Result<ModelResponse, ModelProviderError>> {
        Box::pin(async move { self.router.complete(request, options).await })
    }
}
