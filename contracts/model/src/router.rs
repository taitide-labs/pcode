use std::collections::BTreeMap;
use std::fmt;
use std::sync::{Arc, RwLock};

use crate::{
    DeferredHandle, DeferredPollOutcome, ModelCallOptions, ModelInfo, ModelProvider,
    ModelProviderError, ModelRef, ModelRequest, ModelResponse, ModelStreamSink,
};

#[derive(Clone, Default)]
pub struct ModelRouter {
    providers: Arc<RwLock<BTreeMap<String, Arc<dyn ModelProvider>>>>,
}

impl ModelRouter {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(
        &self,
        provider_name: impl Into<String>,
        provider: Arc<dyn ModelProvider>,
    ) -> Result<Option<Arc<dyn ModelProvider>>, ModelProviderError> {
        let mut guard = self
            .providers
            .write()
            .map_err(|err| ModelProviderError::LockPoisoned {
                detail: err.to_string(),
            })?;
        Ok(guard.insert(provider_name.into(), provider))
    }

    pub fn unregister(
        &self,
        provider_name: &str,
    ) -> Result<Option<Arc<dyn ModelProvider>>, ModelProviderError> {
        let mut guard = self
            .providers
            .write()
            .map_err(|err| ModelProviderError::LockPoisoned {
                detail: err.to_string(),
            })?;
        Ok(guard.remove(provider_name))
    }

    pub fn provider(
        &self,
        provider_name: &str,
    ) -> Result<Option<Arc<dyn ModelProvider>>, ModelProviderError> {
        let guard = self
            .providers
            .read()
            .map_err(|err| ModelProviderError::LockPoisoned {
                detail: err.to_string(),
            })?;
        Ok(guard.get(provider_name).map(Arc::clone))
    }

    pub fn resolve(&self, model: &ModelRef) -> Result<Arc<dyn ModelProvider>, ModelProviderError> {
        self.provider(model.provider())?
            .ok_or_else(|| ModelProviderError::ProviderNotFound {
                provider: model.provider().to_owned(),
            })
    }

    pub fn model_info(&self, model: &ModelRef) -> Result<Option<ModelInfo>, ModelProviderError> {
        let Some(provider) = self.provider(model.provider())? else {
            return Ok(None);
        };
        Ok(provider.model_info(model.model_id()))
    }

    pub fn registered_providers(&self) -> Result<Vec<String>, ModelProviderError> {
        let guard = self
            .providers
            .read()
            .map_err(|err| ModelProviderError::LockPoisoned {
                detail: err.to_string(),
            })?;
        Ok(guard.keys().cloned().collect())
    }

    pub async fn complete(
        &self,
        request: &ModelRequest,
        options: &ModelCallOptions,
    ) -> Result<ModelResponse, ModelProviderError> {
        let provider = self.resolve(&request.model)?;
        provider.complete(request, options).await
    }

    pub async fn complete_streaming(
        &self,
        request: &ModelRequest,
        options: &ModelCallOptions,
        sink: ModelStreamSink,
    ) -> Result<ModelResponse, ModelProviderError> {
        let provider = self.resolve(&request.model)?;
        provider.complete_streaming(request, options, sink).await
    }

    pub async fn fetch_deferred(
        &self,
        handle: &DeferredHandle,
        options: &ModelCallOptions,
    ) -> Result<DeferredPollOutcome, ModelProviderError> {
        let model = ModelRef::try_new(handle.provider.clone(), handle.model_id.clone())?;
        let provider = self.resolve(&model)?;
        provider.fetch_deferred(handle, options).await
    }

    pub async fn cancel_deferred(
        &self,
        handle: &DeferredHandle,
        options: &ModelCallOptions,
    ) -> Result<(), ModelProviderError> {
        let model = ModelRef::try_new(handle.provider.clone(), handle.model_id.clone())?;
        let provider = self.resolve(&model)?;
        provider.cancel_deferred(handle, options).await
    }
}

impl fmt::Debug for ModelRouter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut s = f.debug_struct("ModelRouter");
        match self.providers.read() {
            Ok(guard) => {
                let names: Vec<&str> = guard.keys().map(String::as_str).collect();
                s.field("providers", &names);
            }
            Err(_) => {
                s.field("providers", &"<poisoned>");
            }
        }
        s.finish()
    }
}
