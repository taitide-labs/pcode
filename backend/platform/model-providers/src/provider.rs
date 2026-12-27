use pcode_model::{
    BoxFuture, ModelCallOptions, ModelInfo, ModelProvider, ModelProviderError, ModelRequest,
    ModelResponse, ModelStreamSink,
};

use crate::compat::OpenAiApiMode;
use crate::config::{OpenAiConfig, OpenAiConfigError};
use crate::openai::OpenAiChatCompletionsProvider;
use crate::responses::OpenAiResponsesProvider;

#[derive(Debug, Clone)]
enum OpenAiProviderInner {
    Responses(OpenAiResponsesProvider),
    Completions(OpenAiChatCompletionsProvider),
}

#[derive(Debug, Clone)]
pub struct OpenAiProvider {
    inner: OpenAiProviderInner,
}

impl OpenAiProvider {
    pub fn new(config: OpenAiConfig) -> Result<Self, OpenAiConfigError> {
        let inner = match config.api_mode() {
            OpenAiApiMode::Responses => {
                OpenAiProviderInner::Responses(OpenAiResponsesProvider::new(config)?)
            }
            OpenAiApiMode::Completions => {
                OpenAiProviderInner::Completions(OpenAiChatCompletionsProvider::new(config)?)
            }
        };
        Ok(Self { inner })
    }

    pub fn from_env() -> Result<Self, OpenAiConfigError> {
        let config = OpenAiConfig::from_env()?;
        Self::new(config)
    }

    #[must_use]
    pub const fn config(&self) -> &OpenAiConfig {
        match &self.inner {
            OpenAiProviderInner::Responses(provider) => provider.config(),
            OpenAiProviderInner::Completions(provider) => provider.config(),
        }
    }

    #[must_use]
    pub const fn api_mode(&self) -> OpenAiApiMode {
        match &self.inner {
            OpenAiProviderInner::Responses(_) => OpenAiApiMode::Responses,
            OpenAiProviderInner::Completions(_) => OpenAiApiMode::Completions,
        }
    }
}

impl ModelProvider for OpenAiProvider {
    fn model_info(&self, model_id: &str) -> Option<ModelInfo> {
        match &self.inner {
            OpenAiProviderInner::Responses(provider) => provider.model_info(model_id),
            OpenAiProviderInner::Completions(provider) => provider.model_info(model_id),
        }
    }

    fn complete<'a>(
        &'a self,
        request: &'a ModelRequest,
        options: &'a ModelCallOptions,
    ) -> BoxFuture<'a, Result<ModelResponse, ModelProviderError>> {
        match &self.inner {
            OpenAiProviderInner::Responses(provider) => provider.complete(request, options),
            OpenAiProviderInner::Completions(provider) => provider.complete(request, options),
        }
    }

    fn complete_streaming<'a>(
        &'a self,
        request: &'a ModelRequest,
        options: &'a ModelCallOptions,
        sink: ModelStreamSink,
    ) -> BoxFuture<'a, Result<ModelResponse, ModelProviderError>> {
        match &self.inner {
            OpenAiProviderInner::Responses(provider) => {
                provider.complete_streaming(request, options, sink)
            }
            OpenAiProviderInner::Completions(provider) => {
                provider.complete_streaming(request, options, sink)
            }
        }
    }
}
