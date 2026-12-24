use pcode_contracts_core::{BoxFuture, CancelToken};
use pcode_delta::{JsonObject, JsonValue};
use serde::{Deserialize, Deserializer, Serialize};
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use crate::{
    AssistantContentBlock, AssistantMessage, DeferredHandle, ModelMessage, ModelProviderError,
    ModelRefError, ModelToolDeclaration,
};

/// Validated `<provider>/<model_id>` model identifier.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelRef {
    provider: String,
    model_id: String,
}

impl ModelRef {
    /// Constructs a validated [`ModelRef`], rejecting empty fields, NUL bytes, and `'/'` in
    /// `provider`.
    pub fn try_new(
        provider: impl Into<String>,
        model_id: impl Into<String>,
    ) -> Result<Self, ModelRefError> {
        let provider = provider.into();
        let model_id = model_id.into();
        if provider.trim().is_empty() {
            return Err(ModelRefError::EmptyProvider);
        }
        if model_id.trim().is_empty() {
            return Err(ModelRefError::EmptyModelId);
        }
        if provider.contains('\0') || model_id.contains('\0') {
            return Err(ModelRefError::ContainsNul);
        }
        if provider.contains('/') {
            return Err(ModelRefError::InvalidProviderSeparator { provider });
        }
        Ok(Self { provider, model_id })
    }

    /// Parses a qualified `<provider>/<model_id>` string into a validated [`ModelRef`].
    #[must_use]
    pub fn parse(raw: &str) -> Option<Self> {
        let (provider, model_id) = raw.split_once('/')?;
        Self::try_new(provider, model_id).ok()
    }

    /// Returns the provider key segment.
    #[must_use]
    pub fn provider(&self) -> &str {
        &self.provider
    }

    /// Returns the provider-local model identifier segment.
    #[must_use]
    pub fn model_id(&self) -> &str {
        &self.model_id
    }

    /// Formats this reference as `<provider>/<model_id>`.
    #[must_use]
    pub fn qualified_name(&self) -> String {
        format!("{}/{}", self.provider, self.model_id)
    }
}

impl Default for ModelRef {
    fn default() -> Self {
        Self {
            provider: "default".to_owned(),
            model_id: "model".to_owned(),
        }
    }
}

impl<'de> Deserialize<'de> for ModelRef {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct RawModelRef {
            provider: String,
            model_id: String,
        }
        let raw = RawModelRef::deserialize(deserializer)?;
        Self::try_new(raw.provider, raw.model_id).map_err(serde::de::Error::custom)
    }
}

impl fmt::Display for ModelRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.provider, self.model_id)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub enum ModelInputModality {
    Text,
    Image,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelInfo {
    pub api: String,
    pub provider: String,
    pub model_id: String,
    pub context_window: usize,
    pub max_output_tokens: usize,
    pub supports_reasoning: bool,
    pub input_modalities: Vec<ModelInputModality>,
}

impl ModelInfo {
    /// Builds a validated [`ModelRef`] from this metadata entry.
    pub fn model_ref(&self) -> Result<ModelRef, ModelRefError> {
        ModelRef::try_new(self.provider.clone(), self.model_id.clone())
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub enum CacheRetention {
    None,
    #[default]
    Short,
    Long,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ThinkingBudgets {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub minimal: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub low: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub medium: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub high: Option<u32>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub enum DeferredWindow {
    Minutes15,
    Hour1,
    Hours24,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeferredRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub window: Option<DeferredWindow>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelRequest {
    pub model: ModelRef,
    pub messages: Vec<ModelMessage>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tools: Vec<ModelToolDeclaration>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_tokens: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub temperature: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thinking_level: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thinking_budgets: Option<ThinkingBudgets>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_retention: Option<CacheRetention>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub headers: BTreeMap<String, Option<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deferred: Option<DeferredRequest>,
    #[serde(default, skip_serializing_if = "JsonObject::is_empty")]
    pub sampling_params: JsonObject,
}

impl ModelRequest {
    #[must_use]
    pub fn new(model: ModelRef, messages: Vec<ModelMessage>) -> Self {
        Self {
            model,
            messages,
            tools: Vec::new(),
            max_tokens: None,
            temperature: None,
            thinking_level: None,
            thinking_budgets: None,
            cache_retention: None,
            session_id: None,
            headers: BTreeMap::new(),
            deferred: None,
            sampling_params: JsonObject::new(),
        }
    }
}

pub type PayloadTransformFn = Arc<
    dyn Fn(&ModelInfo, JsonValue) -> BoxFuture<'static, Result<JsonValue, ModelProviderError>>
        + Send
        + Sync,
>;

#[derive(Clone, Default)]
pub struct ModelCallOptions {
    pub cancel: CancelToken,
    pub on_payload: Option<PayloadTransformFn>,
}

impl fmt::Debug for ModelCallOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ModelCallOptions")
            .field("cancel", &self.cancel)
            .field("has_on_payload", &self.on_payload.is_some())
            .finish()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
#[non_exhaustive]
pub enum ModelStreamEvent {
    TextDelta {
        content_index: usize,
        delta: String,
    },
    TextEnd {
        content_index: usize,
    },
    ThinkingDelta {
        content_index: usize,
        delta: String,
    },
    ThinkingSignature {
        content_index: usize,
        signature: String,
    },
    ThinkingEnd {
        content_index: usize,
    },
    ToolCallStart {
        content_index: usize,
        id: String,
        name: String,
    },
    ToolCallDelta {
        content_index: usize,
        id: String,
        arguments_delta: String,
    },
    ToolCallEnd {
        content_index: usize,
        id: String,
    },
}

pub type ModelStreamSink = Arc<dyn Fn(ModelStreamEvent) -> BoxFuture<'static, ()> + Send + Sync>;

/// Normalized model completion response.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelResponse {
    pub message: AssistantMessage,
}

impl From<AssistantMessage> for ModelResponse {
    fn from(message: AssistantMessage) -> Self {
        Self { message }
    }
}

/// Polling result for an asynchronous deferred model request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "camelCase")]
#[non_exhaustive]
pub enum DeferredPollOutcome {
    Pending { next_poll_ms: u64 },
    Ready(Box<ModelResponse>),
}

pub trait ModelProvider: Send + Sync {
    fn model_info(&self, model_id: &str) -> Option<ModelInfo>;

    fn complete<'a>(
        &'a self,
        request: &'a ModelRequest,
        options: &'a ModelCallOptions,
    ) -> BoxFuture<'a, Result<ModelResponse, ModelProviderError>>;

    fn complete_streaming<'a>(
        &'a self,
        request: &'a ModelRequest,
        options: &'a ModelCallOptions,
        sink: ModelStreamSink,
    ) -> BoxFuture<'a, Result<ModelResponse, ModelProviderError>> {
        Box::pin(async move {
            let response = self.complete(request, options).await?;
            for (content_index, block) in response.message.content.iter().enumerate() {
                match block {
                    AssistantContentBlock::Text(text) => {
                        if !text.text.is_empty() {
                            sink(ModelStreamEvent::TextDelta {
                                content_index,
                                delta: text.text.clone(),
                            })
                            .await;
                        }
                        sink(ModelStreamEvent::TextEnd { content_index }).await;
                    }
                    AssistantContentBlock::Thinking(thinking) => {
                        if !thinking.thinking.is_empty() {
                            sink(ModelStreamEvent::ThinkingDelta {
                                content_index,
                                delta: thinking.thinking.clone(),
                            })
                            .await;
                        }
                        if let Some(ref signature) = thinking.thinking_signature {
                            sink(ModelStreamEvent::ThinkingSignature {
                                content_index,
                                signature: signature.clone(),
                            })
                            .await;
                        }
                        sink(ModelStreamEvent::ThinkingEnd { content_index }).await;
                    }
                    AssistantContentBlock::ToolCall(call) => {
                        sink(ModelStreamEvent::ToolCallStart {
                            content_index,
                            id: call.id.clone(),
                            name: call.name.clone(),
                        })
                        .await;
                        let arguments_delta =
                            serde_json::to_string(&call.arguments).map_err(|err| {
                                ModelProviderError::fatal(format!(
                                    "failed to serialize tool call `{}` arguments: {err}",
                                    call.name
                                ))
                            })?;
                        sink(ModelStreamEvent::ToolCallDelta {
                            content_index,
                            id: call.id.clone(),
                            arguments_delta,
                        })
                        .await;
                        sink(ModelStreamEvent::ToolCallEnd {
                            content_index,
                            id: call.id.clone(),
                        })
                        .await;
                    }
                    _ => {}
                }
            }
            Ok(response)
        })
    }

    fn fetch_deferred<'a>(
        &'a self,
        _handle: &'a DeferredHandle,
        _options: &'a ModelCallOptions,
    ) -> BoxFuture<'a, Result<DeferredPollOutcome, ModelProviderError>> {
        Box::pin(async {
            Err(ModelProviderError::unsupported(
                "provider does not support deferred polling",
            ))
        })
    }

    fn cancel_deferred<'a>(
        &'a self,
        _handle: &'a DeferredHandle,
        _options: &'a ModelCallOptions,
    ) -> BoxFuture<'a, Result<(), ModelProviderError>> {
        Box::pin(async { Ok(()) })
    }
}
