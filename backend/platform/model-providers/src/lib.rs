mod compat;
mod config;
mod error;
mod http;
mod openai;
mod pricing;
mod provider;
mod responses;
mod sse;

pub use compat::{MaxTokensField, OpenAiApiMode, OpenAiCompat, is_known_reasoning_model};
pub use config::{
    DEFAULT_CONNECT_TIMEOUT, DEFAULT_OPENAI_API, DEFAULT_OPENAI_BASE_URL,
    DEFAULT_OPENAI_CONTEXT_WINDOW, DEFAULT_OPENAI_MAX_OUTPUT_TOKENS, DEFAULT_OPENAI_MODEL,
    DEFAULT_OPENAI_PROVIDER, DEFAULT_OPENAI_RESPONSES_API, DEFAULT_REQUEST_TIMEOUT, OpenAiConfig,
    OpenAiConfigError,
};
pub use openai::OpenAiChatCompletionsProvider;
pub use pricing::{ModelPricing, ModelPricingRates};
pub use provider::OpenAiProvider;
pub use responses::OpenAiResponsesProvider;
pub use sse::{MAX_SSE_EVENT_BYTES, SseEvent, SseParseError, SseParser};
