#![deny(clippy::exhaustive_enums)]

mod error;
mod message;
mod provider;
mod router;
mod usage;

pub use error::ModelProviderError;
pub use message::{
    AssistantContentBlock, AssistantMessage, AssistantStopReason, DeferredHandle, ImageBlock,
    MessageRole, ModelMessage, ModelToolDeclaration, ParsedMessage, SystemMessage, TextBlock,
    ThinkingBlock, ToolCallBlock, ToolCallRef, ToolResultContentBlock, ToolResultMessage,
    UserContentBlock, UserMessage,
};
pub use pcode_contracts_core::{BoxFuture, CancelToken};
pub use provider::{
    CacheRetention, DeferredPollOutcome, DeferredRequest, DeferredWindow, ModelCallOptions,
    ModelInfo, ModelInputModality, ModelProvider, ModelRef, ModelRequest, ModelResponse,
    ModelStreamEvent, ModelStreamSink, PayloadTransformFn, ThinkingBudgets,
};
pub use router::ModelRouter;
pub use usage::{ModelCost, ModelUsage};
