//! Orthogonal zero-I/O model protocol contract: four-block multimodal messages,
//! validated model references, fixed-point [`PicoUsd`] cost accounting, and dynamic routing.

#![deny(clippy::exhaustive_enums)]

mod error;
#[cfg(kani)]
mod kani_proofs;
mod message;
mod provider;
mod router;
mod usage;

pub use error::{ModelProviderError, ModelRefError};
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
pub use usage::{ModelCost, ModelUsage, PICO_PER_USD, PicoUsd};
